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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.functions.catalogue.TxIDCurrentFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.continuation.FiberCancellationSignal;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class WindowWholeWalFrameInputTest extends AbstractCairoTest {
    private static final String SORTED_COUNT_VALUE = "CASE WHEN x%5<>0 THEN x END";
    private static final String SORTED_DRAW = "rnd_int(0,3,0)";
    private static final String SORTED_KEY = "CASE WHEN txid_current()>0 THEN " + SORTED_DRAW + " ELSE -1 END";
    private static final String WHOLE = "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING";
    private static final String WHOLE_RANGE = "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING";

    @Test
    public void testSortedSlidingMaxResumesItsStoredKeyValuesUpToTheFirstError() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine original = sqlExecutionContext.getQueryEngine();
            try {
                execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE TABLE d AS (SELECT x,(x%3)::INT k,CASE WHEN x=2060 THEN 'bad_double' ELSE '1' END txt FROM long_sequence(2070))");
                for (int at : new int[]{2056, 2061}) {
                    final String sql = "SELECT x,max(CASE WHEN txid_current()>0 AND (x<>" + at
                            + " OR wait_wal_table('observed')) THEN txt::DECIMAL(16,0)::DOUBLE END) OVER (PARTITION BY k ORDER BY x ROWS 1 PRECEDING) m FROM d";
                    final AtomicInteger bound = observeBindings();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int open = 0; open < 2; open++) {
                            makeWalPending();
                            final int[] events = new int[2];
                            final long before = TxIDCurrentFunctionFactory.getTxID();
                            TestUtils.assertContains(Assert.assertThrows(ImplicitCastException.class,
                                    () -> readBatch(factory, null, events)).getFlyweightMessage(), "bad_double");
                            Assert.assertArrayEquals(sql, new int[]{at < 2060 ? 1 : 0, 0}, events);
                            Assert.assertEquals(sql, 2060, TxIDCurrentFunctionFactory.getTxID() - before);
                            drainWalQueue();
                        }
                    }
                    Assert.assertEquals(sql, 0, bound.get());
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setQueryEngine(original);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testSlidingDoubleMaxKeepsItsZeroWithWaitingSum() throws Exception {
        assertSlidingMaxSiblings(true);
    }

    @Test
    public void testSlidingDoubleMaxKeepsItsZeroWithRetainedSiblings() throws Exception {
        assertSlidingMaxSiblings(false);
    }

    @Test
    public void testSlidingDoubleMaxAndWholeSumResumeToTheirFirstError() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine original = sqlExecutionContext.getQueryEngine();
            try {
                createInput();
                final String child = " FROM (SELECT x,v::DOUBLE d,CASE x WHEN 3 THEN 'bad_max' ELSE '1' END p,"
                        + "CASE x WHEN 3 THEN 'bad_sum' ELSE '1' END q FROM d) t";
                final String hi = "max(CASE WHEN x=3 THEN p::DECIMAL(16,0)::DOUBLE "
                        + "WHEN x<>2 OR wait_wal_table('observed') THEN d END) OVER (ORDER BY x ROWS 1 PRECEDING) hi";
                final String sum = "sum(CASE WHEN x=3 THEN q::DECIMAL(16,0)::DOUBLE ELSE d END) OVER (ORDER BY x " + WHOLE + ") total";
                for (int waiting : new int[]{2, 4}) {
                    for (boolean first : new boolean[]{false, true}) {
                        final String sql = ("SELECT x," + (first ? hi + "," + sum : sum + "," + hi) + child).replace("x<>2", "x<>" + waiting);
                        final String name = first ? "bad_max" : "bad_sum";
                        TestUtils.assertContains(Assert.assertThrows(ImplicitCastException.class, () -> referenceRows(sql)).getFlyweightMessage(), name);
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        final AtomicInteger bound = observeBindings();
                        try (RecordCursorFactory factory = select(sql)) {
                            for (int open = 0; open < 2; open++) {
                                makeWalPending();
                                final int[] events = new int[2];
                                TestUtils.assertContains(Assert.assertThrows(ImplicitCastException.class,
                                        () -> readBatch(factory, null, events)).getFlyweightMessage(), name);
                                Assert.assertArrayEquals(sql, new int[]{waiting < 3 ? 1 : 0, 0}, events);
                                drainWalQueue();
                            }
                        }
                        Assert.assertEquals(sql, 0, bound.get());
                    }
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setQueryEngine(original);
                drainWalQueue();
            }
        });
    }

    private void assertSlidingMaxSiblings(boolean sumWaits) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine original = sqlExecutionContext.getQueryEngine();
            try {
                execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE TABLE d AS (SELECT x,(CASE (x-1)%4 WHEN 0 THEN -0.0 WHEN 1 THEN 0.0 WHEN 2 THEN -1.0 ELSE -2.0 END) v"
                        + " FROM long_sequence(2081))");
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                for (String keys : new String[]{"", "PARTITION BY (x-1)/8%2 "}) {
                    final String window = " OVER (" + keys + "ORDER BY x ROWS 1 PRECEDING)";
                    final String whole = " OVER (" + keys + "ORDER BY x " + WHOLE + ")";
                    final String value = "CASE WHEN txid_current()>0 AND (x<>2061 OR wait_wal_table('observed')) THEN v END";
                    final String[] adjacent = sumWaits ? new String[]{"sum($)" + window, "sum($)" + whole, "avg($)" + whole}
                            : new String[]{"sum($)" + whole, "ntile(2) OVER (" + keys + "ORDER BY x)", "last_value($)" + whole};
                    for (String other : adjacent) {
                        final String reference = "SELECT x,max(v)" + window + " m," + other.replace("$", "v") + " b FROM d";
                        final StringSink expected = new StringSink();
                        try (RecordCursorFactory factory = select(reference); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            CursorPrinter.println(cursor, factory.getMetadata(), expected, true, false);
                        }
                        Assert.assertTrue(reference, expected.toString().contains("\n3\t0.0\t"));
                        final String sql = "SELECT x,max(" + (sumWaits ? "v" : value) + ")" + window + " m,"
                                + other.replace("$", sumWaits ? value : "v") + " b FROM d";
                        final AtomicInteger bound = observeBindings();
                        try (RecordCursorFactory factory = select(sql)) {
                            for (int open = 0; open < 3; open++) {
                                if (open < 2) {
                                    makeWalPending();
                                }
                                final long before = TxIDCurrentFunctionFactory.getTxID();
                                if (open == 0) {
                                    try {
                                        cancelAfterMatchingPrefix(sql, factory, expected.toString());
                                    } finally {
                                        drainWalQueue();
                                    }
                                } else {
                                    final StringSink rows = new StringSink();
                                    final int[] events = new int[2];
                                    readBatch(factory, rows, events);
                                    Assert.assertArrayEquals(sql, new int[]{2 - open, 2081}, events);
                                    Assert.assertEquals(sql, expected.toString(), rows.toString());
                                }
                                Assert.assertEquals(sql, open == 0 ? 2061 : 2081, TxIDCurrentFunctionFactory.getTxID() - before);
                            }
                        }
                        Assert.assertEquals(sql, 0, bound.get());
                    }
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setQueryEngine(original);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testSortedSlidingDoubleMaxResumesWithItsPositiveZero() throws Exception {
        assertSlidingMax(21, false, false, true, false);
    }

    @Test
    public void testReverseSlidingDoubleMaxResumesAfterTwoBatches() throws Exception {
        assertSlidingMax(4125, true, false, true, false);
    }

    @Test
    public void testUnpartitionedSlidingDoubleMaxResumesWithItsPositiveZero() throws Exception {
        assertSlidingMax(21, false, false, false, false);
    }

    @Test
    public void testDeliveredRangeMaxResumesWithItsPositiveZero() throws Exception {
        assertSlidingMax(21, false, true, true, false);
    }

    @Test
    public void testSortedSlidingMaxCopiesInputBeforeReadingItsKey() throws Exception {
        assertSortedWindowInputCopy("max(CASE WHEN x<>6 OR wait_wal_table('observed') THEN x::DOUBLE END) OVER w n", "ROWS 1 PRECEDING");
    }

    @Test
    public void testSlidingDoubleMaxResumesInsideItsSecondPartitionKey() throws Exception {
        assertSlidingMax(21, false, true, true, true);
    }

    @Test
    public void testSortedSlidingDoubleMaxResumesInsideItsSecondPartitionKey() throws Exception {
        assertSlidingMax(4125, true, false, true, true);
    }

    private void assertSlidingMax(int rows, boolean reverse, boolean range, boolean keyed, boolean keyWaits) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine original = sqlExecutionContext.getQueryEngine();
            try {
                execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE TABLE d AS (SELECT x,x::TIMESTAMP ts,((x-1)/8%2)::INT g,"
                        + "CASE (x-1)%8 WHEN 0 THEN -0.0 WHEN 1 THEN 0.0 WHEN 2 THEN -1.0 WHEN 3 THEN NULL "
                        + "WHEN 4 THEN 0.0 WHEN 5 THEN -0.0 WHEN 6 THEN -1.0 ELSE -3.0 END v "
                        + "FROM long_sequence(" + rows + ")) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                final int reached = rows - 5;
                final int waiting = reverse ? rows + 1 - reached : reached;
                final String wait = "(x<>" + waiting + " OR wait_wal_table('observed'))";
                final String key = keyed ? "PARTITION BY CASE WHEN txid_current()>0 THEN g END" : "";
                final String extraKey = keyWaits ? ", CASE WHEN txid_current()>0 AND " + wait + " THEN 1 END" : "";
                final String value = keyWaits ? "CASE WHEN txid_current()>0 THEN v END" : "CASE WHEN txid_current()>0 AND " + wait + " THEN v END";
                final String sql = "SELECT x,max(" + value + ") OVER (" + key + extraKey
                        + (range ? " ORDER BY ts RANGE" : reverse ? " ORDER BY x DESC ROWS" : " ORDER BY x ROWS") + " 1 PRECEDING) m FROM d";
                final double[] values = {-0.0, 0.0, -1.0, Double.NaN, 0.0, -0.0, -1.0, -3.0};
                final double[] expected = new double[rows + 1];
                final int[] previous = new int[2];
                for (int i = 1; i <= rows; i++) {
                    final int x = reverse ? rows + 1 - i : i;
                    final int group = keyed ? (x - 1) / 8 % 2 : 0;
                    double max = values[(x - 1) % values.length];
                    final int other = previous[group];
                    if (other > 0 && (!range || x - other <= 1)) {
                        final double neighbor = values[(other - 1) % values.length];
                        if (Double.isFinite(neighbor) && (Double.isNaN(max) || Double.compare(neighbor, max) > 0)) {
                            max = neighbor;
                        }
                    }
                    expected[x] = max;
                    previous[group] = x;
                }
                final StringSink expectedRows = new StringSink();
                expectedRows.put("x\tm\n");
                for (int x = 1; x <= rows; x++) {
                    expectedRows.put(x).put('\t').put(Double.isNaN(expected[x]) ? "null" : Double.toString(expected[x])).put('\n');
                }
                final AtomicInteger bound = observeBindings();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    for (int open = 0; open < 3; open++) {
                        if (open < 2) {
                            makeWalPending();
                        }
                        final long before = TxIDCurrentFunctionFactory.getTxID();
                        if (open == 0) {
                            try {
                                cancelAfterMatchingPrefix(sql, factory, expectedRows.toString());
                            } finally {
                                drainWalQueue();
                            }
                        } else if (open == 1) {
                            final StringSink actual = new StringSink();
                            final int[] events = new int[2];
                            readBatch(factory, actual, events);
                            Assert.assertArrayEquals(sql, new int[]{1, rows}, events);
                            Assert.assertEquals(sql, expectedRows.toString(), actual.toString());
                        } else {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                final Record row = cursor.getRecord();
                                for (int x = 1; x <= rows; x++) {
                                    Assert.assertTrue(sql, cursor.hasNext());
                                    Assert.assertEquals(x, row.getLong(0));
                                    Assert.assertEquals("row " + x, Double.doubleToLongBits(expected[x]), Double.doubleToLongBits(row.getDouble(1)));
                                }
                                Assert.assertFalse(sql, cursor.hasNext());
                            }
                        }
                        final int visits = (open == 0 ? reached : rows) * (keyWaits ? 3 : keyed ? 2 : 1);
                        Assert.assertEquals(sql, open == 0 && keyWaits ? visits - 1 : visits, TxIDCurrentFunctionFactory.getTxID() - before);
                    }
                }
                Assert.assertEquals(sql, 0, bound.get());
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setQueryEngine(original);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testSlidingDoubleMaxKeepsFinishedSiblingAndComparatorAcrossWait() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine original = sqlExecutionContext.getQueryEngine();
            try {
                createInput();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                final String value = "CASE x%4 WHEN 1 THEN -0.0 WHEN 2 THEN 0.0 WHEN 3 THEN -1.0 ELSE -2.0 END";
                final String first = " OVER (ORDER BY x ASC ROWS 1 PRECEDING) a,";
                for (String direction : new String[]{"ASC", "DESC"}) {
                    final String second = " OVER (ORDER BY x " + direction + " ROWS 1 PRECEDING) b FROM d";
                    final String reference = "SELECT x,max(" + value + ")" + first + "max(" + value + ")" + second;
                    final StringSink expected = new StringSink();
                    try (RecordCursorFactory factory = select(reference); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), expected, true, false);
                    }
                    final String sql = "SELECT x,max(CASE WHEN txid_current()>0 THEN " + value + " END)" + first
                            + "max(CASE WHEN txid_current()>0 AND (x<>6 OR wait_wal_table('observed')) THEN " + value + " END)" + second;
                    final AtomicInteger bound = observeBindings();
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int i = 0; i < 2; i++) {
                            makeWalPending();
                            final long start = TxIDCurrentFunctionFactory.getTxID();
                            final int[] events = new int[2];
                            final StringSink actual = new StringSink();
                            readBatch(factory, actual, events);
                            Assert.assertArrayEquals(sql, new int[]{1, 13}, events);
                            Assert.assertEquals(sql, expected.toString(), actual.toString());
                            Assert.assertEquals(sql, 26, TxIDCurrentFunctionFactory.getTxID() - start);
                        }
                    }
                    Assert.assertEquals(sql, 0, bound.get());
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setQueryEngine(original);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testSingleSortedWholeCountStarUsesItsComparator() throws Exception {
        assertSingleSortedWholeCount("*", "*", false, WHOLE);
    }

    @Test
    public void testSingleSortedWholeCountValuesUseTheirComparator() throws Exception {
        assertSingleSortedWholeCount(SORTED_COUNT_VALUE, SORTED_COUNT_VALUE, false, WHOLE);
    }

    @Test
    public void testSingleSortedWholeCountKeepsItsPendingRowsMembership() throws Exception {
        assertSingleSortedWholeCount("CASE WHEN x<>6 OR wait_wal_table('observed') THEN " + SORTED_COUNT_VALUE + " END", SORTED_COUNT_VALUE, true, WHOLE);
    }

    @Test
    public void testSingleSortedWholeCountReadsStoredNullableValues() throws Exception {
        assertSingleSortedWholeCount("v", SORTED_COUNT_VALUE, false, WHOLE);
    }

    @Test
    public void testSingleSortedWholeCountReadsEveryKeyWithATypedNullConstant() throws Exception {
        assertSingleSortedWholeCount("null::LONG", "null::LONG", false, WHOLE);
    }

    @Test
    public void testSingleSortedWholeRangeCountStarUsesItsComparator() throws Exception {
        assertSingleSortedWholeCount("*", "*", false, WHOLE_RANGE);
    }

    @Test
    public void testSingleSortedWholeRangeCountKeepsItsPendingRowsMembership() throws Exception {
        assertSingleSortedWholeCount("CASE WHEN x<>6 OR wait_wal_table('observed') THEN " + SORTED_COUNT_VALUE + " END", SORTED_COUNT_VALUE, true, WHOLE_RANGE);
    }

    @Test
    public void testSingleSortedWholeRangeCountReadsStoredNullableValues() throws Exception {
        assertSingleSortedWholeCount("v", SORTED_COUNT_VALUE, false, WHOLE_RANGE);
    }

    @Test
    public void testSortedCountWithAFiniteRangeRejectsTwoOrderColumns() throws Exception {
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                createSortedWholeInput();
                final String sql = "SELECT count(*) OVER (PARTITION BY " + SORTED_KEY
                        + " ORDER BY x,ts RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) n" + sortedWholeChild(true);
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);
                    assertExceptionNoLeakCheck(sql, sql.indexOf("RANGE"),
                            "RANGE with offset PRECEDING/FOLLOWING requires exactly one ORDER BY column", sqlExecutionContext);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(saved);
            }
        });
    }

    private void assertSingleSortedWholeCount(String argument, String modelArgument, boolean waiting, String frame) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                createSortedWholeInput();
                final boolean readsStoredColumn = "v".equals(argument);
                if (readsStoredColumn) {
                    execute("ALTER TABLE e ADD COLUMN v LONG");
                    execute("UPDATE e SET v=x WHERE x%5<>0");
                }
                final String[] draws = referenceRows("SELECT " + SORTED_DRAW + " FROM long_sequence(15)", new Rnd(513, 983)).split("\n");
                final Rnd full = new Rnd(513, 983);
                referenceRows("SELECT " + SORTED_DRAW + " FROM long_sequence(15)", full);
                for (boolean desc : new boolean[]{false, true}) {
                    final String keys = desc ? "desc_keys" : "asc_keys";
                    final String order = desc ? " DESC" : " ASC";
                    execute("CREATE TABLE " + keys + "(x LONG,k INT)");
                    int reached = 0;
                    int visit = 0;
                    for (int i = 1; i <= 19; i++) {
                        final int x = desc ? 20 - i : i;
                        if (x % 4 != 0) {
                            execute("INSERT INTO " + keys + " VALUES(" + x + "," + draws[++visit] + ")");
                            if (x == 6) {
                                reached = visit;
                            }
                        }
                    }
                    final Rnd prefix = new Rnd(513, 983);
                    referenceRows("SELECT " + SORTED_DRAW + " FROM long_sequence(" + reached + ")", prefix);
                    for (boolean highFirst : new boolean[]{false, true}) {
                        final String outputOrder = highFirst ? "CASE WHEN x>10 THEN 0 ELSE 1 END,x" : "x";
                        final String child = readsStoredColumn ? sortedWholeChild(highFirst).replace("p::DECIMAL(74,0) a,q::DECIMAL(74,0) b", "v")
                                : sortedWholeChild(highFirst);
                        final String expected = referenceRows("SELECT x,count(" + modelArgument
                                + ") OVER (PARTITION BY k ORDER BY x" + order + " " + WHOLE + ") n FROM " + keys + " ORDER BY " + outputOrder);
                        final String sql = "SELECT x,count(" + argument + ") OVER (PARTITION BY " + SORTED_KEY + " ORDER BY ts" + order + " " + frame + ") n"
                                + child;
                        final AtomicInteger bindings = observeBindings();
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = select(sql)) {
                            for (int open = waiting ? 0 : 2; open < 3; open++) {
                                if (open < 2) {
                                    makeWalPending();
                                }
                                final Rnd actual = new Rnd(513, 983);
                                sqlExecutionContext.setRandom(actual);
                                final long before = TxIDCurrentFunctionFactory.getTxID();
                                try {
                                    if (open == 0) {
                                        cancelWhilePending(factory);
                                    } else {
                                        final StringSink rows = new StringSink();
                                        final int[] events = new int[2];
                                        readBatch(factory, rows, events);
                                        Assert.assertArrayEquals(sql, new int[]{2 - open, 15}, events);
                                        Assert.assertEquals(sql, expected, rows.toString());
                                    }
                                    final Rnd tail = open == 0 ? prefix : full;
                                    Assert.assertEquals(sql, open == 0 ? reached : 15, TxIDCurrentFunctionFactory.getTxID() - before);
                                    Assert.assertEquals(sql, tail.getSeed0(), actual.getSeed0());
                                    Assert.assertEquals(sql, tail.getSeed1(), actual.getSeed1());
                                } finally {
                                    drainWalQueue();
                                }
                            }
                        }
                        Assert.assertEquals(sql, 0, bindings.get());
                    }
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testSingleSortedWholeCountReadsItsKeyBeforeItsCheckedValue() throws Exception {
        assertSingleSortedCountChecksKeyBeforeValue(WHOLE);
    }

    @Test
    public void testSingleSortedWholeRangeCountReadsItsKeyBeforeItsCheckedValue() throws Exception {
        assertSingleSortedCountChecksKeyBeforeValue(WHOLE_RANGE);
    }

    private void assertSingleSortedCountChecksKeyBeforeValue(String frame) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                createSortedWholeInput();
                execute("UPDATE e SET p='key3',q='value3' WHERE x=3");
                execute("UPDATE e SET p='key14',q='value14' WHERE x=14");
                for (boolean highFirst : new boolean[]{false, true}) {
                    final String child = sortedWholeChild(highFirst).replace("p::DECIMAL(74,0) a,q::DECIMAL(74,0) b", "p,q");
                    for (boolean desc : new boolean[]{false, true}) {
                        for (int keyRow : new int[]{3, 14}) {
                            for (int valueRow : new int[]{3, 14}) {
                                final boolean keyWins = desc ? keyRow >= valueRow : keyRow <= valueRow;
                                final int winner = keyWins ? keyRow : valueRow;
                                final int visits = (desc ? (winner == 14 ? 5 : 13) : (winner == 3 ? 3 : 11)) - (keyWins ? 1 : 0);
                                final Rnd prefix = new Rnd(513, 983);
                                referenceRows("SELECT " + SORTED_DRAW + " FROM long_sequence(" + visits + ")", prefix);
                                final String key = "CASE WHEN x=" + keyRow + " THEN p::DECIMAL(16,0)::INT ELSE " + SORTED_KEY + " END";
                                final String value = "CASE WHEN (x<>2 AND x<>18) OR wait_wal_table('observed') THEN "
                                        + "(CASE WHEN x=" + valueRow + " THEN q ELSE '1' END)::DECIMAL(16,0) END";
                                final String sql = "SELECT x,count(" + value + ") OVER (PARTITION BY " + key + " ORDER BY ts"
                                        + (desc ? " DESC " : " ASC ") + frame + ") n" + child;
                                final String error = (keyWins ? "key" : "value") + winner;
                                TestUtils.assertContains(Assert.assertThrows(ImplicitCastException.class,
                                        () -> referenceRows(sql, new Rnd(513, 983))).getFlyweightMessage(), error);
                                final AtomicInteger bindings = observeBindings();
                                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                                try (RecordCursorFactory factory = select(sql)) {
                                    for (int open = 0; open < 2; open++) {
                                        if (open == 0) {
                                            makeWalPending();
                                        }
                                        final int[] events = new int[2];
                                        final Rnd random = new Rnd(513, 983);
                                        sqlExecutionContext.setRandom(random);
                                        final long before = TxIDCurrentFunctionFactory.getTxID();
                                        try {
                                            TestUtils.assertContains(Assert.assertThrows(ImplicitCastException.class,
                                                    () -> readBatch(factory, null, events)).getFlyweightMessage(), error);
                                            Assert.assertArrayEquals(sql, new int[]{1 - open, 0}, events);
                                            Assert.assertEquals(sql, visits, TxIDCurrentFunctionFactory.getTxID() - before);
                                            Assert.assertEquals(sql, prefix.getSeed0(), random.getSeed0());
                                            Assert.assertEquals(sql, prefix.getSeed1(), random.getSeed1());
                                        } finally {
                                            drainWalQueue();
                                        }
                                    }
                                }
                                Assert.assertEquals(sql, 0, bindings.get());
                            }
                        }
                    }
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testSortedWholeDecimalSumUsesItsFirstComparatorMembership() throws Exception {
        assertSortedWholeDecimalMembership("sum(v)", false, false);
    }

    @Test
    public void testSortedWholeDecimalAverageUsesItsFirstComparatorMembership() throws Exception {
        assertSortedWholeDecimalMembership("avg(v)", true, false);
    }

    @Test
    public void testSortedWholeRescaledAverageUsesItsFirstComparatorMembership() throws Exception {
        assertSortedWholeDecimalMembership("avg(v,2)", true, false);
    }

    @Test
    public void testSortedWholeDecimalSumRetainsMembershipAcrossWalWait() throws Exception {
        assertSortedWholeDecimalMembership("sum(v)", false, true);
    }

    @Test
    public void testSortedWholeDecimalAverageRetainsMembershipAcrossWalWait() throws Exception {
        assertSortedWholeDecimalMembership("avg(v,2)", true, true);
    }

    @Test
    public void testSortedWholeDecimalSumCopiesInputBeforeObtainingKeys() throws Exception {
        assertSortedWholeInputCopy("sum(CASE WHEN x<>6 OR wait_wal_table('observed') THEN x::DECIMAL(30,2) END) OVER w n");
    }

    @Test
    public void testSortedWholeDecimalAverageCopiesInputBeforeObtainingKeys() throws Exception {
        assertSortedWholeInputCopy("avg(CASE WHEN x<>6 OR wait_wal_table('observed') THEN x::DECIMAL(30,2) END,2) OVER w n");
    }

    private void assertSortedWholeDecimalMembership(String aggregate, boolean valuesBeforeKeys, boolean waits) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine original = sqlExecutionContext.getQueryEngine();
            try {
                createSortedWholeInput();
                final Rnd model = new Rnd(513, 983);
                final String[] keys = referenceRows("SELECT " + SORTED_DRAW + " FROM long_sequence(15)", model).split("\n");
                for (boolean highFirst : new boolean[]{true, false}) {
                    final String child = sortedWholeChild(highFirst).replace("p::DECIMAL(74,0) a,q::DECIMAL(74,0) b",
                            "(x%3) bucket,(x%4) ties,(CASE WHEN x%5<>0 THEN x END)::DECIMAL(30,2) v");
                    for (String frame : new String[]{WHOLE, WHOLE.replace("ROWS", "RANGE")}) {
                        final String[] orderings = frame.equals(WHOLE) ? new String[]{"ts ASC", "bucket ASC,ties DESC"} : new String[]{"ts ASC"};
                        for (String order : orderings) {
                            final List<Integer> sorted = sortedWholeRows(highFirst, order, false);
                            final StringBuilder stored = new StringBuilder("CASE x");
                            int position = 0;
                            for (int pass = 0; pass < (valuesBeforeKeys ? 2 : 1); pass++) {
                                for (int x : sorted) {
                                    if (!valuesBeforeKeys || (x % 5 == 0) == (pass == 1)) {
                                        stored.append(" WHEN ").append(x).append(" THEN ").append(keys[++position]);
                                    }
                                }
                            }
                            Assert.assertEquals(15, position);
                            final String select = "SELECT x," + aggregate + " OVER (PARTITION BY ";
                            final String tail = " ORDER BY " + order + " " + frame + ") value" + child;
                            final String expected = referenceRows(select + stored.append(" ELSE -1 END") + tail);
                            final String sql = (waits ? select.replace("(v", "(CASE WHEN x<>6 OR wait_wal_table('observed') THEN v END") : select) + SORTED_KEY + tail;
                            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                            final AtomicInteger bound = observeBindings();
                            try (RecordCursorFactory factory = select(sql)) {
                                for (int open = 0; open < 2; open++) {
                                    final Rnd rnd = new Rnd(513, 983);
                                    sqlExecutionContext.setRandom(rnd);
                                    if (waits) {
                                        makeWalPending();
                                    }
                                    final long before = TxIDCurrentFunctionFactory.getTxID();
                                    final StringSink result = new StringSink();
                                    final int[] events = new int[2];
                                    readBatch(factory, result, events);
                                    Assert.assertEquals(sql, expected, result.toString());
                                    Assert.assertArrayEquals(new int[]{waits ? 1 : 0, 15}, events);
                                    Assert.assertEquals(15, TxIDCurrentFunctionFactory.getTxID() - before);
                                    Assert.assertEquals(model.getSeed0(), rnd.getSeed0());
                                    Assert.assertEquals(model.getSeed1(), rnd.getSeed1());
                                }
                                Assert.assertEquals(sql, 0, bound.get());
                            }
                        }
                    }
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(original);
            }
        });
    }

    @Test
    public void testSortedWholeDoubleReductionsUseFirstFiniteComparatorMembership() throws Exception {
        assertSortedSampleMembership(false, false, false, "sum(v)", "avg(v)", "ksum(v)", "min(v)", "max(v)",
                "stddev_pop(v)", "stddev_samp(v)", "var_pop(v)", "var_samp(v)");
    }

    @Test
    public void testSortedWholeDoublePairsUseFirstFiniteComparatorMembership() throws Exception {
        assertSortedSampleMembership(true, false, false, "corr(v,w)", "covar_pop(v,w)", "covar_samp(v,w)");
    }

    @Test
    public void testSortedWholeLastRespectUsesItsBackwardPartition() throws Exception {
        assertSortedSampleMembership(false, true, false, "last_value(d) RESPECT NULLS", "last_value(v) RESPECT NULLS");
    }

    @Test
    public void testSortedWholeLastRespectKeepsItsPartitionAcrossAWalWait() throws Exception {
        assertSortedSampleMembership(false, true, true, "last_value(d) RESPECT NULLS");
    }

    @Test
    public void testSortedWholeLastRespectChecksCopiedInputBeforeItsKey() throws Exception {
        assertSortedWholeInputCopy("last_value(CASE WHEN x<>1 OR wait_wal_table('observed') THEN x::DECIMAL(30,2) END) RESPECT NULLS OVER w n");
    }

    @Test
    public void testSortedWholeLastIgnoreUsesFirstBackwardComparatorMembership() throws Exception {
        assertSortedSampleMembership(false, true, false, "last_value(d) IGNORE NULLS", "last_value(v) IGNORE NULLS");
    }

    @Test
    public void testSortedWholeDoubleReductionsResumeBeforeReadingTheirPendingRowsKey() throws Exception {
        assertSortedSampleMembership(false, false, true, "avg(v)");
    }

    @Test
    public void testSortedWholeDoublePairsResumeTheirSecondOperandBeforeReadingTheKey() throws Exception {
        assertSortedSampleMembership(true, false, true, "corr(v,w)");
    }

    @Test
    public void testSortedWholeLastIgnoreKeepsItsPendingRowsBackwardMembership() throws Exception {
        assertSortedSampleMembership(false, true, true, "last_value(d) IGNORE NULLS");
    }

    @Test
    public void testSortedWholeDoubleReductionCopiesInputBeforeTheFirstFiniteSample() throws Exception {
        assertSortedWholeInputCopy("sum(CASE WHEN x<>6 OR wait_wal_table('observed') THEN x::DOUBLE END) OVER w n");
    }

    @Test
    public void testSortedWholeDoublePairCopiesInputBeforeReadingTheSecondOperand() throws Exception {
        assertSortedWholeInputCopy("corr(x::DOUBLE,CASE WHEN x<>6 OR wait_wal_table('observed') THEN (x%3)::DOUBLE END) OVER w n");
    }

    @Test
    public void testSortedWholeLastIgnoreCopiesInputBeforeReadingTheBackwardKey() throws Exception {
        assertSortedWholeInputCopy("last_value(CASE WHEN x<>1 OR wait_wal_table('observed') THEN x::DECIMAL(30,2) END) IGNORE NULLS OVER w n");
    }

    @Test
    public void testSortedWholeDoubleOperandAndBackwardLastKeyReportTheirOwnFirstError() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                createSortedWholeInput();
                for (boolean backward : new boolean[]{false, true}) {
                    final int stop = backward ? 19 : 1;
                    execute("UPDATE e SET p='bad_key',q='bad_value' WHERE x=" + stop);
                    final String value = "(CASE WHEN x=" + stop + " THEN q ELSE '1' END)::DECIMAL(16,0)";
                    final String key = "CASE WHEN x=" + stop + " THEN p::DECIMAL(16,0)::INT ELSE " + SORTED_KEY + " END";
                    for (String call : backward ? new String[]{"last_value(" + value + ") IGNORE NULLS"}
                            : new String[]{"avg(" + value + "::DOUBLE)", "corr(x::DOUBLE," + value + "::DOUBLE)"}) {
                        final String sql = "SELECT x," + call + " OVER (PARTITION BY " + key + " ORDER BY ts ASC " + WHOLE + ") z"
                                + sortedWholeChild(true).replace("p::DECIMAL(74,0) a,q::DECIMAL(74,0) b", "p,q");
                        final String first = backward ? "bad_key" : "bad_value";
                        TestUtils.assertContains(Assert.assertThrows(ImplicitCastException.class, () -> referenceRows(sql)).getFlyweightMessage(), first);
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        final AtomicInteger bound = observeBindings();
                        try (RecordCursorFactory factory = select(sql)) {
                            for (int open = 0; open < 2; open++) {
                                final Rnd rng = new Rnd(513, 983);
                                final Rnd initial = new Rnd(513, 983);
                                sqlExecutionContext.setRandom(rng);
                                final long before = TxIDCurrentFunctionFactory.getTxID();
                                final int[] events = new int[2];
                                TestUtils.assertContains(Assert.assertThrows(ImplicitCastException.class,
                                        () -> readBatch(factory, null, events)).getFlyweightMessage(), first);
                                Assert.assertArrayEquals(new int[]{0, 0}, events);
                                Assert.assertEquals(before, TxIDCurrentFunctionFactory.getTxID());
                                Assert.assertEquals(initial.getSeed0(), rng.getSeed0());
                                Assert.assertEquals(initial.getSeed1(), rng.getSeed1());
                            }
                        }
                        Assert.assertEquals(sql, 0, bound.get());
                    }
                    execute("UPDATE e SET p=x::STRING,q=x::STRING WHERE x=" + stop);
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
            }
        });
    }

    private void assertSortedSampleMembership(boolean paired, boolean backward, boolean waits, String... calls) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            final double[] values = new double[20];
            final double[] seconds = new double[20];
            try {
                execute("CREATE TABLE e(x LONG,ts TIMESTAMP,v DOUBLE,w DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                try (TableWriter writer = getWriter("e")) {
                    for (int x = 1; x <= 19; x++) {
                        values[x] = x % 5 == 0 ? Double.NaN : x == 7 ? Double.POSITIVE_INFINITY : x == 18 ? Double.NEGATIVE_INFINITY : x;
                        seconds[x] = x % 7 == 0 ? Double.NaN : x == 3 ? Double.POSITIVE_INFINITY : x % 3;
                        final TableWriter.Row row = writer.newRow(x);
                        row.putLong(0, x);
                        row.putDouble(2, values[x]);
                        row.putDouble(3, seconds[x]);
                        row.append();
                    }
                    writer.commit();
                }
                final Rnd end = new Rnd(513, 983);
                final String[] draws = referenceRows("SELECT " + SORTED_DRAW + " FROM long_sequence(15)", end).split("\n");
                for (boolean highFirst : new boolean[]{false, true}) {
                    final String child = sortedWholeChild(highFirst).replace("p::DECIMAL(74,0) a,q::DECIMAL(74,0) b",
                            "v,w,(CASE WHEN x%5<>0 THEN x END)::DECIMAL(30,2) d,(x%3) bucket,(x%4) ties");
                    for (String frame : new String[]{WHOLE, WHOLE_RANGE}) {
                        for (String order : frame.equals(WHOLE) ? new String[]{"ts ASC", "bucket ASC,ties DESC"} : new String[]{"ts ASC"}) {
                            final List<Integer> sorted = sortedWholeRows(highFirst, order, backward);
                            final int pending = backward ? sorted.get(0) : 6;
                            final StringBuilder stored = new StringBuilder("CASE x");
                            int position = 0;
                            int pendingDraws = -1;
                            for (int pass = 0; pass < (backward ? 1 : 2); pass++) {
                                for (int x : sorted) {
                                    if (pass == 0 && x == pending) {
                                        pendingDraws = position + (backward ? 1 : 0);
                                    }
                                    final boolean finite = Double.isFinite(values[x]) && (!paired || Double.isFinite(seconds[x]));
                                    if (backward || finite == (pass == 0)) {
                                        stored.append(" WHEN ").append(x).append(" THEN ").append(draws[++position]);
                                    }
                                }
                            }
                            Assert.assertEquals(15, position);
                            stored.append(" ELSE -1 END");
                            final Rnd prefix = new Rnd(513, 983);
                            if (waits && pendingDraws > 0) {
                                referenceRows("SELECT " + SORTED_DRAW + " FROM long_sequence(" + pendingDraws + ")", prefix);
                            }
                            for (String call : calls) {
                                final String over = " OVER (PARTITION BY %s ORDER BY " + order + " %s) z";
                                final String expected = referenceRows("SELECT x," + call + over.formatted(stored, WHOLE) + child);
                                final String operand = paired ? "w" : backward ? "d" : "v";
                                final String checked = "CASE WHEN x<>" + pending + " OR wait_wal_table('observed') THEN " + operand + " END";
                                final String selected = waits ? call.replace(operand + ")", checked + ")") : call;
                                final String sql = "SELECT x," + selected + over.formatted(SORTED_KEY, frame) + child;
                                assertSortedSampleReads(sql, expected, end, waits, prefix, pendingDraws);
                            }
                        }
                    }
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
                drainWalQueue();
            }
        });
    }

    private static void assertSortedSampleReads(String sql, String expected, Rnd end, boolean waits, Rnd prefix, int pendingDraws) throws Exception {
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        final AtomicInteger bindings = observeBindings();
        try (RecordCursorFactory factory = select(sql)) {
            for (int open = waits ? 0 : 1; open < 3; open++) {
                if (waits && open < 2) {
                    makeWalPending();
                }
                final Rnd rnd = new Rnd(513, 983);
                sqlExecutionContext.setRandom(rnd);
                final long before = TxIDCurrentFunctionFactory.getTxID();
                if (open == 0) {
                    try {
                        cancelWhilePending(factory);
                        Assert.assertEquals(sql, pendingDraws, TxIDCurrentFunctionFactory.getTxID() - before);
                        Assert.assertEquals(sql, prefix.getSeed0(), rnd.getSeed0());
                        Assert.assertEquals(sql, prefix.getSeed1(), rnd.getSeed1());
                    } finally {
                        drainWalQueue();
                    }
                } else {
                    final StringSink result = new StringSink();
                    if (open == 1) {
                        final int[] events = new int[2];
                        readBatch(factory, result, events);
                        Assert.assertArrayEquals(sql, new int[]{waits ? 1 : 0, 15}, events);
                    } else {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            CursorPrinter.println(cursor, factory.getMetadata(), result, true, false);
                        }
                    }
                    Assert.assertEquals(sql, expected, result.toString());
                    Assert.assertEquals(sql, 15, TxIDCurrentFunctionFactory.getTxID() - before);
                    Assert.assertEquals(sql, end.getSeed0(), rnd.getSeed0());
                    Assert.assertEquals(sql, end.getSeed1(), rnd.getSeed1());
                }
            }
        }
        Assert.assertEquals(sql, 0, bindings.get());
    }

    private static List<Integer> sortedWholeRows(boolean highFirst, String order, boolean backward) {
        final List<Integer> rows = new ArrayList<>();
        for (int i = 0; i < 19; i++) {
            final int x = (highFirst ? (i + 10) % 19 : i) + 1;
            if (x % 4 != 0) {
                rows.add(x);
            }
        }
        final Comparator<Integer> comparator = order.equals("ts ASC") ? Integer::compare :
                Comparator.<Integer>comparingInt(x -> x % 3).thenComparing(Comparator.<Integer>comparingInt(x -> x % 4).reversed());
        rows.sort(backward ? comparator.reversed() : comparator);
        return rows;
    }

    @Test
    public void testSortedWholeCountAndPairCopyInputBeforeKeysOrWaits() throws Exception {
        assertSortedWholeInputCopy("count(*) OVER w n,corr(x::DOUBLE,CASE WHEN x<>6 OR wait_wal_table('observed') THEN (x%7)::DOUBLE END) OVER w z");
    }

    @Test
    public void testSingleSortedWholeCountCopiesInputBeforeObtainingKeys() throws Exception {
        assertSortedWholeInputCopy("count(CASE WHEN x<>6 OR wait_wal_table('observed') THEN x END) OVER w n");
    }

    private void assertSortedWholeInputCopy(String calls) throws Exception {
        assertSortedWindowInputCopy(calls, WHOLE);
    }

    private void assertSortedWindowInputCopy(String calls, String frame) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                createSortedWholeInput();
                for (boolean highFirst : new boolean[]{false, true}) {
                    for (boolean rightFirst : new boolean[]{false, true}) {
                        execute("UPDATE e SET p='low_left',q='low_right' WHERE x=3");
                        execute("UPDATE e SET p='high_left',q='high_right' WHERE x=14");
                        final String sql = "SELECT x," + (rightFirst ? "b,a" : "a,b")
                                + "," + calls
                                + sortedWholeChild(highFirst) + " WINDOW w AS (PARTITION BY " + SORTED_KEY + " ORDER BY ts DESC " + frame + ")";
                        final String message = (highFirst ? "high_" : "low_") + (rightFirst ? "right" : "left");
                        final long beforeLegacy = TxIDCurrentFunctionFactory.getTxID();
                        TestUtils.assertContains(Assert.assertThrows(ImplicitCastException.class, () -> referenceRows(sql)).getFlyweightMessage(), message);
                        Assert.assertEquals(beforeLegacy, TxIDCurrentFunctionFactory.getTxID());
                        final AtomicInteger bindings = observeBindings();
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = select(sql)) {
                            for (int open = 0; open < 3; open++) {
                                final int[] events = new int[2];
                                final Rnd random = new Rnd(513, 983);
                                final long before = TxIDCurrentFunctionFactory.getTxID();
                                if (open == 2) {
                                    execute("UPDATE e SET p=x::STRING,q=x::STRING WHERE x=3 OR x=14");
                                }
                                if (open != 1) {
                                    makeWalPending();
                                }
                                sqlExecutionContext.setRandom(random);
                                try {
                                    if (open < 2) {
                                        final ImplicitCastException ex;
                                        if (open == 0) {
                                            ex = Assert.assertThrows(ImplicitCastException.class, () -> readBatch(factory, new StringSink(), events));
                                        } else {
                                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                                ex = Assert.assertThrows(ImplicitCastException.class, cursor::hasNext);
                                            }
                                        }
                                        TestUtils.assertContains(ex.getFlyweightMessage(), message);
                                        Assert.assertArrayEquals(new int[]{0, 0}, events);
                                        Assert.assertEquals(before, TxIDCurrentFunctionFactory.getTxID());
                                        final Rnd untouched = new Rnd(513, 983);
                                        Assert.assertEquals(untouched.getSeed0(), random.getSeed0());
                                        Assert.assertEquals(untouched.getSeed1(), random.getSeed1());
                                    } else {
                                        readBatch(factory, new StringSink(), events);
                                        Assert.assertArrayEquals(new int[]{1, 15}, events);
                                        Assert.assertEquals(15, TxIDCurrentFunctionFactory.getTxID() - before);
                                    }
                                } finally {
                                    drainWalQueue();
                                }
                            }
                        }
                        Assert.assertEquals(sql, 0, bindings.get());
                    }
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testSortedWholeCountAndPairUseComparatorMembershipAcrossWaitAndReopen() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                createSortedWholeInput();
                final Rnd[] expected = new Rnd[16];
                for (int i = 0; i < 16; i++) {
                    expected[i] = new Rnd(513, 983);
                    if (i > 0) {
                        referenceRows("SELECT " + SORTED_DRAW + " FROM long_sequence(" + i + ")", expected[i]);
                    }
                }
                final String keys = referenceRows("SELECT " + SORTED_DRAW + " FROM long_sequence(15)", new Rnd(513, 983));
                final String[] draws = keys.split("\n");
                for (boolean desc : new boolean[]{false, true}) {
                    final String ordered = desc ? "desc_keys" : "asc_keys";
                    execute("CREATE TABLE " + ordered + "(x LONG,k INT)");
                    int visit = 1;
                    int atWait = 0;
                    for (int i = 1; i <= 19; i++) {
                        final int x = desc ? 20 - i : i;
                        if (x % 4 != 0) {
                            execute("INSERT INTO " + ordered + " VALUES(" + x + "," + draws[visit] + ")");
                            if (x == 6) {
                                atWait = visit;
                            }
                            visit++;
                        }
                    }
                    Assert.assertEquals(16, visit);
                    final String direction = desc ? " DESC" : " ASC";
                    for (String pair : new String[]{"corr", "covar_pop", "covar_samp"}) {
                        final String operand = "CASE WHEN x%5<>0 THEN (x%7)::DOUBLE END";
                        final String reference = pair + "(x::DOUBLE," + operand + ") OVER w z";
                        final String waiting = pair + "(x::DOUBLE,CASE WHEN x<>6 OR wait_wal_table('observed') THEN " + operand + " END) OVER w z";
                        final String count = "covar_pop".equals(pair) ? "count(CASE WHEN x%3<>0 THEN x END) OVER w n" : "count(*) OVER w n";
                        for (boolean countFirst : new boolean[]{false, true}) {
                            final String result = referenceRows("SELECT x," + (countFirst ? count + "," + reference : reference + "," + count)
                                    + " FROM " + ordered + " WINDOW w AS (PARTITION BY k ORDER BY x" + direction + " " + WHOLE + ")");
                            final String[] byRow = new String[20];
                            final String[] lines = result.split("\n");
                            for (int i = 1; i < lines.length; i++) {
                                byRow[Integer.parseInt(lines[i].substring(0, lines[i].indexOf('\t')))] = lines[i];
                            }
                            for (boolean highFirst : new boolean[]{false, true}) {
                                final String sql = "SELECT x," + (countFirst ? count + "," + waiting : waiting + "," + count)
                                        + sortedWholeChild(highFirst) + " WINDOW w AS (PARTITION BY " + SORTED_KEY + " ORDER BY ts" + direction + " " + WHOLE + ")";
                                final StringBuilder rows = new StringBuilder(lines[0]).append('\n');
                                for (int pos = 1; pos <= 19; pos++) {
                                    final int x = highFirst ? (pos + 9) % 19 + 1 : pos;
                                    if (x % 4 != 0) {
                                        rows.append(byRow[x]).append('\n');
                                    }
                                }
                                final AtomicInteger bindings = observeBindings();
                                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                                try (RecordCursorFactory factory = select(sql)) {
                                    for (int open = 0; open < 3; open++) {
                                        if (open < 2) {
                                            makeWalPending();
                                        }
                                        final Rnd actual = new Rnd(513, 983);
                                        sqlExecutionContext.setRandom(actual);
                                        final long before = TxIDCurrentFunctionFactory.getTxID();
                                        try {
                                            if (open == 0) {
                                                cancelWhilePending(factory);
                                            } else {
                                                final int[] events = new int[2];
                                                final StringSink observed = new StringSink();
                                                readBatch(factory, observed, events);
                                                Assert.assertArrayEquals(sql, new int[]{2 - open, 15}, events);
                                                Assert.assertEquals(sql, rows.toString(), observed.toString());
                                            }
                                            final int visits = open == 0 ? atWait - (countFirst ? 0 : 1) : 15;
                                            Assert.assertEquals(sql, visits, TxIDCurrentFunctionFactory.getTxID() - before);
                                            Assert.assertEquals(sql, expected[visits].getSeed0(), actual.getSeed0());
                                            Assert.assertEquals(sql, expected[visits].getSeed1(), actual.getSeed1());
                                        } finally {
                                            drainWalQueue();
                                        }
                                    }
                                }
                                Assert.assertEquals(sql, 0, bindings.get());
                            }
                        }
                    }
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testSortedWholeCountAndPairFailInComparatorAndSelectOrderAfterWait() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                createSortedWholeInput();
                execute("UPDATE e SET p='count3',q='pair3' WHERE x=3");
                execute("UPDATE e SET p='count14',q='pair14' WHERE x=14");
                for (boolean highFirst : new boolean[]{false, true}) {
                    final String child = sortedWholeChild(highFirst).replace("p::DECIMAL(74,0) a,q::DECIMAL(74,0) b", "p,q");
                    final String count = "count(p::DECIMAL(16,0)::DOUBLE) OVER w n";
                    final String pair = "corr(x::DOUBLE,CASE WHEN (x<>2 AND x<>18) OR wait_wal_table('observed') THEN q::DECIMAL(16,0)::DOUBLE END) OVER w z";
                    for (boolean desc : new boolean[]{false, true}) {
                        for (boolean countFirst : new boolean[]{false, true}) {
                            final String sql = "SELECT x," + (countFirst ? count + "," + pair : pair + "," + count) + child
                                    + " WINDOW w AS (PARTITION BY " + SORTED_KEY + " ORDER BY ts" + (desc ? " DESC " : " ASC ") + WHOLE + ")";
                            final String message = (countFirst ? "count" : "pair") + (desc ? 14 : 3);
                            TestUtils.assertContains(Assert.assertThrows(ImplicitCastException.class, () -> referenceRows(sql)).getFlyweightMessage(), message);
                            final int visit = (desc ? 5 : 3) - (countFirst ? 0 : 1);
                            final Rnd expected = new Rnd(513, 983);
                            referenceRows("SELECT " + SORTED_DRAW + " FROM long_sequence(" + visit + ")", expected);
                            final AtomicInteger bindings = observeBindings();
                            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                            try (RecordCursorFactory factory = select(sql)) {
                                for (int open = 0; open < 2; open++) {
                                    if (open == 0) {
                                        makeWalPending();
                                    }
                                    final int[] events = new int[2];
                                    final Rnd actual = new Rnd(513, 983);
                                    sqlExecutionContext.setRandom(actual);
                                    final long before = TxIDCurrentFunctionFactory.getTxID();
                                    try {
                                        final ImplicitCastException ex = Assert.assertThrows(ImplicitCastException.class, () -> readBatch(factory, null, events));
                                        TestUtils.assertContains(ex.getFlyweightMessage(), message);
                                        Assert.assertArrayEquals(new int[]{1 - open, 0}, events);
                                        Assert.assertEquals(sql, visit, TxIDCurrentFunctionFactory.getTxID() - before);
                                        Assert.assertEquals(sql, expected.getSeed0(), actual.getSeed0());
                                        Assert.assertEquals(sql, expected.getSeed1(), actual.getSeed1());
                                    } finally {
                                        drainWalQueue();
                                    }
                                }
                            }
                            Assert.assertEquals(0, bindings.get());
                        }
                    }
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testSortedWholeWindowSeesCopiedErrorBeforeLaterFilterFailure() throws Exception {
        assertSortedWholeWindowChecksInputBeforeFiltering("count(*) OVER w n,corr(x::DOUBLE,CASE WHEN x<>4099 OR wait_wal_table('observed') THEN (x%7)::DOUBLE END) OVER w z");
    }

    @Test
    public void testSingleSortedWholeCountChecksCopiedErrorsBeforeLaterFilterFailure() throws Exception {
        assertSortedWholeWindowChecksInputBeforeFiltering("count(CASE WHEN x<>4099 OR wait_wal_table('observed') THEN x END) OVER w n");
    }

    @Test
    public void testSingleSortedWholeRangeCountChecksCopiedErrorsBeforeLaterFilterFailure() throws Exception {
        assertSortedWholeWindowChecksInputBeforeFiltering("count(CASE WHEN x<>4099 OR wait_wal_table('observed') THEN x END) OVER w n", WHOLE_RANGE);
    }

    private void assertSortedWholeWindowChecksInputBeforeFiltering(String calls) throws Exception {
        assertSortedWholeWindowChecksInputBeforeFiltering(calls, WHOLE);
    }

    private void assertSortedWholeWindowChecksInputBeforeFiltering(String calls, String frame) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                execute("CREATE TABLE e AS (SELECT x,x::TIMESTAMP ts,x::STRING p,x::STRING q FROM long_sequence(8193))"
                        + " TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("UPDATE e SET p='early_projection' WHERE x=5");
                execute("UPDATE e SET q='late_filter' WHERE x=8191");
                final String branch = "SELECT x,ts,p::DECIMAL(74,0) a,q FROM e WHERE ";
                final String sql = "SELECT x,a," + calls
                        + " FROM (SELECT * FROM (" + branch + "x<=4000 UNION ALL " + branch + "x>4000 LIMIT 8193) candidates WHERE q::DECIMAL(16,0)>0::DECIMAL(16,0)) d"
                        + " WINDOW w AS (PARTITION BY " + SORTED_KEY + " ORDER BY ts DESC " + frame + ")";
                TestUtils.assertContains(Assert.assertThrows(ImplicitCastException.class, () -> referenceRows(sql)).getFlyweightMessage(), "early_projection");
                final AtomicInteger bindings = observeBindings();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    for (int open = 0; open < 3; open++) {
                        if (open == 1) {
                            execute("UPDATE e SET p='5' WHERE x=5");
                        } else if (open == 2) {
                            execute("UPDATE e SET q='8191' WHERE x=8191");
                        }
                        makeWalPending();
                        final Rnd actual = new Rnd(513, 983);
                        sqlExecutionContext.setRandom(actual);
                        final long before = TxIDCurrentFunctionFactory.getTxID();
                        final int[] events = new int[2];
                        try {
                            if (open < 2) {
                                final ImplicitCastException ex = Assert.assertThrows(ImplicitCastException.class, () -> readBatch(factory, null, events));
                                TestUtils.assertContains(ex.getFlyweightMessage(), open == 0 ? "early_projection" : "late_filter");
                                Assert.assertArrayEquals(new int[]{0, 0}, events);
                                Assert.assertEquals(before, TxIDCurrentFunctionFactory.getTxID());
                                final Rnd untouched = new Rnd(513, 983);
                                Assert.assertEquals(untouched.getSeed0(), actual.getSeed0());
                                Assert.assertEquals(untouched.getSeed1(), actual.getSeed1());
                            } else {
                                readBatch(factory, null, events);
                                Assert.assertArrayEquals(new int[]{1, 8193}, events);
                                Assert.assertEquals(8193, TxIDCurrentFunctionFactory.getTxID() - before);
                            }
                        } finally {
                            drainWalQueue();
                        }
                    }
                }
                Assert.assertEquals(0, bindings.get());
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testCachedWindowPayloadErrorsKeepSelectedRowsOnReopen() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                execute("CREATE TABLE e AS (SELECT x,x::TIMESTAMP ts,x::STRING p,x::STRING q,x::STRING unused FROM long_sequence(9000))"
                        + " TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("UPDATE e SET p='excluded_left',q='excluded_right' WHERE x=4096");

                final String branch = "SELECT x,ts,p::DECIMAL(74,0) a,q::DECIMAL(74,0) b,unused::DECIMAL(74,0) hidden FROM e";
                final String input = " FROM (" + branch + " WHERE x<=4500 AND x%4<>0 UNION ALL " + branch + " WHERE x>4500 AND x%4<>0) d";
                final String pair = "corr(x::DOUBLE,CASE WHEN x<>4099 OR wait_wal_table('observed') THEN (x%7)::DOUBLE END) OVER w z";
                final String draw = "rnd_int(0,255,0)";
                final String key = "CASE WHEN txid_current()>0 THEN " + draw + " ELSE -1 END";
                final String frame = " ORDER BY ts " + WHOLE + ")";
                // COUNT reaches its key on the waiting row. The later cast fails before that row's key.
                final int[] visits = {3075, 6146, 6750};
                final Rnd[] expected = new Rnd[visits.length];
                for (int i = 0; i < visits.length; i++) {
                    expected[i] = new Rnd(513, 983);
                    referenceRows("SELECT " + draw + " FROM e LIMIT " + visits[i], expected[i]);
                }
                for (boolean rightFirst : new boolean[]{false, true}) {
                    execute("UPDATE e SET p='payload_left',q='payload_right' WHERE x=8195");
                    final String sql = "SELECT x," + (rightFirst ? "b,a" : "a,b") + ",count(*) OVER w n," + pair + input + " WINDOW w AS (PARTITION BY ";
                    final String message = rightFirst ? "payload_right" : "payload_left";
                    final ImplicitCastException legacy = Assert.assertThrows(ImplicitCastException.class, () -> referenceRows(sql + "x%3" + frame));
                    TestUtils.assertContains(legacy.getFlyweightMessage(), message);

                    final AtomicInteger bindings = observeBindings();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql + key + frame)) {
                        for (int open = 0; open < visits.length; open++) {
                            if (open == 2) {
                                execute("UPDATE e SET p='101',q='202' WHERE x=8195");
                            } else {
                                makeWalPending();
                            }
                            final long before = TxIDCurrentFunctionFactory.getTxID();
                            final Rnd random = new Rnd(513, 983);
                            sqlExecutionContext.setRandom(random);
                            try {
                                if (open == 0) {
                                    cancelWhilePending(factory);
                                } else {
                                    final int[] events = new int[2];
                                    if (open == 1) {
                                        final ImplicitCastException error = Assert.assertThrows(ImplicitCastException.class, () -> readBatch(factory, null, events));
                                        TestUtils.assertContains(error.getFlyweightMessage(), message);
                                        Assert.assertArrayEquals(new int[]{1, 0}, events);
                                    } else {
                                        final StringSink rows = new StringSink();
                                        readBatch(factory, rows, events);
                                        Assert.assertArrayEquals(new int[]{0, 6750}, events);
                                        TestUtils.assertContains(rows, rightFirst ? "8195\t202\t101\t" : "8195\t101\t202\t");
                                    }
                                }
                                Assert.assertEquals(sql, visits[open], TxIDCurrentFunctionFactory.getTxID() - before);
                                Assert.assertEquals(sql, expected[open].getSeed0(), random.getSeed0());
                                Assert.assertEquals(sql, expected[open].getSeed1(), random.getSeed1());
                            } finally {
                                drainWalQueue();
                            }
                        }
                    }
                    Assert.assertEquals(sql, 0, bindings.get());
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testDescendingIndependentWholeCountAndPairOnIncreasingInput() throws Exception {
        assertIndependentWholeCountAndPairReadEachKey(false, independentSortedInput(false), "", true);
    }

    @Test
    public void testDescendingIndependentWholeCountStarAndPairOnScrambledInput() throws Exception {
        assertIndependentWholeCountAndPairReadEachKey(true, independentSortedInput(true), " ORDER BY CASE WHEN x>6 THEN 0 ELSE 1 END,x", true);
    }

    @Test
    public void testSortedIndependentWholeCountAndPairOnIncreasingInput() throws Exception {
        assertIndependentWholeCountAndPairReadEachKey(false, independentSortedInput(false), "", false);
    }

    @Test
    public void testSortedIndependentWholeCountAndPairOnScrambledInput() throws Exception {
        assertIndependentWholeCountAndPairReadEachKey(false, independentSortedInput(true), " ORDER BY CASE WHEN x>6 THEN 0 ELSE 1 END,x", false);
    }

    @Test
    public void testSortedIndependentWholeCountStarAndPairOnIncreasingInput() throws Exception {
        assertIndependentWholeCountAndPairReadEachKey(true, independentSortedInput(false), "", false);
    }

    @Test
    public void testSortedIndependentWholeCountStarAndPairOnScrambledInput() throws Exception {
        assertIndependentWholeCountAndPairReadEachKey(true, independentSortedInput(true), " ORDER BY CASE WHEN x>6 THEN 0 ELSE 1 END,x", false);
    }

    @Test
    public void testIndependentWholeCountAndPairReadEachKeyAtItsOwnInput() throws Exception {
        assertIndependentWholeCountAndPairReadEachKey(false, " FROM d", "", false);
    }

    @Test
    public void testIndependentWholeCountStarAndPairReadEachKeyAtItsOwnInput() throws Exception {
        assertIndependentWholeCountAndPairReadEachKey(true, " FROM d", "", false);
    }

    @Test
    public void testIndependentWholeCountAndPairStopBeforeTheUnreachedKey() throws Exception {
        assertIndependentWholeCountAndPairStopBeforeTheUnreachedKey(" FROM d");
    }

    @Test
    public void testSortedIndependentWholeCountAndPairRejectUnreachedInputOnIncreasingRows() throws Exception {
        assertIndependentWholeCountAndPairStopBeforeTheUnreachedKey(independentSortedInput(false));
    }

    @Test
    public void testSortedIndependentWholeCountAndPairRejectUnreachedInputOnScrambledRows() throws Exception {
        assertIndependentWholeCountAndPairStopBeforeTheUnreachedKey(independentSortedInput(true));
    }

    private void assertIndependentWholeCountAndPairStopBeforeTheUnreachedKey(String input) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                execute("CREATE TABLE d AS (SELECT x,x::TIMESTAMP ts,'pair_error'::STRING pv,'count_error'::STRING cv FROM long_sequence(13)) TIMESTAMP(ts)");
                execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String frame = " ORDER BY ts " + WHOLE + ")";
                for (String column : new String[]{"pv", "cv"}) {
                    final ImplicitCastException error = Assert.assertThrows(ImplicitCastException.class,
                            () -> referenceRows("SELECT " + column + "::DECIMAL(18,0) FROM d LIMIT 1"));
                    TestUtils.assertContains(error.getFlyweightMessage(), column.equals("pv") ? "pair_error" : "count_error");
                }
                final String ck = "rnd_int(0,4,0)";
                final String pk = "rnd_int(0,2,0)";
                for (boolean countFirst : new boolean[]{true, false}) {
                    for (int[] bad : new int[][]{{3, 3}, {4, 4}, {5, 9}, {9, 5}}) {
                        final int stop = Math.min(bad[0], bad[1]);
                        final boolean countWins = bad[0] < bad[1] || bad[0] == bad[1] && countFirst;
                        final boolean reachesPair = !countFirst || bad[1] < bad[0];
                        final Rnd prefix = new Rnd(513, 983);
                        int visits = 0;
                        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                        try (RecordCursorFactory draws = select("SELECT x," + pk + "," + ck + " FROM d")) {
                            sqlExecutionContext.setRandom(prefix);
                            try (RecordCursor cursor = draws.getCursor(sqlExecutionContext)) {
                                final Record row = cursor.getRecord();
                                for (int x = 1; x <= stop; x++) {
                                    Assert.assertTrue(cursor.hasNext());
                                    for (int call = 0; call < 2; call++) {
                                        final boolean isCount = (call == 0) == countFirst;
                                        if (x < stop || (isCount ? countFirst || countWins : !countFirst && countWins)) {
                                            row.getInt(isCount ? 2 : 1);
                                            visits++;
                                        }
                                        if (x == stop && isCount == countWins) {
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                        final String count = "count((CASE WHEN x=" + bad[0] + " THEN cv ELSE '1' END)::STRING::DECIMAL(18,0)) OVER (PARTITION BY (" + ck + "+txid_current())%3" + frame + " n";
                        final String pair = "corr(x,CASE WHEN x<>4 OR wait_wal_table('observed') THEN ((CASE WHEN x=" + bad[1] + " THEN pv ELSE '1' END)::STRING::DECIMAL(18,0))::DOUBLE END)"
                                + " OVER (PARTITION BY (" + pk + "+txid_current())%3" + frame + " z";
                        final String sql = "SELECT " + (countFirst ? count + "," + pair : pair + "," + count) + input;
                        final AtomicInteger bindings = observeBindings();
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = select(sql)) {
                            for (int open = 0; open < 2; open++) {
                                makeWalPending();
                                sqlExecutionContext.setRandom(new Rnd(513, 983));
                                final Rnd actual = sqlExecutionContext.getRandom();
                                final long before = TxIDCurrentFunctionFactory.getTxID();
                                final int[] events = {0, 0};
                                try {
                                    final ImplicitCastException error = Assert.assertThrows(ImplicitCastException.class, () -> readBatch(factory, null, events));
                                    TestUtils.assertContains(error.getFlyweightMessage(), countWins ? "count_error" : "pair_error");
                                    Assert.assertEquals(sql, stop > 4 || stop == 4 && reachesPair ? 1 : 0, events[0]);
                                    Assert.assertEquals(sql, 0, events[1]);
                                    Assert.assertEquals(sql, visits, TxIDCurrentFunctionFactory.getTxID() - before);
                                    Assert.assertEquals(sql, prefix.getSeed0(), actual.getSeed0());
                                    Assert.assertEquals(sql, prefix.getSeed1(), actual.getSeed1());
                                } finally {
                                    drainWalQueue();
                                }
                            }
                        }
                        Assert.assertEquals(sql, 0, bindings.get());
                    }
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testNamedWholeWindowCountsAllRowsWithTheSameKeysAsAPairedAggregate() throws Exception {
        assertNamedCountAndPairShareMembership("count(*)");
    }

    @Test
    public void testNamedWholeWindowCountsValuesWithTheSameKeysAsAPairedAggregate() throws Exception {
        assertNamedCountAndPairShareMembership("count(v)");
    }

    @Test
    public void testNamedWholeCountAndPairCheckTheCopiedRecordBeforeAcquiringItsKey() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                execute("CREATE TABLE d AS (SELECT x,x::TIMESTAMP ts,CASE WHEN x=7 THEN 'copied_named_seven' ELSE '1' END amt FROM long_sequence(13)) TIMESTAMP(ts)");
                execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String branch = "SELECT x,ts,amt::DECIMAL(76,0) amount FROM d";
                final String source = " FROM (" + branch + " UNION ALL " + branch + " WHERE x<0) data";
                final String draw = "rnd_int(0,2,0)";
                final String key = "CASE WHEN txid_current()>0 THEN " + draw + " ELSE -1 END";
                final Rnd[] expected = new Rnd[7];
                for (int draws : new int[]{2, 3, 6}) {
                    expected[draws] = new Rnd(513, 983);
                    referenceRows("SELECT " + draw + " FROM d LIMIT " + draws, expected[draws]);
                }
                for (String count : new String[]{"count(*) OVER w n", "count(x) OVER w n"}) {
                    for (boolean countFirst : new boolean[]{false, true}) {
                        final String pair = "corr(x::DOUBLE,CASE WHEN x<>3 OR wait_wal_table('observed') THEN (x%5)::DOUBLE END) OVER w z";
                        final String prefix = "SELECT x,amount," + (countFirst ? count + "," + pair : pair + "," + count)
                                + source + " WINDOW w AS (PARTITION BY ";
                        final String frame = " ORDER BY ts " + WHOLE + ")";
                        final ImplicitCastException reference = Assert.assertThrows(ImplicitCastException.class,
                                () -> referenceRows(prefix + "x%3" + frame));
                        TestUtils.assertContains(reference.getFlyweightMessage(), "copied_named_seven");
                        final String sql = prefix + key + frame;
                        final AtomicInteger bound = observeBindings();
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = select(sql)) {
                            for (int open = 0; open < 3; open++) {
                                if (open < 2) {
                                    makeWalPending();
                                }
                                final Rnd random = new Rnd(513, 983);
                                sqlExecutionContext.setRandom(random);
                                final long before = TxIDCurrentFunctionFactory.getTxID();
                                try {
                                    final int reached;
                                    if (open == 0) {
                                        cancelWhilePending(factory);
                                        reached = countFirst ? 3 : 2;
                                    } else {
                                        final int[] events = new int[2];
                                        final ImplicitCastException error = Assert.assertThrows(ImplicitCastException.class, () -> readBatch(factory, null, events));
                                        TestUtils.assertContains(error.getFlyweightMessage(), "copied_named_seven");
                                        Assert.assertArrayEquals(sql, new int[]{open == 1 ? 1 : 0, 0}, events);
                                        reached = 6;
                                    }
                                    Assert.assertEquals(sql, reached, TxIDCurrentFunctionFactory.getTxID() - before);
                                    Assert.assertEquals(sql, expected[reached].getSeed0(), random.getSeed0());
                                    Assert.assertEquals(sql, expected[reached].getSeed1(), random.getSeed1());
                                    Assert.assertEquals(sql, 0, bound.get());
                                } finally {
                                    drainWalQueue();
                                }
                            }
                        }
                    }
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testCopiedWindowInputAllowsEarlierCountWaitAndPrecedesBothBackwardLastCalls() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                execute("CREATE TABLE d AS (SELECT x,x::TIMESTAMP ts,CASE WHEN x=7 THEN 'copied_row_seven' ELSE '1' END amt FROM long_sequence(13)) TIMESTAMP(ts)");
                execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String branch = "SELECT x,ts,amt::DECIMAL(76,0) amount FROM d";
                final String draw = "rnd_int(0,2,0)";
                final String key = "CASE WHEN txid_current()>0 THEN " + draw + " ELSE -1 END";
                final Rnd pending = new Rnd(513, 983);
                referenceRows("SELECT " + draw + " FROM d LIMIT 3", pending);
                final Rnd beforeCopy = new Rnd(513, 983);
                referenceRows("SELECT " + draw + " FROM d LIMIT 6", beforeCopy);
                for (String call : new String[]{"count($)", "last_value($)", "last_value($) IGNORE NULLS"}) {
                    final boolean forward = call.startsWith("count");
                    final String value = "CASE WHEN x<>" + (forward ? 3 : 13) + " OR wait_wal_table('observed') THEN amount END";
                    final String sql = "SELECT x," + call.replace("$", value) + " OVER (PARTITION BY " + key + " ORDER BY ts " + WHOLE
                            + ") FROM (" + branch + " UNION ALL " + branch + " WHERE x<0) data";
                    final AtomicInteger bindings = observeBindings();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int open = 0; open < 3; open++) {
                            makeWalPending();
                            final long before = TxIDCurrentFunctionFactory.getTxID();
                            final Rnd random = new Rnd(513, 983);
                            sqlExecutionContext.setRandom(random);
                            try {
                                if (forward && open == 1) {
                                    cancelWhilePending(factory);
                                    Assert.assertEquals(sql, 3, TxIDCurrentFunctionFactory.getTxID() - before);
                                    Assert.assertEquals(sql, pending.getSeed0(), random.getSeed0());
                                    Assert.assertEquals(sql, pending.getSeed1(), random.getSeed1());
                                } else {
                                    final int[] events = {0, 0};
                                    final ImplicitCastException error = Assert.assertThrows(ImplicitCastException.class, () -> readBatch(factory, null, events));
                                    TestUtils.assertContains(error.getFlyweightMessage(), "copied_row_seven");
                                    Assert.assertArrayEquals(sql, new int[]{forward ? 1 : 0, 0}, events);
                                    Assert.assertEquals(sql, forward ? 6 : 0, TxIDCurrentFunctionFactory.getTxID() - before);
                                    final Rnd expected = forward ? beforeCopy : new Rnd(513, 983);
                                    Assert.assertEquals(sql, expected.getSeed0(), random.getSeed0());
                                    Assert.assertEquals(sql, expected.getSeed1(), random.getSeed1());
                                }
                            } finally {
                                drainWalQueue();
                            }
                        }
                    }
                    Assert.assertEquals(sql, 0, bindings.get());
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testGroupedWholePairsCompareBothCallOrdersBeforeAndAfterWalProgress() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                execute("CREATE TABLE d AS (SELECT x,x::TIMESTAMP ts,'pair_input'::STRING pv,'count_input'::STRING cv FROM long_sequence(13)) TIMESTAMP(ts)");
                execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String draw = "rnd_int(0,2,0)";
                for (boolean badKey : new boolean[]{false, true}) {
                    for (boolean pairFirst : new boolean[]{false, true}) {
                        for (int pairBad : new int[]{4, 5}) {
                            for (int countBad : new int[]{3, 4, 5}) {
                                final int stop = Math.min(pairBad, countBad);
                                final boolean pairReached = pairFirst || countBad > stop;
                                final boolean pairFails = pairBad < countBad || pairBad == countBad && pairFirst;
                                final int visits = stop - 1 + (pairFirst && pairBad > stop || badKey && pairFails ? 1 : 0);
                                final Rnd expected = new Rnd(513, 983);
                                referenceRows("SELECT " + draw + " FROM d LIMIT " + visits, expected);
                                final String cast = "(CASE WHEN x=" + pairBad + " THEN pv ELSE '1' END)::STRING::DECIMAL(18,0)";
                                final String key = "CASE WHEN txid_current()>0 THEN " + (badKey ? "CASE WHEN " + draw + ">=0 THEN (" + cast + ")::LONG ELSE -2 END" : draw) + " ELSE -1 END";
                                final String pairValue = "CASE WHEN x<>4 OR wait_wal_table('observed') THEN " + (badKey ? "x::DOUBLE" : "(" + cast + ")::DOUBLE") + " END";
                                final String pair = "covar_pop(" + pairValue + ",x::DOUBLE) OVER (PARTITION BY " + key + " ORDER BY ts " + WHOLE + ") a";
                                final String count = "count((CASE WHEN x=" + countBad + " THEN cv ELSE '1' END)::STRING::DECIMAL(18,0))"
                                        + " OVER (PARTITION BY x%3 ORDER BY ts " + WHOLE + ") n";
                                final String sql = "SELECT " + (pairFirst ? pair + "," + count : count + "," + pair) + " FROM d";
                                final long legacyBefore = TxIDCurrentFunctionFactory.getTxID();
                                final Rnd legacyRandom = new Rnd(513, 983);
                                final ImplicitCastException first = Assert.assertThrows(ImplicitCastException.class, () -> referenceRows(sql, legacyRandom));
                                TestUtils.assertContains(first.getFlyweightMessage(), pairFails ? "pair_input" : "count_input");
                                Assert.assertEquals(sql, visits, TxIDCurrentFunctionFactory.getTxID() - legacyBefore);
                                Assert.assertEquals(sql, expected.getSeed0(), legacyRandom.getSeed0());
                                Assert.assertEquals(sql, expected.getSeed1(), legacyRandom.getSeed1());
                                final AtomicInteger bindings = observeBindings();
                                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                                try (RecordCursorFactory factory = select(sql)) {
                                    for (int open = 0; open < 2; open++) {
                                        makeWalPending();
                                        final Rnd actual = new Rnd(513, 983);
                                        sqlExecutionContext.setRandom(actual);
                                        final long before = TxIDCurrentFunctionFactory.getTxID();
                                        final int[] events = {0, 0};
                                        try {
                                            final ImplicitCastException error = Assert.assertThrows(ImplicitCastException.class, () -> readBatch(factory, null, events));
                                            TestUtils.assertContains(error.getFlyweightMessage(), pairFails ? "pair_input" : "count_input");
                                            Assert.assertEquals(sql, stop > 4 || stop == 4 && pairReached ? 1 : 0, events[0]);
                                            Assert.assertEquals(sql, 0, events[1]);
                                            Assert.assertEquals(sql, visits, TxIDCurrentFunctionFactory.getTxID() - before);
                                            Assert.assertEquals(sql, expected.getSeed0(), actual.getSeed0());
                                            Assert.assertEquals(sql, expected.getSeed1(), actual.getSeed1());
                                        } finally {
                                            drainWalQueue();
                                        }
                                    }
                                }
                                Assert.assertEquals(sql, 0, bindings.get());
                            }
                        }
                    }
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testWholeCountAndDecimalSiblingsStopAtTheFirstReachedSlot() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                execute("CREATE TABLE d AS (SELECT x,x::TIMESTAMP ts,CASE WHEN x>0 THEN 'count_error' ELSE '0' END c,"
                        + "CASE WHEN x>0 THEN 'sum_error' ELSE '0' END s FROM long_sequence(6)) TIMESTAMP(ts)");
                execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String draw = "rnd_int(0,2,0)";
                final String key = "CASE WHEN txid_current()>0 THEN " + draw + " ELSE -1 END";
                for (boolean countFirst : new boolean[]{true, false}) {
                    for (int countBad : new int[]{3, 4}) {
                        for (int sumBad : new int[]{3, 4}) {
                            final int stop = Math.min(countBad, sumBad);
                            final boolean reachesCount = countFirst || countBad < sumBad;
                            final int keys = stop - 1 + (reachesCount ? 1 : 0);
                            final Rnd prefix = new Rnd(513, 983);
                            referenceRows("SELECT " + draw + " FROM d LIMIT " + keys, prefix);
                            final String sum = "sum((CASE WHEN x=" + sumBad + " THEN s ELSE '1' END)::STRING::DECIMAL(30,0))"
                                    + " OVER (PARTITION BY x%3 ORDER BY ts " + WHOLE + ") total";
                            for (int wait : new int[]{3, 4}) {
                                final String value = "CASE WHEN x<>" + wait + " OR wait_wal_table('observed') THEN (CASE WHEN x=" + countBad
                                        + " THEN c ELSE '1' END)::STRING::DECIMAL(30,0) END";
                                final String count = "count(" + value + ") OVER (PARTITION BY " + key + " ORDER BY ts " + WHOLE + ") n";
                                final String sql = "SELECT " + (countFirst ? count + "," + sum : sum + "," + count) + " FROM d";
                                final AtomicInteger bindings = observeBindings();
                                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                                try (RecordCursorFactory factory = select(sql)) {
                                    for (int open = 0; open < 2; open++) {
                                        makeWalPending();
                                        final Rnd actual = new Rnd(513, 983);
                                        sqlExecutionContext.setRandom(actual);
                                        final long transactions = TxIDCurrentFunctionFactory.getTxID();
                                        final int[] events = {0, 0};
                                        try {
                                            final ImplicitCastException error = Assert.assertThrows(ImplicitCastException.class,
                                                    () -> readBatch(factory, null, events));
                                            TestUtils.assertContains(error.getFlyweightMessage(), countBad < sumBad || countBad == sumBad && countFirst ? "count_error" : "sum_error");
                                            Assert.assertEquals(sql, wait < stop || wait == stop && reachesCount ? 1 : 0, events[0]);
                                            Assert.assertEquals(sql, 0, events[1]);
                                            Assert.assertEquals(sql, keys, TxIDCurrentFunctionFactory.getTxID() - transactions);
                                            Assert.assertEquals(sql, prefix.getSeed0(), actual.getSeed0());
                                            Assert.assertEquals(sql, prefix.getSeed1(), actual.getSeed1());
                                        } finally {
                                            drainWalQueue();
                                        }
                                    }
                                }
                                Assert.assertEquals(sql, 0, bindings.get());
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
                engine.getBatchTestHooks().setCompileObserver(null);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testWholeChangingCountBeforeASeparateFallibleSum() throws Exception {
        assertChangingCountWithFallibleSum(0);
    }

    @Test
    public void testWholeChangingCountAfterASeparateFallibleSum() throws Exception {
        assertChangingCountWithFallibleSum(1);
    }

    @Test
    public void testWholeChangingCountBetweenTwoIndependentDecimalSums() throws Exception {
        assertChangingCountWithFallibleSum(2);
    }

    private void assertChangingCountWithFallibleSum(int position) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                execute("CREATE TABLE d AS (SELECT x,x::TIMESTAMP ts,CASE WHEN x%4<>0 THEN x END v FROM long_sequence(13)) TIMESTAMP(ts)");
                execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String draw = "rnd_int(0,2,0)";
                execute("CREATE TABLE picked(x LONG,ts TIMESTAMP,v LONG,k INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                final Rnd end = new Rnd(513, 983);
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                try (RecordCursorFactory factory = select("SELECT x,ts,v," + draw + " FROM d"); TableWriter writer = getWriter("picked")) {
                    sqlExecutionContext.setRandom(end);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final Record source = cursor.getRecord();
                        while (cursor.hasNext()) {
                            final TableWriter.Row row = writer.newRow(source.getTimestamp(1));
                            row.putLong(0, source.getLong(0));
                            row.putLong(2, source.getLong(2));
                            row.putInt(3, source.getInt(3));
                            row.append();
                        }
                    }
                    writer.commit();
                }
                final Rnd prefix = new Rnd(513, 983);
                referenceRows("SELECT " + draw + " FROM d LIMIT 4", prefix);
                final String sum = "sum((CASE WHEN x>0 THEN v::STRING ELSE 'bad_sum' END)::STRING::DECIMAL(30,0))"
                        + " OVER (PARTITION BY x%%3 ORDER BY ts " + WHOLE + ") s";
                final String count = "count(%s) OVER (PARTITION BY %s ORDER BY ts " + WHOLE + ") n";
                final String sql = switch (position) {
                    case 0 -> "SELECT x," + count + "," + sum + " FROM %s";
                    case 1 -> "SELECT x," + sum + "," + count + " FROM %s";
                    default -> "SELECT x," + sum + "," + count + ",sum((v+1)::DECIMAL(20,0)) OVER (PARTITION BY x%%4 ORDER BY ts " + WHOLE + ") u FROM %s";
                };
                final String expected = referenceRows(sql.formatted("v", "k", "picked"));
                final String batch = sql.formatted("CASE WHEN x<>4 OR wait_wal_table('observed') THEN v END", draw, "d");
                final AtomicInteger bindings = observeBindings();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(batch)) {
                    for (int open = 0; open < 3; open++) {
                        if (open < 2) {
                            makeWalPending();
                        }
                        final Rnd random = new Rnd(513, 983);
                        sqlExecutionContext.setRandom(random);
                        try {
                            if (open == 0) {
                                cancelWhilePending(factory);
                                Assert.assertEquals(batch, prefix.getSeed0(), random.getSeed0());
                                Assert.assertEquals(batch, prefix.getSeed1(), random.getSeed1());
                            } else {
                                final StringSink actual = new StringSink();
                                if (open == 1) {
                                    final int[] events = {0, 0};
                                    readBatch(factory, actual, events);
                                    Assert.assertEquals(batch, 1, events[0]);
                                    Assert.assertEquals(batch, 13, events[1]);
                                } else {
                                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                        CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                                    }
                                }
                                Assert.assertEquals(batch, expected, actual.toString());
                                Assert.assertEquals(batch, end.getSeed0(), random.getSeed0());
                                Assert.assertEquals(batch, end.getSeed1(), random.getSeed1());
                            }
                        } finally {
                            drainWalQueue();
                        }
                    }
                }
                Assert.assertEquals(batch, 0, bindings.get());
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
                engine.getBatchTestHooks().setCompileObserver(null);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testWholeDecimalAveragesKeepTheFirstPartitionOfEveryPhysicalWidth() throws Exception {
        final int[] precisions = {2, 4, 9, 18, 38, 76};
        final String[] calls = new String[2 * precisions.length];
        for (int i = 0; i < precisions.length; i++) {
            final String input = "(%s)::DECIMAL(" + precisions[i] + ",0)";
            calls[2 * i] = "avg(" + input + ")";
            calls[2 * i + 1] = "avg(" + input + "," + (precisions[i] == 76 ? 0 : 2) + ")";
        }
        assertWholeDecimalAverages(calls);
    }

    private static void assertWholeDecimalAverages(String[] calls) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                execute("CREATE TABLE d AS (SELECT x,x::TIMESTAMP ts FROM long_sequence(13)) TIMESTAMP(ts)");
                execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE TABLE materialized(x LONG,ts TIMESTAMP,v DOUBLE,k INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                final int[] keys = new int[14];
                final double[] values = new double[14];
                final Rnd model = new Rnd(513, 983);
                long pending0 = 0;
                long pending1 = 0;
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                try (RecordCursorFactory factory = select("SELECT x,rnd_int(1,23,0),rnd_int(0,2,0) FROM d")) {
                    sqlExecutionContext.setRandom(model);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final Record row = cursor.getRecord();
                        while (cursor.hasNext()) {
                            final int x = (int) row.getLong(0);
                            if (x == 4) {
                                pending0 = model.getSeed0();
                                pending1 = model.getSeed1();
                            }
                            if (x > 2) {
                                values[x] = row.getInt(1);
                                keys[x] = row.getInt(2);
                            }
                        }
                    }
                }
                // These two rows first need their group when the completed results are read.
                try (RecordCursorFactory factory = select("SELECT rnd_int(0,2,0) FROM d LIMIT 2")) {
                    sqlExecutionContext.setRandom(model);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        for (int x = 1; x <= 2; x++) {
                            Assert.assertTrue(cursor.hasNext());
                            keys[x] = cursor.getRecord().getInt(0);
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
                try (TableWriter writer = getWriter("materialized")) {
                    for (int x = 1; x <= 13; x++) {
                        final TableWriter.Row row = writer.newRow(x);
                        row.putLong(0, x);
                        if (x > 2) {
                            row.putDouble(2, values[x]);
                        }
                        row.putInt(3, keys[x]);
                        row.append();
                    }
                    writer.commit();
                }
                final String expression = "CASE WHEN x<>4 OR wait_wal_table('observed') THEN CASE WHEN x>2 THEN rnd_int(1,23,0)::DOUBLE END END";
                for (String call : calls) {
                    final String expected = referenceRows("SELECT x," + call.formatted("v") + " OVER (PARTITION BY k ORDER BY ts " + WHOLE + ") z FROM materialized");
                    final String sql = "SELECT x," + call.formatted(expression) + " OVER (PARTITION BY rnd_int(0,2,0) ORDER BY ts " + WHOLE + ") z FROM d";
                    final AtomicInteger bindings = observeBindings();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int open = 0; open < 3; open++) {
                            if (open < 2) {
                                makeWalPending();
                            }
                            final Rnd random = new Rnd(513, 983);
                            sqlExecutionContext.setRandom(random);
                            if (open == 0) {
                                try {
                                    cancelWhilePending(factory);
                                    Assert.assertEquals(sql, pending0, random.getSeed0());
                                    Assert.assertEquals(sql, pending1, random.getSeed1());
                                } finally {
                                    drainWalQueue();
                                }
                            } else {
                                final StringSink actual = new StringSink();
                                if (open == 1) {
                                    final int[] events = {0, 0};
                                    readBatch(factory, actual, events);
                                    Assert.assertEquals(sql, 1, events[0]);
                                    Assert.assertEquals(sql, 13, events[1]);
                                } else {
                                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                        CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                                    }
                                }
                                Assert.assertEquals(sql, expected, actual.toString());
                                Assert.assertEquals(sql, model.getSeed0(), random.getSeed0());
                                Assert.assertEquals(sql, model.getSeed1(), random.getSeed1());
                            }
                        }
                    }
                    Assert.assertEquals(sql, 0, bindings.get());
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setQueryEngine(saved);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testAllNullWholeAveragesFirstCreateTheirPartitionsInResultOrder() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                execute("CREATE TABLE d AS (SELECT x,x::TIMESTAMP ts,CASE WHEN x>100000 THEN x::DECIMAL(76,0) END v "
                        + "FROM long_sequence(4107)) TIMESTAMP(ts)");
                execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String arg = "CASE WHEN x<>4104 OR wait_wal_table('observed') THEN v END";
                final String key = "CASE WHEN txid_current()>0 THEN x%4099 ELSE -x END";
                for (String call : new String[]{"avg(%s)", "avg(%s,0)"}) {
                    final String expected = referenceRows("SELECT x," + call.formatted("v") + " OVER (PARTITION BY x%4099 ORDER BY ts " + WHOLE + ") z FROM d");
                    final String sql = "SELECT x," + call.formatted(arg) + " OVER (PARTITION BY " + key + " ORDER BY ts " + WHOLE + ") z FROM d";
                    final AtomicInteger bindings = observeBindings();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int open = 0; open < 2; open++) {
                            makeWalPending();
                            final long transactions = TxIDCurrentFunctionFactory.getTxID();
                            if (open == 0) {
                                try {
                                    cancelWhilePending(factory);
                                    Assert.assertEquals(sql, 0, TxIDCurrentFunctionFactory.getTxID() - transactions);
                                } finally {
                                    drainWalQueue();
                                }
                            } else {
                                final StringSink rows = new StringSink();
                                final int[] events = {0, 0};
                                readBatch(factory, rows, events);
                                Assert.assertEquals(sql, 1, events[0]);
                                Assert.assertEquals(sql, 4107, events[1]);
                                Assert.assertEquals(sql, expected, rows.toString());
                                Assert.assertEquals(sql, 4107, TxIDCurrentFunctionFactory.getTxID() - transactions);
                            }
                        }
                    }
                    Assert.assertEquals(sql, 0, bindings.get());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(saved);
                engine.getBatchTestHooks().setCompileObserver(null);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testWholeDecimalSumResumesAfterDrawingThePendingValue() throws Exception {
        assertPendingDecimalValueAndPartition(false);
    }

    @Test
    public void testWholeDecimalAverageResumesBeforeReadingThePendingPartition() throws Exception {
        assertPendingDecimalValueAndPartition(true);
    }

    private static void assertPendingDecimalValueAndPartition(boolean average) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                WindowWholeRandomPartitionTest.createInput(13);
                execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String key = "rnd_int(0,2,0)";
                final String before = "rnd_int(1,17,0)";
                final String after = "rnd_int(1,23,0)";
                final String operand = "CASE WHEN " + before + ">0 THEN " + after + " END";
                final String first = average ? operand : key;
                final String second = average ? key : operand;
                final String function = average ? "avg" : "sum";
                final Rnd end = WindowWholeRandomPartitionTest.storeKeys("picked", first, second);
                final String expected = referenceRows("SELECT x," + function + "(" + (average ? "k" : "j")
                        + "::DECIMAL(30,0)) OVER (PARTITION BY " + (average ? "j" : "k") + " ORDER BY ts " + WHOLE + ") z FROM picked");
                final Rnd prefix = new Rnd(513, 983);
                referenceRows("SELECT " + first + "," + second + " FROM d LIMIT 3", prefix);
                referenceRows("SELECT " + (average ? before : key + "," + before) + " FROM d LIMIT 1", prefix);
                final String sql = "SELECT x," + function + "((CASE WHEN " + before + ">0 AND (x<>4 OR wait_wal_table('observed')) THEN " + after
                        + " END)::DECIMAL(30,0)) OVER (PARTITION BY " + key + " ORDER BY ts " + WHOLE + ") z FROM d";
                final AtomicInteger bindings = observeBindings();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    for (int open = 0; open < 3; open++) {
                        if (open < 2) {
                            makeWalPending();
                        }
                        final Rnd random = new Rnd(513, 983);
                        sqlExecutionContext.setRandom(random);
                        if (open == 0) {
                            try {
                                cancelWhilePending(factory);
                                Assert.assertEquals(sql, prefix.getSeed0(), random.getSeed0());
                                Assert.assertEquals(sql, prefix.getSeed1(), random.getSeed1());
                            } finally {
                                drainWalQueue();
                            }
                        } else {
                            final StringSink rows = new StringSink();
                            if (open == 1) {
                                final int[] events = {0, 0};
                                readBatch(factory, rows, events);
                                Assert.assertEquals(sql, 1, events[0]);
                                Assert.assertEquals(sql, 13, events[1]);
                            } else {
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    CursorPrinter.println(cursor, factory.getMetadata(), rows, true, false);
                                }
                            }
                            Assert.assertEquals(sql, expected, rows.toString());
                            Assert.assertEquals(sql, end.getSeed0(), random.getSeed0());
                            Assert.assertEquals(sql, end.getSeed1(), random.getSeed1());
                        }
                    }
                }
                Assert.assertEquals(sql, 0, bindings.get());
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
                engine.getBatchTestHooks().setCompileObserver(null);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testWholeDecimalSumVisitsTheKeyBeforeItsWaitingOrFailingOperand() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                WindowWholeRandomPartitionTest.createInput(13);
                execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String draw = "rnd_int(0,2,0)";
                final Rnd end = WindowWholeRandomPartitionTest.storeKeys("picked", draw, null);
                final String prefixSql = "SELECT " + draw + " FROM d LIMIT ";
                final Rnd waiting = new Rnd(513, 983);
                referenceRows(prefixSql + 4, waiting);
                final String expected = referenceRows("SELECT x,sum(v::DECIMAL(76,0)) OVER (PARTITION BY k ORDER BY ts " + WHOLE + ") s FROM picked");
                for (int bad : new int[]{0, 3, 4, 5}) {
                    final String cast = "(CASE WHEN x=" + bad + " THEN 'bad_window_value' ELSE v::STRING END)::STRING::DECIMAL(76,0)";
                    final String sql = "SELECT x,sum(CASE WHEN x<>4 OR wait_wal_table('observed') THEN " + cast
                            + " END) OVER (PARTITION BY " + draw + " ORDER BY ts " + WHOLE + ") s FROM d";
                    final Rnd failureEnd = new Rnd(513, 983);
                    if (bad > 0) {
                        referenceRows(prefixSql + bad, failureEnd);
                    }
                    final AtomicInteger bindings = observeBindings();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int open = 0; open < 2; open++) {
                            makeWalPending();
                            final Rnd random = new Rnd(513, 983);
                            sqlExecutionContext.setRandom(random);
                            final int[] events = {0, 0};
                            try {
                                if (bad == 0 && open == 0) {
                                    cancelWhilePending(factory);
                                    Assert.assertEquals(sql, waiting.getSeed0(), random.getSeed0());
                                    Assert.assertEquals(sql, waiting.getSeed1(), random.getSeed1());
                                } else if (bad == 0) {
                                    final StringSink rows = new StringSink();
                                    readBatch(factory, rows, events);
                                    Assert.assertEquals(sql, 1, events[0]);
                                    Assert.assertEquals(sql, 13, events[1]);
                                    Assert.assertEquals(sql, expected, rows.toString());
                                    Assert.assertEquals(sql, end.getSeed0(), random.getSeed0());
                                    Assert.assertEquals(sql, end.getSeed1(), random.getSeed1());
                                } else {
                                    final ImplicitCastException error = Assert.assertThrows(ImplicitCastException.class, () -> readBatch(factory, null, events));
                                    TestUtils.assertContains(error.getFlyweightMessage(), "bad_window_value");
                                    Assert.assertEquals(sql, 0, events[1]);
                                    Assert.assertEquals(sql, bad >= 4 ? 1 : 0, events[0]);
                                    Assert.assertEquals(sql, failureEnd.getSeed0(), random.getSeed0());
                                    Assert.assertEquals(sql, failureEnd.getSeed1(), random.getSeed1());
                                }
                            } finally {
                                drainWalQueue();
                            }
                        }
                    }
                    Assert.assertEquals(sql, 0, bindings.get());
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
                engine.getBatchTestHooks().setCompileObserver(null);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testDistinctBoundWindowArgumentsKeepOnlyThePendingRow() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                execute("CREATE TABLE d AS (SELECT x,x::TIMESTAMP ts FROM long_sequence(13)) TIMESTAMP(ts)");
                execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String counts = "count(CASE WHEN x<>99 OR wait_wal_table('observed') THEN "
                        + "CASE WHEN rnd_int(0,9,0)>3 THEN x END END)";
                final String later = "count(CASE WHEN rnd_int(0,9,0)>0 THEN CASE WHEN x<>4 OR wait_wal_table('observed') THEN x END END)";
                final String group = " OVER (PARTITION BY CASE WHEN x<0 THEN (x::STRING::DECIMAL(30,0))::LONG ELSE x%3 END ORDER BY ts " + WHOLE + ")";
                final String sql = "SELECT x," + counts + group + " a," + later + group + " b FROM d";
                final Rnd model = new Rnd(513, 983);
                final int[] ca = new int[3];
                final int[] cb = new int[3];
                long atWait0 = 0;
                long atWait1 = 0;
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                try (RecordCursorFactory factory = select("SELECT x,rnd_int(0,9,0),rnd_int(0,9,0) FROM d")) {
                    sqlExecutionContext.setRandom(model);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final Record row = cursor.getRecord();
                        while (cursor.hasNext()) {
                            final int x = (int) row.getLong(0);
                            if (row.getInt(1) > 3) {
                                ca[x % 3]++;
                            }
                            final int b = row.getInt(2);
                            if (b > 0) {
                                cb[x % 3]++;
                            }
                            if (x == 4) {
                                Assert.assertTrue(b > 0);
                                atWait0 = model.getSeed0();
                                atWait1 = model.getSeed1();
                            }
                        }
                    }
                }
                final StringSink expected = new StringSink();
                expected.put("x\ta\tb\n");
                for (int x = 1; x <= 13; x++) {
                    expected.put(x).put('\t').put(ca[x % 3]).put('\t').put(cb[x % 3]).put('\n');
                }
                final AtomicInteger bindings = observeBindings();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    for (int open = 0; open < 3; open++) {
                        if (open < 2) {
                            makeWalPending();
                        }
                        final Rnd random = new Rnd(513, 983);
                        sqlExecutionContext.setRandom(random);
                        if (open == 0) {
                            try {
                                cancelWhilePending(factory);
                                Assert.assertEquals(sql, atWait0, random.getSeed0());
                                Assert.assertEquals(sql, atWait1, random.getSeed1());
                            } finally {
                                drainWalQueue();
                            }
                        } else {
                            final StringSink actual = new StringSink();
                            final int[] events = {0, 0};
                            readBatch(factory, actual, events);
                            Assert.assertEquals(sql, open == 1 ? 1 : 0, events[0]);
                            Assert.assertEquals(sql, expected.toString(), actual.toString());
                            Assert.assertEquals(sql, model.getSeed0(), random.getSeed0());
                            Assert.assertEquals(sql, model.getSeed1(), random.getSeed1());
                        }
                    }
                }
                Assert.assertTrue(sql, bindings.get() >= 2);
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
                engine.getBatchTestHooks().setCompileObserver(null);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testBoundBackwardWalResumeKeepsTheCompletedForwardGroup() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                createInput();
                final AtomicInteger bindings = observeBindings();
                final String count = "count(*) OVER (PARTITION BY CASE WHEN x=6 THEN txid_current()%3 ELSE x%3 END ORDER BY ts " + WHOLE + ")";
                final String last = "last_value(CASE WHEN x=13 AND wait_wal_table('observed') THEN "
                        + "(CASE WHEN x=13 THEN 'bad_window_value' ELSE '1' END)::STRING::DECIMAL(30,0) ELSE x::DECIMAL(30,0) END)"
                        + " IGNORE NULLS OVER (PARTITION BY x%3 ORDER BY ts " + WHOLE + ")";
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                for (String projection : new String[]{count + "," + last, last + "," + count}) {
                    final String sql = "SELECT " + projection + " FROM d";
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int open = 0; open < 2; open++) {
                            makeWalPending();
                            final long before = TxIDCurrentFunctionFactory.getTxID();
                            final int[] events = {0, 0};
                            try {
                                final RuntimeException failure = Assert.assertThrows(RuntimeException.class, () -> readBatch(factory, null, events));
                                Assert.assertTrue(sql + " " + failure, failure.getMessage().contains("bad_window_value"));
                                Assert.assertEquals(sql, 1, events[0]);
                                Assert.assertEquals(sql, 0, events[1]);
                                Assert.assertEquals(sql, 1, TxIDCurrentFunctionFactory.getTxID() - before);
                            } finally {
                                drainWalQueue();
                            }
                        }
                    }
                }
                Assert.assertTrue(bindings.get() >= 4);
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testBoundWholeSiblingsWaitOnlyWhenTheirRowReachesTheWalInput() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                createInput();
                final AtomicInteger bindings = observeBindings();
                final String key = "CASE WHEN x=2 OR x=4 OR x=7 THEN rnd_int(0,2,0) ELSE 0 END";
                final String waiting = "count(CASE WHEN x<>4 OR wait_wal_table('observed') THEN x END)"
                        + " OVER (PARTITION BY " + key + " ORDER BY ts " + WHOLE + ")";
                for (int failingRow : new int[]{3, 4, 5}) {
                    final String failing = "sum((CASE WHEN x=" + failingRow
                            + " THEN 'bad_window_value' ELSE '1' END)::STRING::DECIMAL(30,0))"
                            + " OVER (PARTITION BY CASE WHEN x=4 THEN txid_current()%3 ELSE x%3 END ORDER BY ts " + WHOLE + ")";
                    for (boolean waitFirst : new boolean[]{true, false}) {
                        final String sql = "SELECT " + (waitFirst ? waiting + "," + failing : failing + "," + waiting) + " FROM d";
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = select(sql)) {
                            for (int open = 0; open < 2; open++) {
                                makeWalPending();
                                final int[] events = {0, 0};
                                final Rnd random = new Rnd(513, 983);
                                final long before = TxIDCurrentFunctionFactory.getTxID();
                                sqlExecutionContext.setRandom(random);
                                try {
                                    final RuntimeException error = Assert.assertThrows(RuntimeException.class, () -> readBatch(factory, null, events));
                                    Assert.assertTrue(sql + " " + error, error.getMessage().contains("bad_window_value"));
                                    Assert.assertEquals(sql, failingRow > 4 || failingRow == 4 && waitFirst ? 1 : 0, events[0]);
                                    Assert.assertEquals(sql, 0, events[1]);
                                    final Rnd expected = new Rnd(513, 983);
                                    for (int i = 0, draws = 1 + events[0]; i < draws; i++) {
                                        expected.nextInt();
                                        expected.nextPositiveInt();
                                    }
                                    Assert.assertEquals(sql, failingRow >= 4 ? 1 : 0, TxIDCurrentFunctionFactory.getTxID() - before);
                                    Assert.assertEquals(sql, expected.nextLong(), random.nextLong());
                                } finally {
                                    drainWalQueue();
                                }
                            }
                        }
                    }
                }
                Assert.assertTrue(bindings.get() >= 12);
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testWholeLastStoresItsFirstFalliblePartitionInBackwardOrder() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                WindowWholeRandomPartitionTest.createInput(13);
                final String draw = "rnd_int(0,2,0)";
                final String key = "CASE WHEN @row=12 THEN ((@row)::STRING::DECIMAL(30,0))::INT ELSE " + draw + " END";
                final Rnd end = WindowWholeRandomPartitionTest.storeKeys("picked", key.replace("@row", "(14-x)"), null);
                execute("CREATE TABLE backwards AS (SELECT 14-x x,(14-x)::TIMESTAMP ts,"
                        + "CASE WHEN (14-x)%4<>0 THEN 14-x END v,k FROM picked ORDER BY ts) TIMESTAMP(ts)");
                for (String nulls : new String[]{"", " IGNORE NULLS"}) {
                    final String expected = referenceRows("SELECT x,last_value(v::DECIMAL(30,0))" + nulls
                            + " OVER (PARTITION BY k ORDER BY ts " + WHOLE + ") z FROM backwards");
                    final String sql = "SELECT x,last_value(v::STRING::DECIMAL(30,0))" + nulls + " OVER (PARTITION BY "
                            + key.replace("@row", "x") + " ORDER BY ts " + WHOLE + ") z FROM d";
                    final AtomicInteger bindings = observeBindings();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int open = 0; open < 2; open++) {
                            final Rnd random = new Rnd(513, 983);
                            sqlExecutionContext.setRandom(random);
                            final StringSink actual = new StringSink();
                            if (open == 0) {
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                                }
                            } else {
                                final int[] events = {0, 0};
                                readBatch(factory, actual, events);
                                Assert.assertEquals(sql, 13, events[1]);
                            }
                            Assert.assertEquals(sql, expected, actual.toString());
                            Assert.assertEquals(sql, end.getSeed0(), random.getSeed0());
                            Assert.assertEquals(sql, end.getSeed1(), random.getSeed1());
                        }
                    }
                    Assert.assertEquals(sql, 0, bindings.get());
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
                engine.getBatchTestHooks().setCompileObserver(null);
            }
        });
    }

    @Test
    public void testWholeLastOrdersFallibleKeysAgainstBackwardOperandsAndWaits() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                execute("CREATE TABLE d AS (SELECT x,x::TIMESTAMP ts,CASE WHEN x>0 THEN 'last_key_error' ELSE '0' END part,"
                        + "CASE WHEN x>0 THEN 'last_value_error' ELSE '0' END amount FROM long_sequence(13)) TIMESTAMP(ts)");
                execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String draw = "rnd_int(0,2,0)";
                for (String nulls : new String[]{"", " IGNORE NULLS"}) {
                    for (int keyRow : new int[]{12, 13}) {
                        final String key = "CASE WHEN " + draw + ">=0 THEN ((CASE WHEN x=" + keyRow
                                + " THEN part ELSE x::STRING END)::STRING::DECIMAL(30,0))::LONG ELSE -x END";
                        for (int bad : new int[]{12, 13}) {
                            final int first = Math.max(keyRow, bad);
                            final boolean keyWins = keyRow >= bad;
                            final Rnd prefix = new Rnd(513, 983);
                            referenceRows("SELECT " + draw + " FROM d LIMIT " + (14 - first), prefix);
                            for (int wait : new int[]{12, 13}) {
                                final String value = "CASE WHEN x<>" + wait + " OR wait_wal_table('observed') THEN (CASE WHEN x=" + bad
                                        + " THEN amount ELSE '1' END)::STRING::DECIMAL(30,0) END";
                                final String sql = "SELECT last_value(" + value + ")" + nulls + " OVER (PARTITION BY " + key + " ORDER BY ts " + WHOLE + ") FROM d";
                                final AtomicInteger bindings = observeBindings();
                                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                                try (RecordCursorFactory factory = select(sql)) {
                                    for (int open = 0; open < 2; open++) {
                                        final Rnd random = new Rnd(513, 983);
                                        sqlExecutionContext.setRandom(random);
                                        makeWalPending();
                                        final int[] events = {0, 0};
                                        try {
                                            final ImplicitCastException error = Assert.assertThrows(ImplicitCastException.class, () -> readBatch(factory, null, events));
                                            TestUtils.assertContains(error.getFlyweightMessage(), keyWins ? "last_key_error" : "last_value_error");
                                            Assert.assertEquals(sql, wait > first || wait == first && !keyWins ? 1 : 0, events[0]);
                                            Assert.assertEquals(sql, 0, events[1]);
                                            Assert.assertEquals(sql, prefix.getSeed0(), random.getSeed0());
                                            Assert.assertEquals(sql, prefix.getSeed1(), random.getSeed1());
                                        } finally {
                                            drainWalQueue();
                                        }
                                    }
                                }
                                Assert.assertEquals(sql, 0, bindings.get());
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
                engine.getBatchTestHooks().setCompileObserver(null);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testWholeCovarianceKeepsItsRandomFirstValueWhenTheSecondWaits() throws Exception {
        assertWholeCovarianceAtSecondWalRead(false, false);
    }

    @Test
    public void testWholeCovarianceKeepsDrawsWithinItsWaitingConvertedValue() throws Exception {
        assertWholeCovarianceAtSecondWalRead(true, false);
    }

    @Test
    public void testGroupedWholePairsKeepBothOperandsEnteredBeforeAWalWait() throws Exception {
        assertWholeCovarianceAtSecondWalRead(true, true);
    }

    private void assertWholeCovarianceAtSecondWalRead(boolean drawBeforeWait, boolean withSibling) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                execute("CREATE TABLE d AS (SELECT x,x::TIMESTAMP ts FROM long_sequence(13)) TIMESTAMP(ts)");
                execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE TABLE samples(x LONG,ts TIMESTAMP,y DOUBLE,v DOUBLE,k INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                final String firstDraw = "rnd_int(1,17,0)";
                final String secondDraw = "rnd_int(1,23,0)";
                final String key = "rnd_int(0,2,0)";
                final Rnd model = new Rnd(513, 983);
                long pending0 = 0;
                long pending1 = 0;
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                try (RecordCursorFactory input = select("SELECT x," + firstDraw + "," + secondDraw + "," + key + " FROM d");
                     TableWriter writer = getWriter("samples")) {
                    sqlExecutionContext.setRandom(model);
                    try (RecordCursor cursor = input.getCursor(sqlExecutionContext)) {
                        final Record raw = cursor.getRecord();
                        while (cursor.hasNext()) {
                            final long x = raw.getLong(0);
                            final TableWriter.Row sample = writer.newRow(x);
                            sample.putLong(0, x);
                            sample.putDouble(2, raw.getInt(1));
                            final long before0 = model.getSeed0();
                            final long before1 = model.getSeed1();
                            sample.putDouble(3, raw.getInt(2));
                            if (x == 4) {
                                pending0 = drawBeforeWait ? model.getSeed0() : before0;
                                pending1 = drawBeforeWait ? model.getSeed1() : before1;
                            }
                            sample.putInt(4, raw.getInt(3));
                            sample.append();
                        }
                    }
                    writer.commit();
                }
                final String gate = "x<>4 OR wait_wal_table('observed')";
                final String second = drawBeforeWait ? secondDraw + " + CASE WHEN " + gate + " THEN 0 ELSE 1 END"
                        : "CASE WHEN " + gate + " THEN " + secondDraw + " END";
                final String args = firstDraw + "::DOUBLE,(" + second + ")::DOUBLE";
                final String sibling = withSibling ? ",count(x) OVER (PARTITION BY x%3 ORDER BY ts " + WHOLE + ") n" : "";
                for (String name : new String[]{"corr", "covar_pop", "covar_samp"}) {
                    final String expected = referenceRows("SELECT x," + name + "(y,v) OVER (PARTITION BY k ORDER BY ts " + WHOLE + ") z" + sibling + " FROM samples");
                    final String sql = "SELECT x," + name + "(" + args + ") OVER (PARTITION BY " + key + " ORDER BY ts " + WHOLE + ") z" + sibling + " FROM d";
                    final AtomicInteger bindings = observeBindings();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int open = 0; open < 3; open++) {
                            if (open < 2) {
                                makeWalPending();
                            }
                            final Rnd actual = new Rnd(513, 983);
                            sqlExecutionContext.setRandom(actual);
                            if (open == 0) {
                                try {
                                    cancelWhilePending(factory);
                                    Assert.assertEquals(sql, pending0, actual.getSeed0());
                                    Assert.assertEquals(sql, pending1, actual.getSeed1());
                                } finally {
                                    drainWalQueue();
                                }
                            } else {
                                final StringSink rows = new StringSink();
                                if (open == 1) {
                                    final int[] seen = {0, 0};
                                    readBatch(factory, rows, seen);
                                    Assert.assertEquals(sql, 1, seen[0]);
                                    Assert.assertEquals(sql, 13, seen[1]);
                                } else {
                                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                        CursorPrinter.println(cursor, factory.getMetadata(), rows, true, false);
                                    }
                                }
                                Assert.assertEquals(sql, expected, rows.toString());
                                Assert.assertEquals(sql, model.getSeed0(), actual.getSeed0());
                                Assert.assertEquals(sql, model.getSeed1(), actual.getSeed1());
                            }
                        }
                    }
                    Assert.assertEquals(sql, 0, bindings.get());
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
                engine.getBatchTestHooks().setCompileObserver(null);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testOnlyFiniteRawDoublePairsObserveTheirGroupBeforeTheWait() throws Exception {
        assertPhysicalDoubleMemberships(false);
    }

    @Test
    public void testGroupedWholeDoublePairsUseTheirContributingRowsBeforeTheResultPass() throws Exception {
        assertPhysicalDoubleMemberships(true);
    }

    private void assertPhysicalDoubleMemberships(boolean withSiblings) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            final double[] primary = {Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, Double.longBitsToDouble(0x7ff8000000000042L),
                    -0.0, 0.0, 6, 7, 8, Double.NaN, 10, 11, Double.NEGATIVE_INFINITY, 13};
            final double[] second = {1, 2, 3, Double.POSITIVE_INFINITY, -0.0, 0.0, Double.NaN, 8, 9, 10, 11, 12, 13};
            try {
                execute("CREATE TABLE d(x LONG,ts TIMESTAMP,v DOUBLE,p DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                try (TableWriter writer = getWriter("d")) {
                    for (int i = 0; i < primary.length; i++) {
                        final TableWriter.Row row = writer.newRow(i + 1);
                        row.putLong(0, i + 1);
                        row.putDouble(2, primary[i]);
                        row.putDouble(3, second[i]);
                        row.append();
                    }
                    writer.commit();
                }
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                try (RecordCursorFactory factory = select("SELECT x,v,p FROM d");
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final Record row = cursor.getRecord();
                    while (cursor.hasNext()) {
                        final int i = (int) row.getLong(0) - 1;
                        Assert.assertEquals(Double.doubleToRawLongBits(primary[i]), Double.doubleToRawLongBits(row.getDouble(1)));
                        Assert.assertEquals(Double.doubleToRawLongBits(second[i]), Double.doubleToRawLongBits(row.getDouble(2)));
                    }
                }
                final String draw = "rnd_int(0,2,0)";
                for (boolean pair : withSiblings ? new boolean[]{true} : new boolean[]{false, true}) {
                    final String table = pair ? "pairs" : "univariate";
                    execute("CREATE TABLE " + table + "(x LONG,ts TIMESTAMP,v DOUBLE,p DOUBLE,k INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                    final int[] keys = new int[primary.length];
                    final Rnd end = new Rnd(513, 983);
                    long pending0 = 0;
                    long pending1 = 0;
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    try (RecordCursorFactory factory = select("SELECT x," + draw + " FROM d"); TableWriter writer = getWriter(table)) {
                        sqlExecutionContext.setRandom(end);
                        for (int pass = 0; pass < 2; pass++) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                final Record row = cursor.getRecord();
                                while (cursor.hasNext()) {
                                    final int i = (int) row.getLong(0) - 1;
                                    if (i == 4 && pass == 0) {
                                        pending0 = end.getSeed0();
                                        pending1 = end.getSeed1();
                                    }
                                    final boolean contributes = Double.isFinite(primary[i]) && (!pair || Double.isFinite(second[i]));
                                    if (contributes == (pass == 0)) {
                                        keys[i] = row.getInt(1);
                                    }
                                }
                            }
                        }
                        for (int i = 0; i < primary.length; i++) {
                            final TableWriter.Row row = writer.newRow(i + 1);
                            row.putLong(0, i + 1);
                            row.putDouble(2, primary[i]);
                            row.putDouble(3, second[i]);
                            row.putInt(4, keys[i]);
                            row.append();
                        }
                        writer.commit();
                    }
                    final String[] calls = pair ? new String[]{"corr(%s,p)", "covar_pop(p,%s)", "covar_samp(%s,p)"}
                            : new String[]{"sum(%s)", "avg(%s)", "min(%s)", "max(%s)", "ksum(%s)", "var_pop(%s)", "stddev_samp(%s)"};
                    for (String call : calls) {
                        final String key = withSiblings ? "CASE WHEN txid_current()>0 THEN " + draw + " ELSE -1 END" : draw;
                        final String input = "CASE WHEN x<>5 OR wait_wal_table('observed') THEN v END";
                        final String referenceCall = call.formatted("v") + " OVER (PARTITION BY k ORDER BY ts " + WHOLE + ") z";
                        final String actualCall = call.formatted(input) + " OVER (PARTITION BY " + key + " ORDER BY ts " + WHOLE + ") z";
                        String prefix = "";
                        String suffix = "";
                        if (withSiblings) {
                            final String stable = " OVER (PARTITION BY x%3 ORDER BY ts " + WHOLE + ")";
                            if (call.startsWith("corr")) {
                                suffix = ",count(v)" + stable + " n";
                            } else if (call.startsWith("covar_pop")) {
                                prefix = "count(v)" + stable + " n,";
                            } else {
                                prefix = "avg(x::DECIMAL(18,0),2)" + stable + " a,";
                                suffix = ",last_value(v) IGNORE NULLS" + stable + " l";
                            }
                        }
                        final String expected = referenceRows("SELECT x," + prefix + referenceCall + suffix + " FROM " + table);
                        final String sql = "SELECT x," + prefix + actualCall + suffix + " FROM d";
                        final AtomicInteger bindings = observeBindings();
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = select(sql)) {
                            for (int open = 0; open < (withSiblings ? 3 : 2); open++) {
                                if (open < 2) {
                                    makeWalPending();
                                }
                                final long before = TxIDCurrentFunctionFactory.getTxID();
                                final Rnd actual = new Rnd(513, 983);
                                sqlExecutionContext.setRandom(actual);
                                try {
                                    if (open == 0) {
                                        cancelWhilePending(factory);
                                        if (withSiblings) {
                                            Assert.assertEquals(sql, 0, TxIDCurrentFunctionFactory.getTxID() - before);
                                        }
                                        Assert.assertEquals(sql, pending0, actual.getSeed0());
                                        Assert.assertEquals(sql, pending1, actual.getSeed1());
                                    } else {
                                        final StringSink rows = new StringSink();
                                        final int[] events = {0, 0};
                                        readBatch(factory, rows, events);
                                        Assert.assertEquals(sql, open == 1 ? 1 : 0, events[0]);
                                        if (withSiblings) {
                                            Assert.assertEquals(sql, primary.length, TxIDCurrentFunctionFactory.getTxID() - before);
                                        }
                                        Assert.assertEquals(sql, primary.length, events[1]);
                                        Assert.assertEquals(sql, expected, rows.toString());
                                        Assert.assertEquals(sql, end.getSeed0(), actual.getSeed0());
                                        Assert.assertEquals(sql, end.getSeed1(), actual.getSeed1());
                                    }
                                } finally {
                                    drainWalQueue();
                                }
                            }
                        }
                        Assert.assertEquals(sql, 0, bindings.get());
                    }
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
                engine.getBatchTestHooks().setCompileObserver(null);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testWholeDoubleWindowsKeepTheFirstPartitionObservedForEachRow() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                execute("CREATE TABLE d AS (SELECT x,x::TIMESTAMP ts FROM long_sequence(13)) TIMESTAMP(ts)");
                execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE TABLE materialized(x LONG,ts TIMESTAMP,v DOUBLE,k INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                final int[] keys = new int[14];
                final double[] values = new double[14];
                final Rnd model = new Rnd(513, 983);
                long pending0 = 0;
                long pending1 = 0;
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                try (RecordCursorFactory factory = select("SELECT x,rnd_int(1,23,0),rnd_int(0,2,0) FROM d")) {
                    sqlExecutionContext.setRandom(model);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final Record row = cursor.getRecord();
                        while (cursor.hasNext()) {
                            final int x = (int) row.getLong(0);
                            if (x == 4) {
                                pending0 = model.getSeed0();
                                pending1 = model.getSeed1();
                            }
                            if (x > 2) {
                                values[x] = row.getInt(1);
                                keys[x] = row.getInt(2);
                            }
                        }
                    }
                }
                // These two rows first need their group when the completed results are read.
                try (RecordCursorFactory factory = select("SELECT rnd_int(0,2,0) FROM d LIMIT 2")) {
                    sqlExecutionContext.setRandom(model);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        for (int x = 1; x <= 2; x++) {
                            Assert.assertTrue(cursor.hasNext());
                            keys[x] = cursor.getRecord().getInt(0);
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
                try (TableWriter writer = getWriter("materialized")) {
                    for (int x = 1; x <= 13; x++) {
                        final TableWriter.Row row = writer.newRow(x);
                        row.putLong(0, x);
                        if (x > 2) {
                            row.putDouble(2, values[x]);
                        }
                        row.putInt(3, keys[x]);
                        row.append();
                    }
                    writer.commit();
                }
                final String expression = "CASE WHEN x<>4 OR wait_wal_table('observed') THEN CASE WHEN x>2 THEN rnd_int(1,23,0)::DOUBLE END END";
                for (String call : new String[]{"sum(%s)", "avg(%s)", "min(%s)", "max(%s)", "ksum(%s)", "var_pop(%s)", "var_samp(%s)",
                        "stddev_pop(%s)", "stddev_samp(%s)", "corr(%s,x::DOUBLE)", "covar_samp(x::DOUBLE,%s)", "covar_pop(%s,x::DOUBLE)"}) {
                    final String expected = referenceRows("SELECT x," + call.formatted("v") + " OVER (PARTITION BY k ORDER BY ts " + WHOLE + ") z FROM materialized");
                    final String sql = "SELECT x," + call.formatted(expression) + " OVER (PARTITION BY rnd_int(0,2,0) ORDER BY ts " + WHOLE + ") z FROM d";
                    final AtomicInteger bindings = observeBindings();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int open = 0; open < 3; open++) {
                            if (open < 2) {
                                makeWalPending();
                            }
                            final Rnd random = new Rnd(513, 983);
                            sqlExecutionContext.setRandom(random);
                            if (open == 0) {
                                try {
                                    cancelWhilePending(factory);
                                    Assert.assertEquals(sql, pending0, random.getSeed0());
                                    Assert.assertEquals(sql, pending1, random.getSeed1());
                                } finally {
                                    drainWalQueue();
                                }
                            } else {
                                final StringSink actual = new StringSink();
                                if (open == 1) {
                                    final int[] events = {0, 0};
                                    readBatch(factory, actual, events);
                                    Assert.assertEquals(sql, 1, events[0]);
                                    Assert.assertEquals(sql, 13, events[1]);
                                } else {
                                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                        CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                                    }
                                }
                                Assert.assertEquals(sql, expected, actual.toString());
                                Assert.assertEquals(sql, model.getSeed0(), random.getSeed0());
                                Assert.assertEquals(sql, model.getSeed1(), random.getSeed1());
                            }
                        }
                    }
                    Assert.assertEquals(sql, 0, bindings.get());
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setQueryEngine(saved);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testNullRowsFirstNeedTheirObservablePartitionInTheResultPass() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                execute("CREATE TABLE d AS (SELECT x,x::TIMESTAMP ts,CASE WHEN x=1 THEN 'bad_partition_key' ELSE '1' END part,"
                        + "CASE WHEN x=3 THEN 'bad_window_value' ELSE '1' END amount FROM long_sequence(13)) TIMESTAMP(ts)");
                execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String key = "CASE WHEN x=1 THEN (part::STRING::DECIMAL(30,0))::LONG ELSE rnd_int(0,2,0) END";
                for (boolean failsValue : new boolean[]{false, true}) {
                    final Rnd tail = new Rnd(513, 983);
                    if (!failsValue) {
                        referenceRows("SELECT rnd_int(0,2,0) FROM d LIMIT 11", tail);
                    }
                    final String value = "CASE WHEN x<>4 OR wait_wal_table('observed') THEN CASE WHEN x>2 THEN "
                            + (failsValue ? "(amount::STRING::DECIMAL(30,0))::DOUBLE" : "x::DOUBLE") + " END END";
                    for (String call : new String[]{"sum(%s)", "var_pop(%s)", "corr(%s,x::DOUBLE)", "covar_pop(x::DOUBLE,%s)"}) {
                        final String sql = "SELECT " + call.formatted(value) + " OVER (PARTITION BY " + key + " ORDER BY ts " + WHOLE + ") z FROM d";
                        final AtomicInteger bindings = observeBindings();
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = select(sql)) {
                            for (int open = 0; open < 2; open++) {
                                makeWalPending();
                                final Rnd random = new Rnd(513, 983);
                                sqlExecutionContext.setRandom(random);
                                final int[] events = {0, 0};
                                try {
                                    final ImplicitCastException error = Assert.assertThrows(ImplicitCastException.class, () -> readBatch(factory, null, events));
                                    TestUtils.assertContains(error.getFlyweightMessage(), failsValue ? "bad_window_value" : "bad_partition_key");
                                    Assert.assertEquals(sql, failsValue ? 0 : 1, events[0]);
                                    Assert.assertEquals(sql, 0, events[1]);
                                    Assert.assertEquals(sql, tail.getSeed0(), random.getSeed0());
                                    Assert.assertEquals(sql, tail.getSeed1(), random.getSeed1());
                                } finally {
                                    drainWalQueue();
                                }
                            }
                        }
                        Assert.assertEquals(sql, 0, bindings.get());
                    }
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setQueryEngine(saved);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testWholeCountKeepsOnlyTheMembershipsReachedAtAWalWait() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                WindowWholeRandomPartitionTest.createInput(13);
                execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String draw = "rnd_int(0,2,0)";
                final Rnd keyTail = WindowWholeRandomPartitionTest.storeKeys("picked", draw, null);
                for (boolean usesRandom : new boolean[]{true, false}) {
                    final String partition = usesRandom ? draw : "txid_current()%3";
                    final String expected = referenceRows("SELECT x,count(v) OVER (PARTITION BY "
                            + (usesRandom ? "k" : "x%3") + " ORDER BY ts " + WHOLE + ") n FROM " + (usesRandom ? "picked" : "d"));
                    for (int waitRow : new int[]{4, 13}) {
                        final Rnd prefix = new Rnd(513, 983);
                        if (usesRandom) {
                            referenceRows("SELECT " + draw + " FROM d LIMIT " + waitRow, prefix);
                        }
                        final String sql = "SELECT x,count(CASE WHEN x<>" + waitRow + " OR wait_wal_table('observed')"
                                + " THEN v END) OVER (PARTITION BY " + partition + " ORDER BY ts " + WHOLE + ") n FROM d";
                        final AtomicInteger bindings = observeBindings();
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = select(sql)) {
                            for (int open = 0; open < 3; open++) {
                                if (open < 2) {
                                    makeWalPending();
                                }
                                final Rnd random = new Rnd(513, 983);
                                sqlExecutionContext.setRandom(random);
                                final long transactions = TxIDCurrentFunctionFactory.getTxID();
                                if (open == 0) {
                                    try {
                                        cancelWhilePending(factory);
                                        Assert.assertEquals(sql, prefix.getSeed0(), random.getSeed0());
                                        Assert.assertEquals(sql, prefix.getSeed1(), random.getSeed1());
                                        Assert.assertEquals(sql, usesRandom ? 0 : waitRow, TxIDCurrentFunctionFactory.getTxID() - transactions);
                                    } finally {
                                        drainWalQueue();
                                    }
                                } else {
                                    final StringSink actual = new StringSink();
                                    final int[] waits = {0, 0};
                                    readBatch(factory, actual, waits);
                                    Assert.assertEquals(sql, open == 1 ? 1 : 0, waits[0]);
                                    Assert.assertEquals(sql, expected, actual.toString());
                                    final Rnd end = usesRandom ? keyTail : new Rnd(513, 983);
                                    Assert.assertEquals(sql, end.getSeed0(), random.getSeed0());
                                    Assert.assertEquals(sql, end.getSeed1(), random.getSeed1());
                                    Assert.assertEquals(sql, usesRandom ? 0 : 13, TxIDCurrentFunctionFactory.getTxID() - transactions);
                                }
                            }
                        }
                        Assert.assertEquals(sql, 0, bindings.get());
                    }
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
                engine.getBatchTestHooks().setCompileObserver(null);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testWholeFirstResumesWithThePartitionOfTheSuspendedRow() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                createInput();
                final Rnd pendingKey = new Rnd(513, 983);
                referenceRows("SELECT rnd_int(0,2,0) FROM d LIMIT 1", pendingKey);
                for (int rows : new int[]{2, 13}) {
                    final Rnd model = new Rnd(513, 983);
                    final String expected = streamedFirstReference(rows, model);
                    final AtomicInteger bindings = observeBindings();
                    final String sql = "SELECT x,first_value(CASE WHEN wait_wal_table('observed')"
                            + " THEN rnd_int(1,23,0)::DOUBLE END) OVER (PARTITION BY rnd_int(0,2,0)"
                            + " ORDER BY ts " + WHOLE + ") f FROM d LIMIT " + rows;
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int open = 0; open < 5; open++) {
                            if (open > 0 && open < 4) {
                                makeWalPending();
                            }
                            final Rnd random = new Rnd(513, 983);
                            sqlExecutionContext.setRandom(random);
                            if (open == 2) {
                                try {
                                    cancelWhilePending(factory);
                                    Assert.assertEquals(sql, pendingKey.getSeed0(), random.getSeed0());
                                    Assert.assertEquals(sql, pendingKey.getSeed1(), random.getSeed1());
                                } finally {
                                    drainWalQueue();
                                }
                                continue;
                            }
                            final StringSink actual = new StringSink();
                            if (open == 0 || open == 4) {
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                                }
                            } else {
                                final int[] events = {0, 0};
                                readBatch(factory, actual, events);
                                Assert.assertEquals(sql, 1, events[0]);
                                Assert.assertEquals(sql, rows, events[1]);
                            }
                            Assert.assertEquals(sql + " open " + open, expected, actual.toString());
                            Assert.assertEquals(sql, model.getSeed0(), random.getSeed0());
                            Assert.assertEquals(sql, model.getSeed1(), random.getSeed1());
                        }
                    }
                    Assert.assertEquals(sql, 0, bindings.get());
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testRetainedOrdinalsAcquireOnlyThePartitionsReachedAtTheirWalRead() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                createInput();
                for (boolean randomKey : new boolean[]{false, true}) {
                    for (int ordinal : new int[]{0, 1, 2}) {
                        final Rnd model = new Rnd(513, 983);
                        final long[] prefix = new long[3];
                        final String expected = retainedOrdinalReference(ordinal, randomKey, model, prefix);
                        final String value = "CASE " + (ordinal == 0 ? "WHEN x<3 THEN NULL " : "")
                                + "WHEN wait_wal_table('observed') THEN rnd_int(1,23,0)::DECIMAL(30,0) END";
                        final String call = ordinal == 0 ? "first_value(" + value + ") IGNORE NULLS"
                                : "nth_value(" + value + "," + ordinal + ")";
                        final String sql = "SELECT x," + call + " OVER (PARTITION BY "
                                + (randomKey ? "rnd_int(0,2,0)" : "txid_current()%3") + " ORDER BY ts " + WHOLE + ") v FROM d";
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        final AtomicInteger bindings = observeBindings();
                        try (RecordCursorFactory factory = select(sql)) {
                            for (int open = 0; open < 5; open++) {
                                if (open > 0 && open < 4) {
                                    makeWalPending();
                                }
                                final Rnd actualRandom = new Rnd(513, 983);
                                sqlExecutionContext.setRandom(actualRandom);
                                final long tx = TxIDCurrentFunctionFactory.getTxID();
                                if (open == 2) {
                                    try {
                                        cancelWhilePending(factory);
                                        Assert.assertEquals(sql, prefix[0], actualRandom.getSeed0());
                                        Assert.assertEquals(sql, prefix[1], actualRandom.getSeed1());
                                        Assert.assertEquals(sql, randomKey ? 0 : prefix[2], TxIDCurrentFunctionFactory.getTxID() - tx);
                                    } finally {
                                        drainWalQueue();
                                    }
                                    continue;
                                }
                                final StringSink actual = new StringSink();
                                if (open == 0 || open == 4) {
                                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                        CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                                    }
                                } else {
                                    final int[] events = {0, 0};
                                    readBatch(factory, actual, events);
                                    Assert.assertArrayEquals(sql, new int[]{1, 13}, events);
                                }
                                Assert.assertEquals(sql + " open " + open, expected, actual.toString());
                                Assert.assertEquals(sql, model.getSeed0(), actualRandom.getSeed0());
                                Assert.assertEquals(sql, model.getSeed1(), actualRandom.getSeed1());
                                Assert.assertEquals(sql, randomKey ? 0 : 13, TxIDCurrentFunctionFactory.getTxID() - tx);
                            }
                        }
                        Assert.assertEquals(sql, 0, bindings.get());
                    }
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
                drainWalQueue();
            }
        });
    }

    private static String retainedOrdinalReference(int ordinal, boolean randomKey, Rnd random, long[] prefix) throws Exception {
        final int[] ids = new int[13];
        final int[] visits = new int[3];
        final int[] values = new int[3];
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        try (RecordCursorFactory factory = select("SELECT x,rnd_int(0,2,0),rnd_int(1,23,0) FROM d")) {
            sqlExecutionContext.setRandom(random);
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                while (cursor.hasNext()) {
                    final Record row = cursor.getRecord();
                    final int x = (int) row.getLong(0);
                    final int id = randomKey ? row.getInt(1) : (x - 1) % 3;
                    ids[x - 1] = id;
                    final int visit = ++visits[id];
                    if (ordinal == 0 ? x >= 3 && values[id] == 0 : visit == ordinal) {
                        if (prefix[2] == 0) {
                            prefix[0] = random.getSeed0();
                            prefix[1] = random.getSeed1();
                            prefix[2] = x;
                        }
                        values[id] = row.getInt(2);
                    }
                }
            }
        }
        final StringBuilder query = new StringBuilder("SELECT x,(CASE x");
        for (int i = 0; i < ids.length; i++) {
            if (values[ids[i]] != 0) {
                query.append(" WHEN ").append(i + 1).append(" THEN ").append(values[ids[i]]);
            }
        }
        return referenceRows(query.append(" END)::DECIMAL(30,0) v FROM d").toString());
    }

    @Test
    public void testWholeOrdinalsReadRandomOrFallibleValuesInTheirSourceRows() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                createInput();
                for (int ordinal : new int[]{-1, 0, 1, 2}) {
                    for (boolean randomKey : new boolean[]{true, false}) {
                        final Rnd model = new Rnd(513, 983);
                        final String expected = retainedOrdinalReference(ordinal < 0 ? 1 : ordinal, randomKey, model, new long[3]);
                        final String value = ordinal == 0 ? "CASE WHEN x>=3 THEN rnd_int(1,23,0)::DECIMAL(30,0) END"
                                : "rnd_int(1,23,0)::DECIMAL(30,0)";
                        final String sql = "SELECT x," + ordinalCall(ordinal, value) + " OVER (PARTITION BY "
                                + (randomKey ? "rnd_int(0,2,0)" : "txid_current()%3") + " ORDER BY ts " + WHOLE + ") v FROM d";
                        final AtomicInteger bindings = observeBindings();
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = select(sql)) {
                            for (int open = 0; open < 2; open++) {
                                final Rnd gained = new Rnd(513, 983);
                                sqlExecutionContext.setRandom(gained);
                                final long tx = TxIDCurrentFunctionFactory.getTxID();
                                final StringSink actual = new StringSink();
                                if (open == 0) {
                                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                        CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                                    }
                                } else {
                                    final int[] events = {0, 0};
                                    readBatch(factory, actual, events);
                                    Assert.assertArrayEquals(sql, new int[]{0, 13}, events);
                                }
                                Assert.assertEquals(sql, expected, actual.toString());
                                Assert.assertEquals(sql, model.getSeed0(), gained.getSeed0());
                                Assert.assertEquals(sql, model.getSeed1(), gained.getSeed1());
                                Assert.assertEquals(sql, randomKey ? 0 : 13, TxIDCurrentFunctionFactory.getTxID() - tx);
                            }
                        }
                        Assert.assertEquals(sql, 0, bindings.get());
                    }
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
            }
        });
    }

    @Test
    public void testWholeOrdinalsKeepTheFirstReachedKeyOrValueError() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                createInput();
                execute("CREATE TABLE ord_text AS (SELECT x,ts,CASE WHEN x=1 THEN 'bad_ordinal_value' ELSE '9' END first_text,"
                        + " CASE WHEN x=3 THEN 'bad_ordinal_value' WHEN x>2 THEN '9' END third_text,"
                        + " CASE WHEN x=1 THEN 'bad_ordinal_key' ELSE '1' END k1,"
                        + " CASE WHEN x=2 THEN 'bad_ordinal_key' ELSE '1' END k2,"
                        + " CASE WHEN x=3 THEN 'bad_ordinal_key' ELSE '1' END k3,"
                        + " CASE WHEN x=4 THEN 'bad_ordinal_key' ELSE '1' END k4 FROM d) TIMESTAMP(ts)");
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                for (int ordinal : new int[]{-1, 0, 1, 2}) {
                    final int firstValue = ordinal == 0 || ordinal == 2 ? 3 : 1;
                    final String value = (firstValue == 3 ? "third_text" : "first_text") + "::STRING::DECIMAL(30,0)";
                    for (int firstKey : new int[]{1, 2, 3, 4}) {
                        final String key = "k" + firstKey + "::STRING::DECIMAL(30,0)";
                        for (boolean txFirst : new boolean[]{true, false}) {
                            final String partition = txFirst ? "txid_current()%2," + key : key + ",txid_current()%2";
                            final String sql = "SELECT x," + ordinalCall(ordinal, value) + " OVER (PARTITION BY "
                                    + partition + " ORDER BY ts " + WHOLE + ") v FROM ord_text";
                            final AtomicInteger bindings = observeBindings();
                            try (RecordCursorFactory factory = select(sql)) {
                                for (int open = 0; open < 2; open++) {
                                    final long tx = TxIDCurrentFunctionFactory.getTxID();
                                    final RuntimeException error = Assert.assertThrows(RuntimeException.class, () -> {
                                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                            CursorPrinter.println(cursor, factory.getMetadata(), new StringSink(), true, false);
                                        }
                                    });
                                    final boolean keyWins = firstKey <= firstValue;
                                    Assert.assertTrue(sql + " produced " + error, error.toString().contains(keyWins ? "bad_ordinal_key" : "bad_ordinal_value"));
                                    Assert.assertEquals(sql, Math.min(firstKey, firstValue) - (keyWins && !txFirst ? 1 : 0),
                                            TxIDCurrentFunctionFactory.getTxID() - tx);
                                }
                            }
                            Assert.assertEquals(sql, 0, bindings.get());
                        }
                    }
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setQueryEngine(saved);
            }
        });
    }

    private static String ordinalCall(int ordinal, String value) {
        return ordinal <= 0 ? "first_value(" + value + ")" + (ordinal == 0 ? " IGNORE NULLS" : "")
                : "nth_value(" + value + "," + ordinal + ")";
    }

    @Test
    public void testWholeOrdinalsResumeAtTheirChosenRows() throws Exception {
        assertSelectedOrdinalReopens(WHOLE, "first_value($)", "first_value($) IGNORE NULLS", "nth_value($,2)");
    }

    @Test
    public void testClosingAtSecondFollowingWaitReusesTheCompiledExecution() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            createInput();
            assertClosesAtSecondWait("SELECT x,first_value(CASE WHEN x<>2 OR (rnd_long(1,100,0)>0 AND $left) THEN "
                    + "rnd_long(1,997,0) END) OVER w a, nth_value(CASE WHEN x<>4 OR (rnd_long(1,100,0)>0 AND "
                    + "$right) THEN rnd_long(1,997,0) END,2) OVER w b FROM d WINDOW w AS (PARTITION BY (x-1)%2 "
                    + "ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND 2 FOLLOWING)", 0);
        });
    }

    @Test
    public void testWideRunningFirstReadsItsSourceRowOnEachCursorAdvance() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                createInput();
                execute("INSERT INTO observed VALUES (1)");
                drainWalQueue();
                final String expected = referenceRows("SELECT x,(CASE WHEN x>=7 THEN 7 END)::DECIMAL(30,0) a FROM d");
                final AtomicInteger bindings = observeBindings();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                final String sql = "SELECT x,first_value(CASE WHEN x>=7 AND wait_wal_table('observed')"
                        + " THEN x::DECIMAL(30,0) END) IGNORE NULLS OVER (ORDER BY ts ROWS UNBOUNDED PRECEDING) a FROM d";
                try (RecordCursorFactory factory = select(sql)) {
                    for (int open = 0; open < 2; open++) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final StringSink rows = new StringSink();
                            CursorPrinter.println(cursor, factory.getMetadata(), rows);
                            TestUtils.assertEquals(sql, expected, rows);
                        }
                    }
                }
                Assert.assertEquals(0, bindings.get());
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setQueryEngine(saved);
            }
        });
    }

    @Test
    public void testWideRunningFirstKeepsItsWokenRowAndItsFilteredInputPosition() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            createInput();
            execute("CREATE TABLE many AS (SELECT x,x::TIMESTAMP ts FROM long_sequence(4108))"
                    + " TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            assertClosesAtSecondWait("SELECT x,first_value(CASE WHEN (x<>2047 OR (rnd_long(1,100,0)>0 AND $left)) AND (x<>4099"
                    + " OR (rnd_long(1,100,0)>0 AND $right)) AND x>2 THEN rnd_long(1,997,0)::DECIMAL(30,0) END)"
                    + " IGNORE NULLS OVER (ORDER BY ts ROWS UNBOUNDED PRECEDING) a FROM many WHERE x%3<>0", 1000);
        });
    }

    @Test
    public void testFollowingOrdinalsResumeAtTheirChosenRows() throws Exception {
        assertSelectedOrdinalReopens("ROWS BETWEEN UNBOUNDED PRECEDING AND 2 FOLLOWING", "first_value($)", "nth_value($,2)");
    }

    @Test
    public void testBoundedFollowingFirstIgnoreResumesItsInputSearch() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            createInput();
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            final AtomicInteger bindings = observeBindings();
            try {
                for (String key : new String[]{"", "PARTITION BY (x-1)%2 "}) {
                    for (String type : new String[]{"LONG", "DECIMAL(18,0)", "DECIMAL(30,0)", "DECIMAL(76,0)"}) {
                        for (int trigger : new int[]{2, 3, 5, 13}) {
                            final String empty = trigger == 13 ? "x>100" : "x>2";
                            final String wait = "wait_wal_table('observed')";
                            final String input = "CASE WHEN rnd_long(1,97,0)>0 AND (x<>" + trigger + " OR (rnd_long(1,97,0)>0 AND "
                                    + wait + ")) AND " + empty + " THEN rnd_long(1,97,0)::" + type + " END";
                            final String sql = "SELECT x,first_value(" + input + ") IGNORE NULLS OVER (" + key
                                    + "ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND 2 FOLLOWING) v FROM d LIMIT 6";
                            final Rnd reference = new Rnd(421, 17);
                            TestLatchedCounterFunctionFactory.reset(null);
                            final String expected = referenceRows(sql.replace(wait, "test_latched_counter()"), reference);
                            final int reads = TestLatchedCounterFunctionFactory.getCount();
                            Assert.assertTrue(sql, reads == 0 || reads == 1);
                            final long after = reference.nextLong();
                            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                            try (RecordCursorFactory factory = select(sql)) {
                                for (int open = 0; open < 3; open++) {
                                    if (open == 1 && reads == 0) {
                                        continue;
                                    }
                                    makeWalPending();
                                    final Rnd random = new Rnd(421, 17);
                                    sqlExecutionContext.setRandom(random);
                                    try {
                                        if (open == 1) {
                                            cancelAfterMatchingPrefix(sql, factory, expected);
                                        } else {
                                            final int[] events = {0, 0};
                                            final StringSink actual = new StringSink();
                                            readBatch(factory, actual, events);
                                            Assert.assertEquals(sql, reads, events[0]);
                                            Assert.assertEquals(sql, expected, actual.toString());
                                            Assert.assertEquals(sql, after, random.nextLong());
                                        }
                                    } finally {
                                        drainWalQueue();
                                    }
                                }
                            }
                        }
                    }
                }
                Assert.assertEquals(0, bindings.get());
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                TestLatchedCounterFunctionFactory.reset(null);
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
            }
        });
    }

    @Test
    public void testWholeLastStoresTheBackwardPartitionAcrossAWalWait() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                WindowWholeRandomPartitionTest.createInput(13);
                execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String draw = "rnd_int(0,2,0)";
                final Rnd end = WindowWholeRandomPartitionTest.storeKeys("picked", draw, null);
                execute("CREATE TABLE backwards AS (SELECT 14-x x,(14-x)::TIMESTAMP ts,"
                        + "CASE WHEN (14-x)%4<>0 THEN 14-x END v,k FROM picked ORDER BY ts) TIMESTAMP(ts)");
                final Rnd prefix = new Rnd(513, 983);
                referenceRows("SELECT " + draw + " FROM d LIMIT 1", prefix);
                for (String nulls : new String[]{"", " IGNORE NULLS"}) {
                    final String expected = referenceRows("SELECT x,last_value(v)" + nulls
                            + " OVER (PARTITION BY k ORDER BY ts " + WHOLE + ") z FROM backwards");
                    final String forward = referenceRows("SELECT x,last_value(v)" + nulls
                            + " OVER (PARTITION BY k ORDER BY ts " + WHOLE + ") z FROM picked");
                    Assert.assertNotEquals(forward, expected);
                    final AtomicInteger bindings = observeBindings();
                    final String sql = "SELECT x,last_value(CASE WHEN x<>13 OR wait_wal_table('observed') THEN v END)"
                            + nulls + " OVER (PARTITION BY " + draw + " ORDER BY ts " + WHOLE + ") z FROM d";
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int open = 0; open < 3; open++) {
                            if (open < 2) {
                                makeWalPending();
                            }
                            final Rnd random = new Rnd(513, 983);
                            sqlExecutionContext.setRandom(random);
                            if (open == 0) {
                                try {
                                    cancelWhilePending(factory);
                                    Assert.assertEquals(sql, prefix.getSeed0(), random.getSeed0());
                                    Assert.assertEquals(sql, prefix.getSeed1(), random.getSeed1());
                                } finally {
                                    drainWalQueue();
                                }
                            } else {
                                final StringSink rows = new StringSink();
                                if (open == 1) {
                                    final int[] events = {0, 0};
                                    readBatch(factory, rows, events);
                                    Assert.assertEquals(sql, 1, events[0]);
                                    Assert.assertEquals(sql, 13, events[1]);
                                } else {
                                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                        CursorPrinter.println(cursor, factory.getMetadata(), rows, true, false);
                                    }
                                }
                                Assert.assertEquals(sql, expected, rows.toString());
                                Assert.assertEquals(sql, end.getSeed0(), random.getSeed0());
                                Assert.assertEquals(sql, end.getSeed1(), random.getSeed1());
                            }
                        }
                    }
                    Assert.assertEquals(sql, 0, bindings.get());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(saved);
                sqlExecutionContext.setRandom(null);
                engine.getBatchTestHooks().setCompileObserver(null);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testWholeLastGrowsOnlyThePartitionsReachedBeforeSuspension() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                WindowWholeRandomPartitionTest.createInput(8205);
                execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String over = " OVER (PARTITION BY %s ORDER BY ts " + WHOLE + ") z FROM d";
                for (String nulls : new String[]{"", " IGNORE NULLS"}) {
                    final String expected = referenceRows("SELECT x,last_value(v::DECIMAL(76,0))" + nulls + over.formatted("x%4103"));
                    final AtomicInteger bindings = observeBindings();
                    final String sql = "SELECT x,last_value(CASE WHEN x<>4104 OR wait_wal_table('observed') THEN v::DECIMAL(76,0) END)"
                            + nulls + over.formatted("CASE WHEN txid_current()>0 THEN x%4103 ELSE -x END");
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int open = 0; open < 2; open++) {
                            makeWalPending();
                            final long transactions = TxIDCurrentFunctionFactory.getTxID();
                            if (open == 0) {
                                try {
                                    cancelWhilePending(factory);
                                    Assert.assertEquals(sql, 8205 - 4104 + 1, TxIDCurrentFunctionFactory.getTxID() - transactions);
                                } finally {
                                    drainWalQueue();
                                }
                            } else {
                                final StringSink rows = new StringSink();
                                final int[] events = {0, 0};
                                readBatch(factory, rows, events);
                                Assert.assertEquals(sql, 1, events[0]);
                                Assert.assertEquals(sql, 8205, events[1]);
                                Assert.assertEquals(sql, expected, rows.toString());
                                Assert.assertEquals(sql, 8205, TxIDCurrentFunctionFactory.getTxID() - transactions);
                            }
                        }
                    }
                    Assert.assertEquals(sql, 0, bindings.get());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(saved);
                engine.getBatchTestHooks().setCompileObserver(null);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testWholeLastFailsAtTheSelectedBackwardOperand() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                execute("CREATE TABLE d AS (SELECT x,x::TIMESTAMP ts,CASE WHEN x>=12 THEN 'bad_last_value' ELSE '1' END amount "
                        + "FROM long_sequence(13)) TIMESTAMP(ts)");
                execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String draw = "rnd_int(0,2,0)";
                for (String nulls : new String[]{"", " IGNORE NULLS"}) {
                    for (int failRow : new int[]{12, 13}) {
                        final Rnd visits = new Rnd(513, 983);
                        referenceRows("SELECT " + draw + " FROM d LIMIT " + (14 - failRow), visits);
                        for (int waitRow : new int[]{12, 13}) {
                            final String sql = "SELECT last_value(CASE WHEN x<>" + waitRow + " OR wait_wal_table('observed') THEN "
                                    + "(CASE WHEN x=" + failRow + " THEN amount ELSE '1' END)::STRING::DECIMAL(30,0) END)"
                                    + nulls + " OVER (PARTITION BY " + draw + " ORDER BY ts " + WHOLE + ") z FROM d";
                            final AtomicInteger bindings = observeBindings();
                            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                            try (RecordCursorFactory factory = select(sql)) {
                                for (int open = 0; open < 2; open++) {
                                    makeWalPending();
                                    final int[] events = {0, 0};
                                    final Rnd random = new Rnd(513, 983);
                                    sqlExecutionContext.setRandom(random);
                                    final ImplicitCastException error = Assert.assertThrows(ImplicitCastException.class, () -> {
                                        try {
                                            readBatch(factory, null, events);
                                        } finally {
                                            drainWalQueue();
                                        }
                                    });
                                    TestUtils.assertContains(error.getFlyweightMessage(), "bad_last_value");
                                    Assert.assertEquals(sql, 0, events[1]);
                                    Assert.assertEquals(sql, waitRow >= failRow ? 1 : 0, events[0]);
                                    Assert.assertEquals(sql, visits.getSeed0(), random.getSeed0());
                                    Assert.assertEquals(sql, visits.getSeed1(), random.getSeed1());
                                }
                            }
                            Assert.assertEquals(sql, 0, bindings.get());
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
                engine.getBatchTestHooks().setCompileObserver(null);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testWholeLastResumesItsNonNullTerminalDecimal() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            createInput();
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            final AtomicInteger bindings = observeBindings();
            try {
                for (boolean keyed : new boolean[]{false, true}) {
                    for (String type : new String[]{"DECIMAL(8,0)", "DECIMAL(30,0)", "LONG", "DOUBLE"}) {
                        final String sql = "SELECT last_value(CASE WHEN x<>13 OR wait_wal_table('observed') THEN x::"
                                + type + " END) OVER (" + (keyed ? "PARTITION BY x%3 " : "") + "ORDER BY ts " + WHOLE
                                + ") result FROM d";
                        final String suffix = "DOUBLE".equals(type) ? ".0\n" : "\n";
                        final StringBuilder expected = new StringBuilder("result\n");
                        for (int x = 1; x <= 13; x++) {
                            final int last = keyed ? 13 - (13 - x) % 3 : 13;
                            expected.append(last).append(suffix);
                        }
                        Assert.assertEquals(sql, expected.toString(), referenceRows(sql));
                        compareAfterWait(sql, 1);
                    }
                }
                Assert.assertEquals(0, bindings.get());
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testEarlierDecimalOverflowPrecedesTheNextWalRead() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final String large = "9" + "0".repeat(75) + "m";
            execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE d AS (SELECT x, x::TIMESTAMP ts, CASE WHEN x<=2 THEN " + large
                    + " ELSE 0m END d FROM long_sequence(9)) TIMESTAMP(ts)");
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            final AtomicInteger bindings = observeBindings();
            try {
                for (boolean waitsFirst : new boolean[]{false, true}) {
                    for (int at : new int[]{1, 2, 3}) {
                        final String amount = "sum(d) OVER (ORDER BY ts " + WHOLE + ") s";
                        final String waiting = "avg(CASE WHEN x<>" + at + " OR wait_wal_table('observed') THEN x::DECIMAL(18,0) END,2)"
                                + " OVER (PARTITION BY x/16 ORDER BY ts " + WHOLE + ") a";
                        final String sql = "SELECT x," + (waitsFirst ? waiting + "," + amount : amount + "," + waiting) + " FROM d";
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = select(sql)) {
                            makeWalPending();
                            final int[] events = {0, 0};
                            final CairoException error = Assert.assertThrows(CairoException.class, () -> {
                                try {
                                    readBatch(factory, null, events);
                                } finally {
                                    drainWalQueue();
                                }
                            });
                            Assert.assertTrue(error.getFlyweightMessage().toString(), error.getFlyweightMessage().toString().contains("sum aggregation failed"));
                            Assert.assertEquals(sql, sql.indexOf("d)"), error.getPosition());
                            Assert.assertEquals(sql, 0, events[1]);
                            Assert.assertEquals(sql, at < 2 || at == 2 && waitsFirst ? 1 : 0, events[0]);
                        }
                    }
                }
                Assert.assertEquals(0, bindings.get());
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testWholeMomentsAndExtremaReadTheirWaitingOperandInPlace() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            createInput();
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            final AtomicInteger bindings = observeBindings();
            try {
                for (String aggregate : new String[]{
                        "min($)", "max($)", "ksum($)", "var_pop($)", "var_samp($)", "stddev_pop($)", "stddev_samp($)",
                        "corr($,v::DOUBLE)", "corr(v::DOUBLE,$)", "covar_pop($,v::DOUBLE)", "covar_pop(v::DOUBLE,$)",
                        "covar_samp($,v::DOUBLE)", "covar_samp(v::DOUBLE,$)"
                }) {
                    for (int row : new int[]{4, 7}) {
                        final String operand = "(CASE WHEN x<>" + row + " OR %s THEN v END)::DOUBLE";
                        final String query = "SELECT x," + aggregate.replace("$", operand)
                                + " OVER (PARTITION BY x/3 ORDER BY ts " + WHOLE + ") FROM d";
                        TestLatchedCounterFunctionFactory.reset(null);
                        final String expected = referenceRows(String.format(query, "test_latched_counter()"));
                        final int visits = TestLatchedCounterFunctionFactory.getCount();
                        TestLatchedCounterFunctionFactory.reset(null);
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        final String waiting = String.format(query, "(test_latched_counter() AND wait_wal_table('observed'))");
                        try (RecordCursorFactory factory = select(waiting)) {
                            makeWalPending();
                            final StringSink actual = new StringSink();
                            final int[] events = {0, 0};
                            try {
                                readBatch(factory, actual, events);
                            } finally {
                                drainWalQueue();
                            }
                            Assert.assertEquals(waiting, expected, actual.toString());
                            Assert.assertEquals(waiting, visits, TestLatchedCounterFunctionFactory.getCount());
                            Assert.assertEquals(waiting, visits > 0 ? 1 : 0, events[0]);
                        }
                    }
                }
                Assert.assertEquals(0, bindings.get());
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testWholeLastReadsOnlyUnresolvedPartitionsInReverse() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            createInput();
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            final AtomicInteger bindings = observeBindings();
            try {
                for (boolean ignoreNulls : new boolean[]{false, true}) {
                    for (int at : new int[]{6, 7, 8, 9, 12, 13}) {
                        final String waiting = "last_value(CASE WHEN x<>" + at + " OR wait_wal_table('observed') THEN v END)"
                                + (ignoreNulls ? " IGNORE NULLS" : "");
                        final String sql = "SELECT x, sum(v) OVER w, " + waiting
                                + " OVER w FROM d WINDOW w AS (PARTITION BY x/3 ORDER BY ts " + WHOLE + ")";
                        // Groups 6..8, 9..11 and 12..13 end in NULL. IGNORE searches each such group back to its first finite value.
                        final boolean reads = ignoreNulls ? at == 7 || at == 8 || at >= 12 : at == 8 || at == 13;
                        compareAfterWait(sql, reads ? 1 : 0);
                    }
                }
                Assert.assertEquals(0, bindings.get());
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testWholeWindowReopensAfterCancellingAWaitingExpression() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            createInput();
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            final AtomicInteger bindings = observeBindings();
            try {
                for (String call : new String[]{"avg($,2)", "last_value($)", "last_value($) IGNORE NULLS",
                        "min($)", "var_pop($::DOUBLE)", "corr(x::DOUBLE,$::DOUBLE)"}) {
                    final String argument = "(CASE WHEN x<>13 OR (rnd_long(1,1000,0)>0 AND wait_wal_table('observed'))"
                            + " THEN rnd_long(1,997,0) END)::DECIMAL(30,0)";
                    final String waiting = call.replace("$", argument) + " OVER w wv";
                    final String total = "sum(rnd_long(1,17,0)::DECIMAL(30,0)) OVER w s";
                    for (boolean waitingFirst : new boolean[]{false, true}) {
                        final String sql = "SELECT x," + (waitingFirst ? waiting + "," + total : total + "," + waiting)
                                + " FROM d WINDOW w AS (PARTITION BY x/3 ORDER BY ts " + WHOLE + ")";
                        final Rnd reference = new Rnd(421, 17);
                        final String expected = referenceRows(sql, reference);
                        final long next = reference.nextLong();
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = select(sql)) {
                            for (boolean cancel : new boolean[]{false, true, false}) {
                                makeWalPending();
                                final Rnd random = new Rnd(421, 17);
                                sqlExecutionContext.setRandom(random);
                                try {
                                    if (cancel) {
                                        cancelWhilePending(factory);
                                    } else {
                                        final StringSink actual = new StringSink();
                                        final int[] events = {0, 0};
                                        readBatch(factory, actual, events);
                                        Assert.assertEquals(sql, 1, events[0]);
                                        Assert.assertEquals(sql, expected, actual.toString());
                                        Assert.assertEquals(sql, next, random.nextLong());
                                    }
                                } finally {
                                    drainWalQueue();
                                }
                            }
                        }
                    }
                }
                Assert.assertEquals(0, bindings.get());
            } finally {
                sqlExecutionContext.setRandom(null);
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    private void assertSelectedOrdinalReopens(String frame, String... calls) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            createInput();
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            final AtomicInteger bindings = observeBindings();
            try {
                for (boolean keyed : new boolean[]{false, true}) {
                    final int partitions = keyed ? 2 : 1;
                    final String key = keyed ? "PARTITION BY (x-1)%2 " : "";
                    for (String call : calls) {
                        for (int trigger : new int[]{1, 2, 3, 4, 7}) {
                            final String value = "(CASE WHEN (x<>" + trigger
                                    + " OR (rnd_long(1,100,0)>0 AND wait_wal_table('observed'))) AND x>2 THEN rnd_long(1,997,0) END)::DECIMAL(30,0)";
                            final String sql = "SELECT x," + call.replace("$", value) + " OVER (" + key + "ORDER BY ts " + frame + ") v FROM d LIMIT 6";
                            final boolean reads = call.contains("IGNORE") ? trigger <= 2 + partitions
                                    : call.startsWith("nth") ? trigger > partitions && trigger <= 2 * partitions : trigger <= partitions;
                            final Rnd reference = new Rnd(421, 17);
                            final String expected = referenceRows(sql, reference);
                            final long after = reference.nextLong();
                            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                            try (RecordCursorFactory factory = select(sql)) {
                                for (int open = 0; open < 3; open++) {
                                    if (open == 1 && !reads) {
                                        continue;
                                    }
                                    makeWalPending();
                                    final Rnd random = new Rnd(421, 17);
                                    sqlExecutionContext.setRandom(random);
                                    try {
                                        if (open == 1) {
                                            cancelAfterMatchingPrefix(sql, factory, expected);
                                        } else {
                                            final StringSink rows = new StringSink();
                                            final int[] events = {0, 0};
                                            readBatch(factory, rows, events);
                                            Assert.assertEquals(sql, reads ? 1 : 0, events[0]);
                                            Assert.assertEquals(sql, expected, rows.toString());
                                            Assert.assertEquals(sql, after, random.nextLong());
                                        }
                                    } finally {
                                        drainWalQueue();
                                    }
                                }
                            }
                        }
                    }
                }
                Assert.assertEquals(0, bindings.get());
            } finally {
                sqlExecutionContext.setRandom(null);
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    private static void assertClosesAtSecondWait(String query, int minimumRows) throws Exception {
        execute("CREATE TABLE observed_second(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        final QueryEngine saved = sqlExecutionContext.getQueryEngine();
        final AtomicInteger bindings = observeBindings();
        final var writes = TestUtils.createSqlExecutionCtx(engine);
        writes.setQueryEngine(QueryEngine.LEGACY);
        try {
            final var first = engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("observed"));
            final var second = engine.getTableSequencerAPI().getTxnTracker(engine.verifyTableName("observed_second"));
            final long firstBefore = first.getWaiterRegistrationCount();
            final long secondBefore = second.getWaiterRegistrationCount();
            final String left = "wait_wal_table('observed'," + (first.getSeqTxn() + 1) + ")";
            final String right = "wait_wal_table('observed_second'," + (second.getSeqTxn() + 1) + ")";
            final String sql = query.replace("$left", left).replace("$right", right);
            final Rnd reference = new Rnd(5151, 91);
            final String expected = referenceRows(sql.replace(left, "true").replace(right, "true"), reference);
            final long after = reference.nextLong();
            makeWalPending();
            try (RecordCursorFactory factory = select(sql)) {
                for (int open = 0; open < 3; open++) {
                    final Rnd random = new Rnd(5151, 91);
                    sqlExecutionContext.setRandom(random);
                    final AtomicReference<TaskWait> registration = new AtomicReference<>();
                    final TaskWait.Sink prior = TaskWait.enter(registration::set);
                    int waits = 0;
                    final StringSink actual = new StringSink();
                    CursorPrinter.println(factory.getMetadata(), actual);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                        for (ResultBatch.Status status; (status = batch.poll()) != ResultBatch.Status.END; ) {
                            if (status == ResultBatch.Status.PENDING) {
                                waits++;
                                final TaskWait parked = Objects.requireNonNull(registration.getAndSet(null));
                                parked.arm(() -> { });
                                if (open == 0 && waits == 1) {
                                    Assert.assertTrue(first.getWaiterRegistrationCount() > firstBefore);
                                    Assert.assertEquals(secondBefore, second.getWaiterRegistrationCount());
                                    drainWalQueue();
                                } else if (open == 0 && waits == 2) {
                                    Assert.assertTrue(second.getWaiterRegistrationCount() > secondBefore);
                                    final String prefix = actual.toString();
                                    Assert.assertTrue(expected.startsWith(prefix));
                                    Assert.assertTrue(prefix.lines().count() > minimumRows);
                                    // Closing a pending cursor returns a reusable execution to its factory.
                                    break;
                                } else {
                                    Assert.assertEquals(1, open);
                                    Assert.assertEquals(1, waits);
                                    execute("INSERT INTO observed_second VALUES(1)", writes);
                                    drainWalQueue();
                                }
                            } else if (status == ResultBatch.Status.FAILED) {
                                throw batch.getFailure();
                            } else {
                                while (batch.remaining() > 0) {
                                    CursorPrinter.println(batch.nextRow(), factory.getMetadata(), actual);
                                }
                            }
                        }
                    } finally {
                        TaskWait.enter(prior);
                    }
                    Assert.assertEquals(2 - open, waits);
                    if (open > 0) {
                        Assert.assertEquals(expected, actual.toString());
                        Assert.assertEquals(after, random.nextLong());
                    }
                }
            }
            Assert.assertEquals(0, bindings.get());
        } finally {
            writes.close();
            sqlExecutionContext.setRandom(null);
            sqlExecutionContext.setQueryEngine(saved);
            engine.getBatchTestHooks().setCompileObserver(null);
            drainWalQueue();
        }
    }

    private static void cancelAfterMatchingPrefix(String sql, RecordCursorFactory factory, String expected) throws Exception {
        final AtomicReference<TaskWait> registration = new AtomicReference<>();
        final TaskWait.Sink prior = TaskWait.enter(registration::set);
        final FiberCancellationSignal previous = SuspensionScope.getSupplementalCancellationSignal();
        final long generation = SuspensionScope.getSupplementalCancellationSignalGeneration();
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final FiberCancellationSignal signal = new FiberCancellationSignal();
            SuspensionScope.enterSupplementalCancellationSignal(signal, signal.getGeneration());
            final StringSink prefix = new StringSink();
            CursorPrinter.println(factory.getMetadata(), prefix);
            try {
                while (cursor.hasNext()) {
                    CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), prefix);
                    Assert.assertTrue(sql, expected.startsWith(prefix.toString()));
                }
                Assert.fail("finished before the selected operand waited: " + sql);
            } catch (QueryPendingException pending) {
                Assert.assertNotNull(sql, registration.get());
                registration.get().arm(() -> { });
                signal.cancel();
                Assert.assertTrue(sql, Assert.assertThrows(CairoException.class, cursor::hasNext).isCancellation());
            }
        } finally {
            SuspensionScope.enterSupplementalCancellationSignal(previous, generation);
            TaskWait.enter(prior);
        }
    }

    private static void cancelWhilePending(RecordCursorFactory factory) throws Exception {
        final AtomicReference<TaskWait> registration = new AtomicReference<>();
        final TaskWait.Sink prior = TaskWait.enter(registration::set);
        final FiberCancellationSignal previous = SuspensionScope.getSupplementalCancellationSignal();
        final long generation = SuspensionScope.getSupplementalCancellationSignalGeneration();
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final FiberCancellationSignal signal = new FiberCancellationSignal();
            SuspensionScope.enterSupplementalCancellationSignal(signal, signal.getGeneration());
            Assert.assertThrows(QueryPendingException.class, cursor::hasNext);
            Objects.requireNonNull(registration.get()).arm(() -> { });
            signal.cancel();
            Assert.assertTrue(Assert.assertThrows(CairoException.class, cursor::hasNext).isCancellation());
        } finally {
            SuspensionScope.enterSupplementalCancellationSignal(previous, generation);
            TaskWait.enter(prior);
        }
    }

    private static void compareAfterWait(String sql, int waits) throws Exception {
        final String expected = referenceRows(sql);
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql)) {
            makeWalPending();
            final StringSink actual = new StringSink();
            final int[] events = {0, 0};
            try {
                readBatch(factory, actual, events);
            } finally {
                drainWalQueue();
            }
            Assert.assertEquals(sql, waits, events[0]);
            Assert.assertEquals(sql, expected, actual.toString());
        }
    }

    private static void createSortedWholeInput() throws Exception {
        execute("CREATE TABLE e AS (SELECT x,x::TIMESTAMP ts,x::STRING p,x::STRING q FROM long_sequence(19))"
                + " TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("UPDATE e SET p='excluded_left',q='excluded_right' WHERE x=8");
    }

    private static String sortedWholeChild(boolean highFirst) {
        final String branch = "SELECT x,ts,p::DECIMAL(74,0) a,q::DECIMAL(74,0) b FROM e WHERE ";
        return " FROM (SELECT * FROM (" + branch + (highFirst ? "x>10" : "x<=10") + " UNION ALL " + branch
                + (highFirst ? "x<=10" : "x>10") + " LIMIT 19) retained WHERE x%4<>0) d";
    }

    private static void createInput() throws Exception {
        execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE TABLE d AS (SELECT x, ((x-1)/2)::TIMESTAMP ts, "
                + "(CASE WHEN x%4<>0 AND x<=10 THEN x END)::DECIMAL(30,0) v FROM long_sequence(13)) TIMESTAMP(ts)");
    }

    private static void makeWalPending() throws Exception {
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        execute("INSERT INTO observed VALUES (1)");
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
    }

    private static AtomicInteger observeBindings() {
        final AtomicInteger bindings = new AtomicInteger();
        engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
            @Override
            public void onGenerate() { }
            @Override
            public void onJitCompile() { }
            @Override
            public void onJitSerialize() { }
            @Override
            public void onLegacyWindow() {
                bindings.incrementAndGet();
            }
        });
        return bindings;
    }

    private static String independentSortedInput(boolean highFirst) {
        final String branch = "SELECT * FROM d WHERE ";
        return " FROM (SELECT * FROM (" + branch + (highFirst ? "x>6" : "x<=6") + " UNION ALL " + branch
                + (highFirst ? "x<=6" : "x>6") + " LIMIT 13) retained WHERE x>0) u";
    }

    private void assertIndependentWholeCountAndPairReadEachKey(boolean countAll, String input, String outputOrder, boolean descending) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                execute("CREATE TABLE d AS (SELECT x,x::TIMESTAMP ts,(x%7)::DOUBLE v,(x%5)::DOUBLE p FROM long_sequence(13)) TIMESTAMP(ts)");
                execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                final String pairKey = "rnd_int(0,2,0)";
                final String order = descending ? " ORDER BY ts DESC" : " ORDER BY ts";
                final String frame = order + " " + WHOLE + ")";
                for (boolean sameText : new boolean[]{false, true}) {
                    final String countKey = sameText ? pairKey : "rnd_int(0,4,0)";
                    for (boolean countFirst : new boolean[]{false, true}) {
                        final String table = "membership_" + (sameText ? "same" : "different") + (countFirst ? "_count" : "_pair");
                        execute("CREATE TABLE " + table + " (x LONG,ts TIMESTAMP,v DOUBLE,p DOUBLE,k INT,j INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                        final Rnd end = new Rnd(513, 983);
                        final long[][] prefix = new long[2][2];
                        final int[] pairIds = new int[14];
                        final int[] countIds = new int[14];
                        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                        try (RecordCursorFactory draws = select("SELECT x," + pairKey + "," + countKey + " FROM d" + order); TableWriter writer = getWriter(table)) {
                            sqlExecutionContext.setRandom(end);
                            try (RecordCursor cursor = draws.getCursor(sqlExecutionContext)) {
                                final Record record = cursor.getRecord();
                                while (cursor.hasNext()) {
                                    final int x = (int) record.getLong(0);
                                    for (int call = 0; call < 2; call++) {
                                        final boolean isCount = (call == 0) == countFirst;
                                        if (isCount) {
                                            countIds[x] = record.getInt(2);
                                        }
                                        if (x == 4) {
                                            final int index = isCount ? 1 : 0;
                                            prefix[index][0] = end.getSeed0();
                                            prefix[index][1] = end.getSeed1();
                                        }
                                        if (!isCount && x % 5 != 1) {
                                            pairIds[x] = record.getInt(1);
                                        }
                                    }
                                }
                                cursor.toTop();
                                while (cursor.hasNext()) {
                                    final int x = (int) record.getLong(0);
                                    if (x % 5 == 1) {
                                        pairIds[x] = record.getInt(1);
                                    }
                                }
                                for (int x = 1; x <= 13; x++) {
                                    final TableWriter.Row row = writer.newRow(x);
                                    row.putLong(0, x);
                                    row.putDouble(2, x % 7);
                                    if (x % 5 != 1) {
                                        row.putDouble(3, x % 5);
                                    }
                                    row.putInt(4, pairIds[x]);
                                    row.putInt(5, countIds[x]);
                                    row.append();
                                }
                                writer.commit();
                            }
                        }
                        final String storedPair = "corr(v,p) OVER (PARTITION BY k" + frame + " z";
                        final String storedCount = (countAll ? "count(*)" : "count(v)") + " OVER (PARTITION BY j" + frame + " n";
                        final String expected = referenceRows("SELECT x," + (countFirst ? storedCount + "," + storedPair : storedPair + "," + storedCount) + " FROM " + table + outputOrder);
                        for (boolean waitInCount : countAll ? new boolean[]{false} : new boolean[]{false, true}) {
                            final String value = "CASE WHEN x%5<>1 THEN p END";
                            final String second = waitInCount ? value : "CASE WHEN x<>4 OR wait_wal_table('observed') THEN " + value + " END";
                            final String first = waitInCount ? "CASE WHEN x<>4 OR wait_wal_table('observed') THEN v END" : "v";
                            final String pair = "corr(v," + second + ") OVER (PARTITION BY " + pairKey + frame + " z";
                            final String count = (countAll ? "count(*)" : "count(" + first + ")") + " OVER (PARTITION BY " + countKey + frame + " n";
                            final String sql = "SELECT x," + (countFirst ? count + "," + pair : pair + "," + count) + input;
                            final AtomicInteger bindings = observeBindings();
                            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                            try (RecordCursorFactory factory = select(sql)) {
                                for (int open = 0; open < 3; open++) {
                                    if (open < 2) {
                                        makeWalPending();
                                    }
                                    final Rnd actual = new Rnd(513, 983);
                                    sqlExecutionContext.setRandom(actual);
                                    try {
                                        if (open == 0) {
                                            cancelWhilePending(factory);
                                            Assert.assertEquals(sql, prefix[waitInCount ? 1 : 0][0], actual.getSeed0());
                                            Assert.assertEquals(sql, prefix[waitInCount ? 1 : 0][1], actual.getSeed1());
                                        } else {
                                            final int[] events = {0, 0};
                                            final StringSink rows = new StringSink();
                                            readBatch(factory, rows, events);
                                            Assert.assertEquals(sql, open == 1 ? 1 : 0, events[0]);
                                            Assert.assertEquals(sql, 13, events[1]);
                                            Assert.assertEquals(sql, expected, rows.toString());
                                            Assert.assertEquals(sql, end.getSeed0(), actual.getSeed0());
                                            Assert.assertEquals(sql, end.getSeed1(), actual.getSeed1());
                                        }
                                    } finally {
                                        drainWalQueue();
                                    }
                                }
                            }
                            Assert.assertEquals(sql, 0, bindings.get());
                        }
                    }
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
                drainWalQueue();
            }
        });
    }

    private void assertNamedCountAndPairShareMembership(String countCall) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                execute("CREATE TABLE d AS (SELECT x,x::TIMESTAMP ts,CASE WHEN x<>8 THEN (x%7)::DOUBLE END v,"
                        + " CASE WHEN x NOT IN (2,10) THEN (x%5)::DOUBLE END p FROM long_sequence(13)) TIMESTAMP(ts)");
                execute("CREATE TABLE observed(ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE TABLE named_keys(x LONG,ts TIMESTAMP,v DOUBLE,p DOUBLE,k INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                final Rnd end = new Rnd(513, 983);
                final long[] prefix0 = new long[2];
                final long[] prefix1 = new long[2];
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                try (RecordCursorFactory source = select("SELECT x,v,p,rnd_int(0,2,0) FROM d");
                     TableWriter writer = getWriter("named_keys")) {
                    sqlExecutionContext.setRandom(end);
                    try (RecordCursor cursor = source.getCursor(sqlExecutionContext)) {
                        final Record row = cursor.getRecord();
                        while (cursor.hasNext()) {
                            final long x = row.getLong(0);
                            if (x == 4) {
                                prefix0[0] = end.getSeed0();
                                prefix1[0] = end.getSeed1();
                            }
                            final TableWriter.Row stored = writer.newRow(x);
                            stored.putLong(0, x);
                            stored.putDouble(2, row.getDouble(1));
                            stored.putDouble(3, row.getDouble(2));
                            stored.putInt(4, row.getInt(3));
                            stored.append();
                            if (x == 4) {
                                prefix0[1] = end.getSeed0();
                                prefix1[1] = end.getSeed1();
                            }
                        }
                        writer.commit();
                    }
                }
                final String count = countCall + " OVER w n";
                for (String function : new String[]{"corr", "covar_pop", "covar_samp"}) {
                    final String reference = function + "(v,p) OVER w z";
                    final String pair = function + "(v,CASE WHEN x<>4 OR wait_wal_table('observed') THEN p END) OVER w z";
                    for (boolean countFirst : new boolean[]{false, true}) {
                        final String suffix = " ORDER BY ts " + WHOLE + ")";
                        final String expected = referenceRows("SELECT x," + (countFirst ? count + "," + reference : reference + "," + count)
                                + " FROM named_keys WINDOW w AS (PARTITION BY k" + suffix);
                        final String sql = "SELECT x," + (countFirst ? count + "," + pair : pair + "," + count)
                                + " FROM d WINDOW w AS (PARTITION BY rnd_int(0,2,0)" + suffix;
                        final AtomicInteger bound = observeBindings();
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = select(sql)) {
                            for (int open = 0; open < 3; open++) {
                                if (open < 2) {
                                    makeWalPending();
                                }
                                final Rnd actual = new Rnd(513, 983);
                                sqlExecutionContext.setRandom(actual);
                                if (open == 0) {
                                    cancelWhilePending(factory);
                                    final int prefix = countFirst ? 1 : 0;
                                    Assert.assertEquals(sql, prefix0[prefix], actual.getSeed0());
                                    Assert.assertEquals(sql, prefix1[prefix], actual.getSeed1());
                                    drainWalQueue();
                                } else {
                                    final StringSink rows = new StringSink();
                                    final int[] events = new int[2];
                                    readBatch(factory, rows, events);
                                    Assert.assertEquals(sql, open == 1 ? 1 : 0, events[0]);
                                    Assert.assertEquals(sql, 13, events[1]);
                                    TestUtils.assertEquals(sql, expected, rows);
                                    Assert.assertEquals(sql, end.getSeed0(), actual.getSeed0());
                                    Assert.assertEquals(sql, end.getSeed1(), actual.getSeed1());
                                }
                                Assert.assertEquals(sql, 0, bound.get());
                            }
                        }
                    }
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
                drainWalQueue();
            }
        });
    }

    private static void readBatch(RecordCursorFactory factory, StringSink rows, int[] events) throws Exception {
        final AtomicReference<TaskWait> registration = new AtomicReference<>();
        final TaskWait.Sink prior = TaskWait.enter(registration::set);
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
            if (rows != null) {
                CursorPrinter.println(factory.getMetadata(), rows);
            }
            for (ResultBatch.Status status; (status = batch.poll()) != ResultBatch.Status.END; ) {
                if (status == ResultBatch.Status.PENDING) {
                    Assert.assertNotNull(registration.getAndSet(null));
                    events[0]++;
                    drainWalQueue();
                } else {
                    if (status == ResultBatch.Status.FAILED) {
                        throw batch.getFailure();
                    }
                    Assert.assertEquals(ResultBatch.Status.READY, status);
                    while (batch.remaining() > 0) {
                        if (rows == null) {
                            batch.nextRow();
                        } else {
                            CursorPrinter.println(batch.nextRow(), factory.getMetadata(), rows);
                        }
                        events[1]++;
                    }
                }
            }
        } finally {
            TaskWait.enter(prior);
        }
    }

    private static String streamedFirstReference(int rows, Rnd random) throws Exception {
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        final int[] seen = new int[3];
        final StringSink expected = new StringSink();
        expected.put("x\tf\n");
        try (RecordCursorFactory factory = select("SELECT x,rnd_int(0,2,0),rnd_int(1,23,0) FROM d LIMIT " + rows)) {
            sqlExecutionContext.setRandom(random);
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                while (cursor.hasNext()) {
                    final Record row = cursor.getRecord();
                    final int key = row.getInt(1);
                    if (seen[key] == 0) {
                        seen[key] = row.getInt(2);
                    }
                    expected.put(row.getLong(0)).put('\t').put(seen[key]).put(".0\n");
                }
            }
        }
        return expected.toString();
    }

    private static String referenceRows(String sql) throws Exception {
        return referenceRows(sql, null);
    }

    private static String referenceRows(String sql, Rnd random) throws Exception {
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        final StringSink expected = new StringSink();
        try (RecordCursorFactory factory = select(sql)) {
            if (random != null) {
                sqlExecutionContext.setRandom(random);
            }
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                CursorPrinter.println(cursor, factory.getMetadata(), expected, true, false);
            }
        }
        return expected.toString();
    }
}
