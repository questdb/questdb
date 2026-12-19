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
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.functions.catalogue.TxIDCurrentFunctionFactory;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;

public class WindowWholeRandomPartitionTest extends AbstractCairoTest {
    private static final String DRAW = "rnd_int(0,2,0)";
    private static final String WHOLE = " ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING";

    @Test
    public void testCachedWholeCountAndLastCheckBothProjectedErrorsInRecordCopyOrder() throws Exception {
        assertCachedWholeCopyOrder("count(amount)", "last_value(amount)", "last_value(amount) IGNORE NULLS");
    }

    @Test
    public void testCachedWholeDecimalsCheckBothProjectedErrorsInRecordCopyOrder() throws Exception {
        assertCachedWholeCopyOrder("sum(amount)", "avg(amount)", "avg(amount,2)");
    }

    @Test
    public void testCachedWholeCountAndLastVisitEarlierKeysAndOperandsInTheirPhysicalPass() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                execute("CREATE TABLE d AS (SELECT x,x::TIMESTAMP ts,CASE WHEN x=7 THEN 'bad_window_value' ELSE '1' END amt,"
                        + "CASE WHEN x IN (3,13) THEN 'bad_partition_key' ELSE '2' END other FROM long_sequence(13)) TIMESTAMP(ts)");
                final String branch = "SELECT x,ts,amt::DECIMAL(76,0) amount,other FROM d";
                final String source = "(" + branch + " UNION ALL " + branch + " WHERE x<0) data";
                for (boolean badKey : new boolean[]{false, true}) {
                    final String key = "CASE WHEN txid_current()>0 THEN " + (badKey ? "other::DECIMAL(18,0)::LONG" : "x/16") + " ELSE 1 END";
                    final String value = badKey ? "amount" : "CASE WHEN x IN (3,13) THEN other::DECIMAL(76,0) ELSE amount END";
                    for (String call : new String[]{"count($)", "last_value($)", "last_value($) IGNORE NULLS"}) {
                        final boolean count = call.startsWith("count");
                        final String sql = "SELECT x," + call.replace("$", value) + " OVER (PARTITION BY " + key + " ORDER BY ts" + WHOLE + ") FROM " + source;
                        assertWholeProjectedError(sql, count ? "bad_partition_key" : "bad_window_value", count ? 3 : 0);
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
    public void testProjectedWholeDecimalSumAndAveragesReadTheirKeyInPublicOrder() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                execute("CREATE TABLE d AS (SELECT x,x::TIMESTAMP ts,CASE WHEN x=7 THEN 'bad_window_value' ELSE '1' END amount FROM long_sequence(13)) TIMESTAMP(ts)");
                final String child = "SELECT x,ts,amount::DECIMAL(76,0) value FROM d";
                final String key = "CASE WHEN txid_current()>0 THEN x/16 ELSE 1 END";
                for (String source : new String[]{child, child + " LIMIT 13", child + " ORDER BY ts LIMIT 13",
                        "SELECT x,ts,value FROM (" + child + " ORDER BY x DESC LIMIT 13) ORDER BY ts"}) {
                    for (String measure : new String[]{"sum(value)", "avg(value)", "avg(value,0)"}) {
                        final String sql = "SELECT x," + measure + " OVER (PARTITION BY " + key + " ORDER BY ts" + WHOLE + ") s FROM (" + source + ") data";
                        final WholeError expected = readWholeError(sql, QueryEngine.LEGACY);
                        Assert.assertEquals(sql, "bad_window_value", expected.error);
                        Assert.assertEquals(sql, measure.startsWith("sum") ? 7 : 6, expected.transactions);
                        final AtomicInteger bindings = new AtomicInteger();
                        engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
                            @Override public void onGenerate() { }
                            @Override public void onJitCompile() { }
                            @Override public void onJitSerialize() { }
                            @Override public void onLegacyWindow() { bindings.incrementAndGet(); }
                        });
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = select(sql)) {
                            for (int open = 0; open < 2; open++) {
                                final long transaction = TxIDCurrentFunctionFactory.getTxID();
                                final Rnd random = new Rnd(513, 983);
                                sqlExecutionContext.setRandom(random);
                                final RuntimeException error = Assert.assertThrows(RuntimeException.class, () -> {
                                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                        CursorPrinter.println(cursor, factory.getMetadata(), new StringSink(), true, false);
                                    }
                                });
                                Assert.assertTrue(sql + " " + error, error.getMessage().contains(expected.error));
                                Assert.assertEquals(sql, expected.transactions, TxIDCurrentFunctionFactory.getTxID() - transaction);
                                Assert.assertEquals(sql, expected.nextRandom, random.nextLong());
                            }
                        }
                        Assert.assertEquals(sql, 0, bindings.get());
                    }
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setQueryEngine(saved);
                sqlExecutionContext.setRandom(null);
            }
        });
    }

    @Test
    public void testWholeDecimalAveragesOverflowBeforeAnUnobservedNullRowsKey() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                final String large = "6" + "0".repeat(75);
                execute("CREATE TABLE d AS (SELECT x,x::TIMESTAMP ts, (CASE WHEN x=1 THEN null WHEN x IN (2,3) THEN '" + large
                        + "' ELSE '0' END)::STRING::DECIMAL(76,0) huge FROM long_sequence(13)) TIMESTAMP(ts)");
                final String key = "CASE WHEN txid_current()>0 THEN x/16 ELSE 1 END";
                for (String measure : new String[]{"avg(huge)", "avg(huge,0)"}) {
                    final String sql = "SELECT x," + measure + " OVER (PARTITION BY " + key + " ORDER BY ts" + WHOLE + ") s FROM d";
                    final WholeError expected = readWholeError(sql, QueryEngine.LEGACY);
                    Assert.assertEquals(sql, "overflow", expected.error);
                    Assert.assertEquals(sql, 2, expected.transactions);
                    final AtomicInteger bound = new AtomicInteger();
                    engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
                        @Override public void onGenerate() { }
                        @Override public void onJitCompile() { }
                        @Override public void onJitSerialize() { }
                        @Override public void onLegacyWindow() { bound.incrementAndGet(); }
                    });
                    for (int open = 0; open < 2; open++) {
                        Assert.assertEquals(sql, expected, readWholeError(sql, QueryEngine.BATCH));
                    }
                    Assert.assertEquals(sql, 0, bound.get());
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(previous);
                engine.getBatchTestHooks().setCompileObserver(null);
            }
        });
    }

    @Test
    public void testWholeDecimalSumKeepsTheMembershipOfEachNullableOperand() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                createInput(13);
                for (boolean convertsKey : new boolean[]{false, true}) {
                    final String key = convertsKey
                            ? "(CASE WHEN x=3 THEN ((CASE WHEN x>0 THEN '2' ELSE 'bad_key' END)::STRING::DECIMAL(30,0))::LONG ELSE rnd_int(0,2,0) END)::INT"
                            : DRAW;
                    final String table = convertsKey ? "conditional_keys" : "drawn_keys";
                    final Rnd end = storeKeys(table, key, null);
                    for (int precision : new int[]{2, 4, 9, 18, 38, 76}) {
                        for (boolean convertsValue : new boolean[]{false, true}) {
                            final String value = (convertsValue
                                    ? "(CASE WHEN x%4=0 THEN null WHEN x>0 THEN x::STRING ELSE 'bad_value' END)::STRING" : "v")
                                    + "::DECIMAL(" + precision + ",0)";
                            final String template = "SELECT x,sum(%s) OVER w z FROM %s WINDOW w AS (PARTITION BY %s ORDER BY ts" + WHOLE + ")";
                            assertMaterializedRows(template.formatted(value, "d", key), template.formatted(value, table, "k"), end, false);
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(previous);
                engine.getBatchTestHooks().setCompileObserver(null);
            }
        });
    }

    @Test
    public void testStoredDecimalSumOverflowsAtItsSourceRowBeforeTheNextKey() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                final String large = "6" + "0".repeat(75);
                execute("CREATE TABLE d AS (SELECT x,x::TIMESTAMP ts, (CASE WHEN x IN (2,3) THEN '" + large
                        + "' ELSE '0' END)::STRING::DECIMAL(76,0) huge FROM long_sequence(13)) TIMESTAMP(ts)");
                final String key = "CASE WHEN txid_current()>0 THEN x/16 ELSE 1 END";
                final String sql = "SELECT x,sum(huge) OVER (PARTITION BY " + key + " ORDER BY ts" + WHOLE + ") s FROM d";
                final WholeError expected = readWholeError(sql, QueryEngine.LEGACY);
                Assert.assertEquals(sql, "overflow", expected.error);
                Assert.assertEquals(sql, 3, expected.transactions);
                final AtomicInteger bound = new AtomicInteger();
                engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
                    @Override public void onGenerate() { }
                    @Override public void onJitCompile() { }
                    @Override public void onJitSerialize() { }
                    @Override public void onLegacyWindow() { bound.incrementAndGet(); }
                });
                for (int open = 0; open < 2; open++) {
                    Assert.assertEquals(sql, expected, readWholeError(sql, QueryEngine.BATCH));
                }
                Assert.assertEquals(sql, 0, bound.get());
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(previous);
                engine.getBatchTestHooks().setCompileObserver(null);
            }
        });
    }

    @Test
    public void testStoredWholeCountCanRecordItsFalliblePartitionOnce() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                execute("CREATE TABLE d AS (SELECT x,((x-1)/2*100000000)::TIMESTAMP ts,"
                        + " CASE WHEN x%4<>0 THEN x END v,(x%2)::STRING part_text FROM long_sequence(4103))"
                        + " TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                final String conditional = "CASE WHEN x%7=1 THEN part_text::INT ELSE " + DRAW + " END";
                final Rnd conditionalTail = storeKeys("picked", conditional, null);
                final Rnd separateTail = storeKeys("pairs", DRAW, null);
                for (String count : new String[]{"count(*)", "count(v)"}) {
                    for (String frame : new String[]{"", " ORDER BY ts" + WHOLE}) {
                        final String sql = "SELECT x," + count + " OVER (PARTITION BY %s" + frame + ") n FROM %s";
                        assertMaterializedRows(sql.formatted(conditional, "d"), sql.formatted("k", "picked"),
                                conditionalTail, "count(*)".equals(count));
                        assertMaterializedRows(sql.formatted("part_text::INT," + DRAW, "d"),
                                sql.formatted("x%2,k", "pairs"), separateTail, "count(*)".equals(count));
                    }
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testStoredWholeCountKeepsTheFailureWithinItsPartitionKey() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                execute("CREATE TABLE d AS (SELECT x,x::TIMESTAMP ts, x v,CASE WHEN x=7 THEN 'bad_partition_key'"
                        + " ELSE '1' END part_text FROM long_sequence(13)) TIMESTAMP(ts)");
                for (boolean keyFirst : new boolean[]{true, false}) {
                    for (String moving : new String[]{DRAW, "txid_current()%3"}) {
                        final String keys = keyFirst ? "part_text::STRING::DECIMAL(30,0)," + moving : moving + ",part_text::STRING::DECIMAL(30,0)";
                        final String sql = "SELECT x,count(v) OVER (PARTITION BY " + keys + " ORDER BY ts" + WHOLE + ") n FROM d";
                        final WholeError expected = readWholeError(sql, QueryEngine.LEGACY);
                        Assert.assertEquals(sql, "bad_partition_key", expected.error);
                        final int visits = keyFirst ? 6 : 7;
                        if (moving.equals(DRAW)) {
                            final Rnd prefix = new Rnd(513, 983);
                            sqlExecutionContext.setRandom(prefix);
                            try (RecordCursorFactory factory = select("SELECT " + DRAW + " FROM d LIMIT " + visits);
                                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                while (cursor.hasNext()) {
                                    cursor.getRecord().getInt(0);
                                }
                            }
                            Assert.assertEquals(sql, prefix.nextLong(), expected.nextRandom);
                        } else {
                            Assert.assertEquals(sql, visits, expected.transactions);
                        }
                        Assert.assertEquals(sql, expected, readWholeError(sql, QueryEngine.BATCH));
                    }
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testFallibleCountKeepsThePartitionOfEachSourceRow() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                createInput(4103);
                execute("CREATE TABLE text_values AS (SELECT x,ts,x::STRING all_text,v::STRING some_text FROM d)"
                        + " TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                final Rnd draws = storeKeys("picked", DRAW, null);
                for (String frame : new String[]{" ORDER BY ts" + WHOLE, ""}) {
                    final String template = "SELECT x,count(%s) OVER (PARTITION BY %s" + frame + ") n FROM %s";
                    assertMaterializedRows(template.formatted("all_text::LONG", DRAW, "text_values"),
                            template.formatted("x", "k", "picked"), draws, true);
                    assertMaterializedRows(template.formatted("some_text::DECIMAL(30,0)", DRAW, "text_values"),
                            template.formatted("v", "k", "picked"), draws, false);
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testCheckedStoredCountStopsAtTheKeyOrValueAcrossBatches() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                for (int bad : new int[]{2047, 2048, 2049}) {
                    final String table = "d" + bad;
                    execute("CREATE TABLE " + table + " AS (SELECT x,x::TIMESTAMP ts,"
                            + "(CASE WHEN x=" + bad + " OR x=" + (bad+7) + " THEN 'bad_window_value' ELSE '9' END)::STRING txt,"
                            + "(CASE WHEN x=" + bad + " OR x=" + (bad+7) + " THEN 'bad_window_value' ELSE '9' END)::VARCHAR vc,"
                            + "'bad_partition_key'::STRING p FROM long_sequence(4103)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                    for (int offset : new int[]{-1, 0, 1}) {
                        final int keyRow = bad + offset;
                        final String key = "CASE WHEN x=" + keyRow + " THEN p::DECIMAL(30,0)::LONG ELSE txid_current()%3 END";
                        for (String value : new String[]{"txt", "vc"}) {
                            final String sql = "SELECT x,count(" + value + "::DECIMAL(30,0)) OVER (PARTITION BY " + key
                                    + " ORDER BY ts" + WHOLE + ") FROM " + table;
                            final WholeError expected = readWholeError(sql, QueryEngine.LEGACY);
                            Assert.assertEquals(sql, offset <= 0 ? "bad_partition_key" : "bad_window_value", expected.error);
                            Assert.assertEquals(sql, Math.min(bad, keyRow - 1), expected.transactions);
                            Assert.assertEquals(sql, expected, readWholeError(sql, QueryEngine.BATCH));
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testFallibleCountStopsAtTheFirstKeyOrOperand() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                createInput(13);
                execute("CREATE TABLE text_values AS (SELECT x,ts,CASE WHEN x=3 THEN 'bad_window_value' ELSE '9' END txt,"
                        + " CASE WHEN x=2 THEN 'bad_partition_key' ELSE '1' END early,"
                        + " CASE WHEN x=3 THEN 'bad_partition_key' ELSE '1' END simultaneous,"
                        + " CASE WHEN x=4 THEN 'bad_partition_key' ELSE '1' END late FROM d) TIMESTAMP(ts)");
                for (String column : new String[]{"early", "simultaneous", "late"}) {
                    final int boundary = switch (column) {
                        case "early" -> 2;
                        case "simultaneous" -> 3;
                        default -> 4;
                    };
                    for (String moving : new String[]{DRAW, "txid_current()%3"}) {
                        final String key = "CASE WHEN x=" + boundary + " THEN " + column + "::STRING::DECIMAL(30,0)::LONG ELSE " + moving + " END";
                        final String sql = "SELECT x,count(txt::STRING::DECIMAL(30,0)) OVER (PARTITION BY " + key
                                + " ORDER BY ts" + WHOLE + ") n FROM text_values";
                        final WholeError reference = readWholeError(sql, QueryEngine.LEGACY);
                        Assert.assertEquals(sql, boundary <= 3 ? "bad_partition_key" : "bad_window_value", reference.error);
                        Assert.assertEquals(sql, reference, readWholeError(sql, QueryEngine.BATCH));
                    }
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testWholeRowsKeepTheirOnceMaterializedRandomPartition() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                createInput(13);
                final Rnd draws = storeKeys("picked", DRAW, null);
                for (String call : new String[]{
                        "count(*)", "count(v)", "sum(v::DECIMAL(30,0))", "avg(v::DECIMAL(30,0),2)",
                        "last_value(v)", "last_value(v) IGNORE NULLS",
                        "first_value(v)", "first_value(v) IGNORE NULLS", "nth_value(v,1)", "nth_value(v,2)", "avg(v::DECIMAL(30,0))", "avg(v::DOUBLE)", "sum(v::DOUBLE)",
                        "min(v)", "max(v)", "ksum(v::DOUBLE)", "var_pop(v::DOUBLE)",
                        "var_samp(v::DOUBLE)", "stddev_pop(v::DOUBLE)", "stddev_samp(v::DOUBLE)",
                        "corr(v::DOUBLE,(x%%5)::DOUBLE)", "covar_pop(v::DOUBLE,(x%%5)::DOUBLE)", "covar_samp(v::DOUBLE,(x%%5)::DOUBLE)"
                }) {
                    final String template = "SELECT x," + call + " OVER (PARTITION BY %s%s) measure FROM %s";
                    final String reference = template.formatted("k", " ORDER BY ts" + WHOLE, "picked");
                    for (String bounds : new String[]{" ORDER BY ts" + WHOLE, " ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING", ""}) {
                        final String actual = template.formatted(DRAW, bounds, "d");
                        assertMaterializedRows(actual, reference, draws, "count(*)".equals(call));
                    }
                }
                int index = 0;
                for (String key : new String[]{"rnd_long(0,2,0)", "rnd_int()%3", "rnd_long()%3"}) {
                    final String table = "varying" + index++;
                    final Rnd end = storeKeys(table, "(" + key + ")::INT", null);
                    final String sql = "SELECT x,count(*) OVER (PARTITION BY %s ORDER BY ts" + WHOLE + ") n FROM %s";
                    assertMaterializedRows(sql.formatted(key, "d"), sql.formatted("k", table), end, true);
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testNamedRandomPartitionRetainsOneMembershipAcrossDifferentPasses() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                createInput(4103);
                final Rnd draws = storeKeys("picked", DRAW, null);
                final String shared = "SELECT x,count(*) OVER w n,last_value(v) IGNORE NULLS OVER w z,sum(v::DECIMAL(30,0)) OVER w total "
                        + "FROM %s WINDOW w AS (PARTITION BY %s ORDER BY ts" + WHOLE + ")";
                assertMaterializedRows(shared.formatted("d", DRAW), shared.formatted("picked", "k"), draws, false);
                final String opposite = "SELECT x,count(*) OVER (p ORDER BY ts" + WHOLE + ") n,"
                        + "last_value(v) IGNORE NULLS OVER (p ORDER BY x DESC" + WHOLE + ") z FROM %s WINDOW p AS (PARTITION BY x%%3,%s)";
                assertMaterializedRows(opposite.formatted("d", DRAW), opposite.formatted("picked", "k"), draws, false);
                final String argument = "SELECT x,sum(rnd_int(1,61,0)::DOUBLE) OVER w n FROM %s WINDOW w AS (PARTITION BY %s ORDER BY ts" + WHOLE + ")";
                assertMaterializedRows(argument.formatted("d", DRAW), argument.formatted("picked", "k"), draws, false);
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testIndependentRandomPartitionsConsumeTheirOwnDrawsInRowOrder() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                createInput(4103);
                int n = 0;
                for (String second : new String[]{DRAW, "rnd_int(1,7,0)"}) {
                    final String table = "picked" + n++;
                    final Rnd draws = storeKeys(table, DRAW, second);
                    final String separate = "SELECT x,count(*) OVER w n,last_value(v) IGNORE NULLS OVER uf z "
                            + "FROM %s WINDOW w AS (PARTITION BY %s ORDER BY ts" + WHOLE
                            + "), uf AS (PARTITION BY %s ORDER BY x DESC" + WHOLE + ")";
                    assertMaterializedRows(separate.formatted("d", DRAW, second), separate.formatted(table, "k", "j"), draws, false);
                    final String composite = "SELECT x,count(*) OVER (PARTITION BY %s,%s ORDER BY ts" + WHOLE + ") n FROM %s";
                    assertMaterializedRows(composite.formatted(DRAW, second, "d"), composite.formatted("k", "j", table), draws, true);
                }
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testNamedAndIndependentChangingTxidKeysKeepTheirSourceMembership() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                createInput(13);
                for (boolean independent : new boolean[]{false, true}) {
                    final String table = independent ? "two_tx" : "one_tx";
                    final String first = "CASE WHEN (txid_current()-%d-1)%%7<3 THEN 0 ELSE 1 END";
                    final String second = "CASE WHEN (txid_current()-%d-1)%%11<6 THEN 0 ELSE 1 END";
                    final long modelStart = TxIDCurrentFunctionFactory.getTxID();
                    storeKeys(table, first.formatted(modelStart), independent ? second.formatted(modelStart) : null);
                    final long expectedCalls = independent ? 26 : 13;
                    Assert.assertEquals(expectedCalls, TxIDCurrentFunctionFactory.getTxID() - modelStart);
                    final String template = "SELECT x,count(*) OVER w n,last_value(v) IGNORE NULLS OVER "
                            + (independent ? "u" : "w") + " z FROM %s WINDOW w AS (PARTITION BY %s ORDER BY ts" + WHOLE + ")"
                            + (independent ? ",u AS (PARTITION BY %s ORDER BY x DESC" + WHOLE + ")" : "");
                    final String reference = template.formatted(table, "k", "j");
                    final StringSink expected = new StringSink();
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    try (RecordCursorFactory f = select(reference); RecordCursor c = f.getCursor(sqlExecutionContext)) {
                        CursorPrinter.println(c, f.getMetadata(), expected, true, false);
                    }
                    final long before = TxIDCurrentFunctionFactory.getTxID();
                    final String sql = template.formatted("d", first.formatted(before), second.formatted(before));
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    final StringSink actual = new StringSink();
                    try (RecordCursorFactory f = select(sql); RecordCursor c = f.getCursor(sqlExecutionContext)) {
                        CursorPrinter.println(c, f.getMetadata(), actual, true, false);
                    }
                    Assert.assertEquals(sql, expected.toString(), actual.toString());
                    Assert.assertEquals(sql, expectedCalls, TxIDCurrentFunctionFactory.getTxID() - before);
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testFallibleWholeWindowsStopAtTheFirstObservedKeyOrValue() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                final String large = "6" + "0".repeat(75);
                execute("CREATE TABLE d AS (SELECT x,x::TIMESTAMP ts,(CASE WHEN x<=2 THEN '" + large
                        + "' ELSE '0' END)::STRING::DECIMAL(76,0) huge FROM long_sequence(13)) TIMESTAMP(ts)");
                final String value = "(CASE WHEN x=3 THEN 'bad_window_value' ELSE '1' END)::STRING::DECIMAL(30,0)";
                final String stable = " OVER (PARTITION BY x%3 ORDER BY ts" + WHOLE + ")";
                for (String draw : new String[]{DRAW, "txid_current()%3"}) {
                    for (int keyRow : new int[]{0, 2, 3, 4}) {
                        final String key = keyRow == 0 ? "CASE WHEN x=7 THEN " + draw + " ELSE 0 END"
                                : "CASE WHEN x=" + keyRow + " THEN ((CASE WHEN x=" + keyRow
                                + " THEN 'bad_partition_key' ELSE '1' END)::STRING::DECIMAL(30,0))::LONG ELSE " + draw + " END";
                        final String part = " OVER (PARTITION BY " + key + " ORDER BY ts" + WHOLE + ")";
                        final String count = "count(*)" + part + " n";
                        final String sum = "sum(" + value + ")" + stable + " s";
                        for (String calls : new String[]{"sum(" + value + ")" + part + " s", "avg(" + value + ",2)" + part + " a",
                                "count(" + value + ")" + part + " n", count + "," + sum, sum + "," + count}) {
                            final String sql = "SELECT " + calls + " FROM d";
                            final WholeError expected = readWholeError(sql, QueryEngine.LEGACY);
                            if (keyRow == 0) {
                                Assert.assertEquals(sql, "bad_window_value", expected.error);
                                Assert.assertEquals(sql, 0, expected.transactions);
                                Assert.assertEquals(sql, new Rnd(513, 983).nextLong(), expected.nextRandom);
                            }
                            Assert.assertEquals(sql, expected, readWholeError(sql, QueryEngine.BATCH));
                        }
                    }
                    final String descending = " ORDER BY x DESC" + WHOLE + ")";
                    final String reverseKey = " OVER (PARTITION BY CASE WHEN x=7 THEN " + draw + " ELSE 0 END" + descending;
                    final String reverseValue = "sum((CASE WHEN x=11 THEN 'bad_window_value' ELSE '1' END)::STRING::DECIMAL(30,0))"
                            + " OVER (PARTITION BY x%3" + descending;
                    final String reverseCount = "count(*)" + reverseKey;
                    for (String projection : new String[]{reverseCount + "," + reverseValue, reverseValue + "," + reverseCount}) {
                        final String sql = "SELECT " + projection + " FROM d";
                        final WholeError expected = readWholeError(sql, QueryEngine.LEGACY);
                        Assert.assertEquals(sql, "bad_window_value", expected.error);
                        Assert.assertEquals(sql, 0, expected.transactions);
                        Assert.assertEquals(sql, new Rnd(513, 983).nextLong(), expected.nextRandom);
                        Assert.assertEquals(sql, expected, readWholeError(sql, QueryEngine.BATCH));
                    }
                    final String overflow = "SELECT sum(huge) OVER (PARTITION BY CASE WHEN x=7 THEN " + draw
                            + " ELSE 0 END ORDER BY ts" + WHOLE + ") FROM d";
                    final WholeError expected = readWholeError(overflow, QueryEngine.LEGACY);
                    Assert.assertEquals(overflow, "overflow", expected.error);
                    Assert.assertEquals(overflow, 0, expected.transactions);
                    Assert.assertEquals(overflow, new Rnd(513, 983).nextLong(), expected.nextRandom);
                    Assert.assertEquals(overflow, expected, readWholeError(overflow, QueryEngine.BATCH));
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testFallibleWholeMomentsVisitTheirSelectedOperandsAndKeysInOrder() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                createInput(13);
                final String value = "((CASE WHEN x=3 THEN 'bad_window_value' ELSE '1' END)::STRING::DECIMAL(30,0))::DOUBLE";
                final String separate = "count(*) OVER (PARTITION BY x%3 ORDER BY ts" + WHOLE + ")";
                for (String moving : new String[]{DRAW, "txid_current()%3"}) {
                    for (int row : new int[]{0, 2, 3, 4}) {
                        final String key = row == 0 ? "CASE WHEN x=7 THEN " + moving + " ELSE 0 END"
                                : "CASE WHEN x=" + row + " THEN ((CASE WHEN x=" + row
                                + " THEN 'bad_partition_key' ELSE '1' END)::STRING::DECIMAL(30,0))::LONG ELSE " + moving + " END";
                        final String partition = " OVER (PARTITION BY " + key + " ORDER BY ts" + WHOLE + ")";
                        for (String call : new String[]{"min(" + value + ")", "var_pop(" + value + ")", "corr(x::DOUBLE," + value + ")",
                                "covar_samp(" + value + ",x::DOUBLE)"}) {
                            final String moment = call + partition;
                            for (String projection : new String[]{moment, separate + "," + moment, moment + "," + separate}) {
                                final String sql = "SELECT " + projection + " FROM d";
                                final WholeError expected = readWholeError(sql, QueryEngine.LEGACY);
                                if (row == 0) {
                                    Assert.assertEquals(sql, "bad_window_value", expected.error);
                                    Assert.assertEquals(sql, 0, expected.transactions);
                                    Assert.assertEquals(sql, new Rnd(513, 983).nextLong(), expected.nextRandom);
                                }
                                Assert.assertEquals(sql, expected, readWholeError(sql, QueryEngine.BATCH));
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    private void assertCachedWholeCopyOrder(String... measures) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine saved = sqlExecutionContext.getQueryEngine();
            try {
                execute("CREATE TABLE d AS (SELECT x,x::TIMESTAMP ts,"
                        + "CASE WHEN x=7 THEN 'bad_window_value' ELSE '1' END amt,"
                        + "CASE WHEN x=7 THEN 'bad_partition_key' ELSE '1' END part FROM long_sequence(13)) TIMESTAMP(ts)");
                Assert.assertEquals("bad_window_value", readWholeError("SELECT amt::DECIMAL(74,0) FROM d", QueryEngine.LEGACY).error);
                Assert.assertEquals("bad_partition_key", readWholeError("SELECT part::DECIMAL(18,0)::LONG FROM d", QueryEngine.LEGACY).error);
                final String value = "amt::DECIMAL(74,0) amount";
                final String key = "part::DECIMAL(18,0)::LONG partkey";
                for (boolean light : new boolean[]{true, false}) {
                    setProperty(PropertyKey.CAIRO_SQL_WINDOW_CACHED_LIGHT_ENABLED, Boolean.toString(light));
                    for (boolean valueFirst : new boolean[]{true, false}) {
                        final String columns = valueFirst ? value + "," + key : key + "," + value;
                        final String branch = "SELECT x,ts," + columns + " FROM d";
                        for (String projected : new String[]{"x", "partkey", "amount"}) {
                            for (boolean union : new boolean[]{false, true}) {
                                final boolean copiesRecord = union || !light;
                                final boolean copiesValueFirst = projected.equals("amount") || projected.equals("x") && valueFirst;
                                for (String measure : measures) {
                                    final String sql = "SELECT " + projected + "," + measure + " OVER (PARTITION BY "
                                            + "CASE WHEN txid_current()>0 THEN partkey ELSE 1 END ORDER BY ts" + WHOLE
                                            + ") z FROM (" + branch + (union ? " UNION ALL " + branch + " WHERE x<0" : "") + ") data";
                                    final boolean average = measure.startsWith("avg");
                                    final boolean readsValueFirst = copiesRecord ? copiesValueFirst : average;
                                    final long transactions = copiesRecord && measure.startsWith("last") ? 0 : copiesRecord || average ? 6 : 7;
                                    assertWholeProjectedError(sql, readsValueFirst ? "bad_window_value" : "bad_partition_key", transactions);
                                }
                            }
                        }
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_SQL_WINDOW_CACHED_LIGHT_ENABLED, "true");
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(saved);
            }
        });
    }

    private static void assertWholeProjectedError(String sql, String marker, long transactions) throws Exception {
        final WholeError expected = readWholeError(sql, QueryEngine.LEGACY);
        Assert.assertEquals(sql, marker, expected.error);
        Assert.assertEquals(sql, transactions, expected.transactions);
        final AtomicInteger bindings = new AtomicInteger();
        engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
            @Override public void onGenerate() { }
            @Override public void onJitCompile() { }
            @Override public void onJitSerialize() { }
            @Override public void onLegacyWindow() { bindings.incrementAndGet(); }
        });
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql)) {
            for (int open = 0; open < 2; open++) {
                final long transaction = TxIDCurrentFunctionFactory.getTxID();
                final Rnd random = new Rnd(513, 983);
                sqlExecutionContext.setRandom(random);
                final RuntimeException error = Assert.assertThrows(RuntimeException.class, () -> {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), new StringSink(), true, false);
                    }
                });
                Assert.assertTrue(sql + " " + error, error.getMessage().contains(expected.error));
                Assert.assertEquals(sql, expected.transactions, TxIDCurrentFunctionFactory.getTxID() - transaction);
                Assert.assertEquals(sql, expected.nextRandom, random.nextLong());
            }
        }
        Assert.assertEquals(sql, 0, bindings.get());
    }

    private static WholeError readWholeError(String sql, QueryEngine mode) throws Exception {
        sqlExecutionContext.setQueryEngine(mode);
        final Rnd random = new Rnd(513, 983);
        final long transaction = TxIDCurrentFunctionFactory.getTxID();
        try (RecordCursorFactory factory = select(sql)) {
            sqlExecutionContext.setRandom(random);
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                CursorPrinter.println(cursor, factory.getMetadata(), new StringSink(), true, false);
            }
        } catch (RuntimeException failure) {
            final String message = failure.getMessage();
            for (String error : new String[]{"bad_partition_key", "bad_window_value", "overflow"}) {
                if (message != null && message.contains(error)) {
                    return new WholeError(error, TxIDCurrentFunctionFactory.getTxID() - transaction, random.nextLong());
                }
            }
            throw failure;
        }
        throw new AssertionError("expected a failing input in " + sql);
    }

    private record WholeError(String error, long transactions, long nextRandom) {
    }

    private static void assertMaterializedRows(String sql, String reference, Rnd keyTail, boolean checkCounts) throws Exception {
        final Rnd model = new Rnd(keyTail.getSeed0(), keyTail.getSeed1());
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        final StringSink expected = new StringSink();
        try (RecordCursorFactory factory = select(reference)) {
            sqlExecutionContext.setRandom(model);
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                CursorPrinter.println(cursor, factory.getMetadata(), expected, true, false);
            }
        }
        final long after = model.nextLong();
        final AtomicInteger bindings = new AtomicInteger();
        engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
            @Override public void onGenerate() { }
            @Override public void onJitCompile() { }
            @Override public void onJitSerialize() { }
            @Override public void onLegacyWindow() { bindings.incrementAndGet(); }
        });
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql)) {
            sqlExecutionContext.setRandom(new Rnd(513, 983));
            try (RecordCursor partial = factory.getCursor(sqlExecutionContext)) {
                Assert.assertTrue(partial.hasNext());
            }
            for (int open = 0; open < 2; open++) {
                final Rnd random = new Rnd(513, 983);
                sqlExecutionContext.setRandom(random);
                final StringSink actual = new StringSink();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    if (open == 0) {
                        CursorPrinter.println(cursor, factory.getMetadata(), actual, true, false);
                    } else {
                        final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                        CursorPrinter.println(factory.getMetadata(), actual);
                        for (ResultBatch.Status status; (status = batch.poll()) != ResultBatch.Status.END;) {
                            if (status == ResultBatch.Status.FAILED) {
                                throw batch.getFailure();
                            }
                            Assert.assertEquals(ResultBatch.Status.READY, status);
                            while (batch.remaining() > 0) {
                                CursorPrinter.println(batch.nextRow(), factory.getMetadata(), actual);
                            }
                        }
                    }
                }
                if (checkCounts) {
                    final Map<Integer, Integer> counts = new HashMap<>();
                    for (String line : actual.toString().lines().skip(1).toList()) {
                        final int size = Integer.parseInt(line.substring(line.indexOf('\t') + 1));
                        counts.merge(size, 1, Integer::sum);
                    }
                    for (Map.Entry<Integer, Integer> group : counts.entrySet()) {
                        Assert.assertTrue(sql + " " + counts, group.getKey() > 0 && group.getValue() % group.getKey() == 0);
                    }
                }
                Assert.assertEquals(sql, expected.toString(), actual.toString());
                Assert.assertEquals(sql, after, random.nextLong());
            }
            Assert.assertEquals(sql, 0, bindings.get());
        } finally {
            engine.getBatchTestHooks().setCompileObserver(null);
        }
    }

    static void createInput(int rows) throws Exception {
        execute("CREATE TABLE d AS (SELECT x, ((x-1)/2*100000000)::TIMESTAMP ts,CASE WHEN x%4<>0 THEN x END v "
                + "FROM long_sequence(" + rows + ")) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
    }

    @Test
    public void testIndependentSortedGroupsProduceOneCompleteSeededTraversal() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                createInput(13);
                final Rnd keys = storeKeys("picked", DRAW, null);
                final String sum = "sum(rnd_int(1,61,0)::DOUBLE) OVER w";
                final String last = "last_value(rnd_int(1,23,0)::DOUBLE) IGNORE NULLS OVER w";
                final String whole = " ORDER BY x DESC" + WHOLE + ")";
                final String stored = " FROM picked WINDOW w AS (PARTITION BY k" + whole;
                final SeededGroups[] possible = new SeededGroups[2];
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                try (RecordCursorFactory sums = select("SELECT x," + sum + stored);
                     RecordCursorFactory lasts = select("SELECT x," + last + stored)) {
                    for (int order = 0; order < 2; order++) {
                        final Rnd random = new Rnd(keys.getSeed0(), keys.getSeed1());
                        final Map<Long, Double> first = readGroupValues(order == 0 ? sums : lasts, random);
                        final Map<Long, Double> second = readGroupValues(order == 0 ? lasts : sums, random);
                        possible[order] = new SeededGroups(order == 0 ? first : second, order == 0 ? second : first, random.nextLong());
                    }
                }
                Assert.assertNotEquals(possible[0], possible[1]);
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);
                    for (boolean lastFirst : new boolean[]{false, true}) {
                        final String calls = lastFirst ? last + "," + sum : sum + "," + last;
                        final String sql = "SELECT x," + calls + (mode == QueryEngine.LEGACY ? stored
                                : " FROM d WINDOW w AS (PARTITION BY " + DRAW + whole);
                        try (RecordCursorFactory factory = select(sql)) {
                            SeededGroups previousOpen = null;
                            for (int open = 0; open < 2; open++) {
                                final Rnd random = mode == QueryEngine.LEGACY ? new Rnd(keys.getSeed0(), keys.getSeed1()) : new Rnd(513, 983);
                                sqlExecutionContext.setRandom(random);
                                final Map<Long, Double> sums = new HashMap<>();
                                final Map<Long, Double> lasts = new HashMap<>();
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    final Record record = cursor.getRecord();
                                    while (cursor.hasNext()) {
                                        final long x = record.getLong(0);
                                        sums.put(x, record.getDouble(lastFirst ? 2 : 1));
                                        lasts.put(x, record.getDouble(lastFirst ? 1 : 2));
                                    }
                                }
                                final SeededGroups actual = new SeededGroups(sums, lasts, random.nextLong());
                                Assert.assertTrue(sql + " " + actual + " expected " + possible[0] + " or " + possible[1],
                                        actual.equals(possible[0]) || actual.equals(possible[1]));
                                if (previousOpen != null) {
                                    Assert.assertEquals(sql, previousOpen, actual);
                                }
                                previousOpen = actual;
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    private static Map<Long, Double> readGroupValues(RecordCursorFactory factory, Rnd random) throws Exception {
        final Map<Long, Double> values = new HashMap<>();
        sqlExecutionContext.setRandom(random);
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                Assert.assertNull(values.put(record.getLong(0), record.getDouble(1)));
            }
        }
        Assert.assertEquals(13, values.size());
        return values;
    }

    private record SeededGroups(Map<Long, Double> sums, Map<Long, Double> lasts, long nextRandom) {
    }

    @Test
    public void testAllStoredDecimalWidthsCanFeedDoubleWindowsOnOneMembership() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                createInput(13);
                final Rnd end = storeKeys("picked", DRAW, null);
                final String frame = " ORDER BY ts" + WHOLE + ")";
                for (int precision : new int[]{2, 4, 9, 18, 38, 76}) {
                    final int scale = precision / 2;
                    final String limit = "9".repeat(precision - scale) + "." + "9".repeat(scale);
                    final String name = "stored" + precision;
                    execute("CREATE TABLE " + name + " AS (SELECT x,ts,k,(CASE WHEN x%4=0 THEN NULL WHEN x%3=1 THEN '"
                            + limit + "' WHEN x%3=2 THEN '-" + limit + "' ELSE '0.5' END)::STRING::DECIMAL("
                            + precision + "," + scale + ") v FROM picked) TIMESTAMP(ts)");
                    for (String function : new String[]{"count", "sum", "avg", "min", "var_pop", "last_value"}) {
                        final String sql = "SELECT x," + function + "(v::DOUBLE)" + (function.equals("last_value") ? " IGNORE NULLS" : "")
                                + " OVER (PARTITION BY %s" + frame + " FROM " + name;
                        final String computed = sql.formatted(DRAW);
                        final String stored = sql.formatted("k");
                        assertMaterializedRows(computed, stored, end, false);
                        if (!function.equals("count")) {
                            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                            final Map<Long, Double> expected;
                            try (RecordCursorFactory factory = select(stored)) {
                                expected = readGroupValues(factory, new Rnd(end.getSeed0(), end.getSeed1()));
                            }
                            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                            try (RecordCursorFactory factory = select(computed)) {
                                final Map<Long, Double> actual = readGroupValues(factory, new Rnd(513, 983));
                                Assert.assertEquals(computed, expected.keySet(), actual.keySet());
                                for (var entry : expected.entrySet()) {
                                    Assert.assertEquals(computed, Double.doubleToRawLongBits(entry.getValue()),
                                            Double.doubleToRawLongBits(actual.get(entry.getKey())));
                                }
                            }
                        }
                    }
                }
                final String nested = "SELECT x,sum(v::DECIMAL(30,0)::DOUBLE) OVER (PARTITION BY %s" + frame + " FROM %s";
                assertMaterializedRows(nested.formatted(DRAW, "d"), nested.formatted("k", "picked"), end, false);
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    static Rnd storeKeys(String table, String first, String second) throws Exception {
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        execute("CREATE TABLE " + table + "(x LONG,ts TIMESTAMP,v LONG,k INT,j INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        final Rnd random = new Rnd(513, 983);
        try (RecordCursorFactory factory = select("SELECT x,ts,v," + first + (second != null ? "," + second : "") + " FROM d");
             TableWriter writer = getWriter(table)) {
            sqlExecutionContext.setRandom(random);
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final Record record = cursor.getRecord();
                while (cursor.hasNext()) {
                    final TableWriter.Row row = writer.newRow(record.getTimestamp(1));
                    row.putLong(0, record.getLong(0));
                    row.putLong(2, record.getLong(2));
                    row.putInt(3, record.getInt(3));
                    if (second != null) {
                        row.putInt(4, record.getInt(4));
                    }
                    row.append();
                }
            }
            writer.commit();
        }
        return random;
    }
}
