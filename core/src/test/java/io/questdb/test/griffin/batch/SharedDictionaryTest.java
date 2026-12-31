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

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Chars;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.CustomisableRunnable;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * The drivers of a batch execution share the dictionary of a computed SYMBOL: a query over {@code v::SYMBOL} runs on as
 * many workers as the same query over {@code v}, a VARCHAR, and returns the exact values of its non-symbol counterpart
 * and independently derived reference expectations. A {@code #} in a query stands for the computed column.
 */
public class SharedDictionaryTest extends AbstractCairoTest {
    private static final long DAY0_TS = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
    // the texts of a row in eleven: NULL, empty, of one and of two UTF-16 units, longer than a buffer of a dictionary
    // grows by, and of a few or, for more than half the rows, of many thousand values
    private static final String TEXT = "CASE (x % 11)::INT WHEN 0 THEN NULL WHEN 1 THEN '' WHEN 2 THEN '\u00e9\u4e2d' WHEN 3 THEN '\ud83d\ude00' || (x % 7)"
            + " WHEN 4 THEN rpad('', 3_000 + (x % 5)::INT, 'xyz') ELSE 'k' || (x % 9_973) END";
    private static final int WORKERS = 4;

    @Test
    public void testAggregatesReturnComputedSymbols() throws Exception {
        runParallel((engine, compiler, context) -> {
            createTables(engine, context);
            final String[] queries = {
                    "SELECT k, first(v::SYMBOL) a, last(v::SYMBOL) b, first_not_null(v::SYMBOL) c, last_not_null(v::SYMBOL) d FROM t ORDER BY k",
                    "SELECT first(v::SYMBOL) a, last(upper(v)::SYMBOL) b, count() c FROM t",
                    "SELECT k, first('abc'::SYMBOL) a, last(NULL::SYMBOL) b FROM t ORDER BY k",
                    "SELECT k, last(v::SYMBOL) a, avg(px) b FROM (SELECT * FROM t LIMIT 30_000) ORDER BY k",
                    "SELECT id % 5_000 g, last(v::SYMBOL) a, first(y) b FROM t ORDER BY g",
                    "SELECT ts, first(v::SYMBOL) a FROM t SAMPLE BY 1h",
                    "SELECT ts, k, last(v::SYMBOL) a FROM t SAMPLE BY 1h ORDER BY ts, k",
                    "SELECT ts, k, last(v::SYMBOL) a FROM t WHERE k <> 3 OR ts > '2024-01-01T05' SAMPLE BY 1h FILL(PREV) ORDER BY ts, k",
                    "SELECT h.offset / 1_000_000 o, last(u.v::SYMBOL) a, first(t.v::SYMBOL) b FROM t HORIZON JOIN u ON (k) LIST (-2s, 0s, 3s) AS h ORDER BY o"
            };
            for (String sql : queries) {
                final String plan = operations(compiler, context, sql);
                TestUtils.assertContains(plan, "| " + WORKERS + " |");
                TestUtils.assertNotContains(plan, "runs on one driver");
                assertMatchesNonSymbol(compiler, context, sql.replace("::SYMBOL", "::STRING"), sql);
            }
            // Independent Java checks for representative computed-SYMBOL aggregate queries.
            assertBatchExact(compiler, context, queries[0], expectedFirstLastByK());
            assertBatchExact(compiler, context, queries[1], "a\tb\tc\n:SYMBOL\t" + upperText(40_000) + ":SYMBOL\t40000:LONG\n");
            assertBatchExact(compiler, context, queries[2], """
                    k\ta\tb
                    0:INT\tabc:SYMBOL\t:SYMBOL
                    1:INT\tabc:SYMBOL\t:SYMBOL
                    2:INT\tabc:SYMBOL\t:SYMBOL
                    3:INT\tabc:SYMBOL\t:SYMBOL
                    4:INT\tabc:SYMBOL\t:SYMBOL
                    5:INT\tabc:SYMBOL\t:SYMBOL
                    6:INT\tabc:SYMBOL\t:SYMBOL
                    """);
            final String rollupSql = "SELECT k, y, first(v::SYMBOL) a FROM t WHERE id < 5_000 GROUP BY ROLLUP(k, y) ORDER BY k, y";
            assertMatchesNonSymbol(compiler, context, rollupSql.replace("::SYMBOL", "::STRING"), rollupSql);
            // the calls that read one SYMBOL share its column, and a column of a table needs none
            TestUtils.assertContains(explain(compiler, context, "SELECT k, first(v::SYMBOL) a, last(v::SYMBOL) b, last(y) c FROM t"),
                    "columns: [k, y, v::SYMBOL AS symbol]");
        });
    }

    @Test
    public void testAggregatesWithFilterRunInDrivers() throws Exception {
        assertPlansOfVarchar(
                "SELECT k, sum(id) FILTER (WHERE # = 'k17' OR length(#) = 2) s, count() FILTER (WHERE # IS NULL) c FROM t ORDER BY k",
                "SELECT k, sum(length(#)) s FROM t ORDER BY k"
        );
    }

    @Test
    public void testBindVariablesChangeTheTexts() throws Exception {
        runParallel((engine, compiler, context) -> {
            createTables(engine, context);
            final String sql = "SELECT s, count() c, min(id) i FROM (SELECT concat(v, $1)::SYMBOL s, id FROM t) GROUP BY s ORDER BY s, i";
            context.getBindVariableService().clear();
            context.getBindVariableService().setStr(0, "first");
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (String suffix : new String[]{"first", null, "second", "first"}) {
                    context.getBindVariableService().setStr(0, suffix);
                    final String expected = expectedConcatGroupBy(suffix);
                    TestUtils.assertEquals(expected, print(factory, context));
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testDistinctRunsInDrivers() throws Exception {
        assertPlansOfVarchar(
                "SELECT DISTINCT s FROM (SELECT # s FROM t)",
                "SELECT DISTINCT s, k FROM (SELECT # s, k FROM t)",
                "SELECT k, min(s), max(s), first(s), last(s) FROM (SELECT k, # s FROM t) ORDER BY k",
                "SELECT k, first(#) a, last(#) b FROM t ORDER BY k"
        );
        runParallel((engine, compiler, context) -> {
            createTables(engine, context);
            final Set<String> allDistinct = new HashSet<>();
            @SuppressWarnings("unchecked")
            final Set<String>[] byK = new Set[7];
            for (int k = 0; k < 7; k++) {
                byK[k] = new HashSet<>();
            }
            for (int x = 1; x <= 40_000; x++) {
                final String val = text(x);
                if (val != null) {
                    allDistinct.add(val);
                    byK[x % 7].add(val);
                }
            }
            final StringSink expectedByK = new StringSink();
            expectedByK.put("k\tc\n");
            for (int k = 0; k < 7; k++) {
                expectedByK.put(k).put(":INT\t").put(byK[k].size()).put(":LONG\n");
            }
            // the keys of a SYMBOL merge, which the texts of a VARCHAR do not
            final String[][] checks = {
                    {"SELECT count_distinct(s) FROM (SELECT v::SYMBOL s FROM t)", "count_distinct\n" + allDistinct.size() + ":LONG\n"},
                    {"SELECT k, count_distinct(v::SYMBOL) c FROM t ORDER BY k", expectedByK.toString()}
            };
            for (String[] check : checks) {
                TestUtils.assertContains(operations(compiler, context, check[0]), "| Partial Group By | | " + WORKERS + " |");
                assertBatchExact(compiler, context, check[0], check[1]);
            }
        });
    }

    @Test
    public void testDriversReadTextsWhileAnotherAddsMore() throws Exception {
        // one thread computes the SYMBOLs of a LIMIT, and the drivers of the join and of the operators after it read the
        // texts of its first batches while it adds those of the next ones, most of them new
        runParallel((engine, compiler, context) -> {
            createTables(engine, context);
            for (String source : new String[]{
                    "SELECT id, v::SYMBOL s FROM t LIMIT 30_000",
                    "SELECT id, concat(id, v)::SYMBOL s FROM t LIMIT 30_000"
            }) {
                final String strSource = source.replace("::SYMBOL", "::STRING");
                final String join = "SELECT a.id, b.k, a.s, length(a.s) l, upper(a.s) u FROM (" + source + ") a JOIN t b ON (id)";
                final String strJoin = "SELECT a.id, b.k, a.s, length(a.s) l, upper(a.s) u FROM (" + strSource + ") a JOIN t b ON (id)";
                TestUtils.assertContains(operations(compiler, context, join), "Hash Join | | " + WORKERS + " |");
                assertMatchesNonSymbol(compiler, context, strJoin + " ORDER BY a.id", join + " ORDER BY a.id");
                assertMatchesNonSymbol(compiler, context,
                        "SELECT a.id, b.id bid FROM (" + strSource + ") a JOIN u b ON b.v = a.s WHERE b.id < 50 ORDER BY a.id, bid",
                        "SELECT a.id, b.id bid FROM (" + source + ") a JOIN u b ON b.v = a.s WHERE b.id < 50 ORDER BY a.id, bid");
                assertMatchesNonSymbol(compiler, context,
                        "SELECT s, count() c, sum(id) i FROM (" + strSource + ") GROUP BY s",
                        "SELECT s, count() c, sum(id) i FROM (" + source + ") GROUP BY s");
            }
        });
    }

    @Test
    public void testFiltersRunInDrivers() throws Exception {
        assertPlansOfVarchar(
                "SELECT count() FROM t WHERE length(#) = 4",
                "SELECT id, # s FROM t WHERE # IN ('k17', 'k18', '')",
                "SELECT id, s FROM (SELECT id, # s FROM t) WHERE s = 'k17' OR s IS NULL OR s LIKE 'k99%'"
        );
    }

    @Test
    public void testGroupByRunsInDrivers() throws Exception {
        assertPlansOfVarchar(
                "SELECT s, sum(px) p, count() c FROM (SELECT # s, px FROM t) GROUP BY s",
                "SELECT # s, sum(id) p FROM t",
                "SELECT s, k, sum(id) p FROM (SELECT # s, k, id FROM t) GROUP BY s, k",
                "SELECT s, first(px) p, last(px) q FROM (SELECT # s, px FROM t) GROUP BY s HAVING count() > 1 ORDER BY s",
                "SELECT c, count() n FROM (SELECT s, count() c FROM (SELECT # s FROM t) GROUP BY s) GROUP BY c ORDER BY c"
        );
    }

    @Test
    public void testInsertsReadTheTextsOfKeys() throws Exception {
        runParallel((engine, compiler, context) -> {
            createTables(engine, context);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                engine.execute("CREATE TABLE copy_BATCH AS (SELECT id, v::SYMBOL s, ts FROM t) TIMESTAMP(ts) PARTITION BY HOUR", context);
                engine.execute("INSERT INTO copy_BATCH SELECT id, upper(v)::SYMBOL, ts + 100_000_000_000L FROM t", context);
                final StringSink expected = new StringSink();
                expected.put("id\ts\tts\n");
                for (int x = 1; x <= 40_000; x++) {
                    expected.put(x).put(":INT\t").put(text(x)).put(":SYMBOL\t");
                    MicrosFormatUtils.appendDateTimeUSec(expected, DAY0_TS + (x - 1L) * 1_000_000L);
                    expected.put(":TIMESTAMP\n");
                }
                for (int x = 1; x <= 40_000; x++) {
                    expected.put(x).put(":INT\t").put(upperText(x)).put(":SYMBOL\t");
                    MicrosFormatUtils.appendDateTimeUSec(expected, DAY0_TS + (x - 1L) * 1_000_000L + 100_000_000_000L);
                    expected.put(":TIMESTAMP\n");
                }
                TestUtils.assertEquals(expected.toString(), print(compiler, context, "copy_BATCH"));
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testJoinsRunInDrivers() throws Exception {
        assertPlansOfVarchar(
                "SELECT a.id, b.id bid, a.s, b.s bs FROM (SELECT id, # s FROM u) a JOIN (SELECT id, # s FROM u) b ON (s) WHERE a.id < 200 AND b.id < 2_000",
                "SELECT a.id, b.id bid FROM (SELECT id, # s FROM t) a JOIN (SELECT id + 7 id, # s FROM u) b ON (id) WHERE a.s != b.s",
                "SELECT a.id, b.id bid FROM (SELECT id, # s FROM t WHERE id < 500) a LEFT JOIN u b ON b.v = a.s",
                "SELECT a.id, b.id bid, a.s FROM (SELECT id, # s, ts FROM t) a ASOF JOIN u b ON b.v = a.s"
        );
        runParallel((engine, compiler, context) -> {
            createTables(engine, context);
            for (String sql : new String[]{
                    "SELECT t.id, min(#) a, max(#) b, first(#) c, last(#) d, count(#) e FROM t WINDOW JOIN u ON (k) RANGE BETWEEN 20 SECONDS PRECEDING AND 20 SECONDS FOLLOWING",
                    "SELECT t.id, sum(length(#)) a FROM t WINDOW JOIN u ON (k) RANGE BETWEEN 20 SECONDS PRECEDING AND 20 SECONDS FOLLOWING",
                    "SELECT h.offset / 1_000_000 o, min(#) a, last(#) b, count_distinct(#) c FROM t HORIZON JOIN u ON (k) LIST (-2s, 0s, 3s) AS h ORDER BY o"
            }) {
                assertMatchesNonSymbol(compiler, context, sql.replace("#", "u.v::STRING"), sql.replace("#", "u.v::SYMBOL"));
                assertMatchesNonSymbol(compiler, context, sql.replace("#", "upper(u.v)"), sql.replace("#", "upper(u.v)::SYMBOL"));
            }
        });
    }

    @Test
    public void testMemoryLimitFailsTheQueryAlone() throws Exception {
        runParallel((engine, compiler, context) -> {
            createTables(engine, context);
            final String sql = "SELECT s, count() c FROM (SELECT v::SYMBOL s FROM t) GROUP BY s ORDER BY s";
            final String expected = expectedGroupByV();
            withQueryEngine(QueryEngine.BATCH, context, () -> {
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (long limit : new long[]{1_024, 64 * 1_024, 512 * 1_024}) {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            while (cursor.hasNext()) {
                                Assert.assertNotNull(cursor.getRecord());
                            }
                            Assert.fail("expected the memory limit");
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isOutOfMemory());
                            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                        }
                        Assert.assertNull(context.getMemoryTracker());
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        TestUtils.assertEquals(expected, print(factory, context));
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            });
        });
    }

    @Test
    public void testNewRowsBringNewTexts() throws Exception {
        // a compiled query reads the texts of each execution alone, first those of no row
        runParallel((engine, compiler, context) -> {
            createTables(engine, context);
            engine.execute("CREATE TABLE e AS (SELECT v, s, ts FROM t WHERE id < 0) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String sql = "SELECT s, count() c FROM (SELECT v::SYMBOL s FROM e UNION ALL SELECT s::SYMBOL FROM e) GROUP BY s ORDER BY s";
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final Map<String, Long> counts = new HashMap<>();
            long nullCount = 0;
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                TestUtils.assertEquals("s\tc\n", print(factory, context).replaceAll(":[A-Z]+", ""));
                final String[] inserts = {
                        "SELECT v, s, ts FROM t",
                        "SELECT 'new' || x, 'new' || x, timestamp_sequence('2024-02-01', 1_000) FROM long_sequence(20_000)",
                        "SELECT 'new' || -x, 'k1', timestamp_sequence('2024-03-01', 1_000) FROM long_sequence(3_000)"
                };
                for (int step = 0; step < inserts.length; step++) {
                    engine.execute("INSERT INTO e " + inserts[step], context);
                    if (step == 0) {
                        for (int x = 1; x <= 40_000; x++) {
                            final String val = text(x);
                            if (val == null) {
                                nullCount += 2;
                            } else {
                                counts.merge(val, 2L, Long::sum);
                            }
                        }
                    } else if (step == 1) {
                        for (int x = 1; x <= 20_000; x++) {
                            counts.merge("new" + x, 2L, Long::sum);
                        }
                    } else {
                        for (int x = 1; x <= 3_000; x++) {
                            counts.merge("new" + (-x), 1L, Long::sum);
                            counts.merge("k1", 1L, Long::sum);
                        }
                    }
                    TestUtils.assertEquals(formatSymbolCounts(nullCount, counts), print(factory, context));
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParquetPartitions() throws Exception {
        runParallel((engine, compiler, context) -> {
            createTables(engine, context);
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T06'", context);
            for (String sql : new String[]{
                    "SELECT s, sum(id) p FROM (SELECT # s, id FROM t) GROUP BY s ORDER BY s",
                    "SELECT id, # s FROM t UNION ALL SELECT id, # FROM u",
            }) {
                assertPlanOfVarchar(compiler, context, sql);
            }
        });
    }

    @Test
    public void testProjectionRunsInDrivers() throws Exception {
        assertPlansOfVarchar(
                "SELECT id, # s FROM t",
                "SELECT id, # a, upper(#) b, #::STRING c, length(#) d, # || '!' e, # = 'k1' f FROM t",
                "SELECT id, # s FROM t WHERE id % 3 = 0 LIMIT 100",
                "SELECT id, # s FROM t LIMIT -100"
        );
        runParallel((engine, compiler, context) -> {
            createTables(engine, context);
            // every type casts to SYMBOL in the drivers, and functions of SYMBOLs may return one
            final String[] symbols = {
                    "id::SYMBOL", "px::SYMBOL", "ts::SYMBOL", "s::SYMBOL", "y::STRING::SYMBOL", "(id % 2 = 0)::SYMBOL", "upper(y)::SYMBOL",
                    "'constant'::SYMBOL", "NULL::SYMBOL", "CASE WHEN id % 3 = 0 THEN y ELSE v::SYMBOL END", "coalesce(v::SYMBOL, y)"
            };
            for (int i = 0; i < symbols.length; i++) {
                final String sql = "SELECT id, " + symbols[i] + " z FROM t";
                TestUtils.assertNotContains(operations(compiler, context, sql), "Projection");
                assertBatchExact(compiler, context, sql, expectedProjectionSymbol(i));
            }
        });
    }

    @Test
    public void testSampleByAndLatestOnRunInDrivers() throws Exception {
        assertPlansOfVarchar(
                "SELECT ts, s, sum(id) p FROM (SELECT ts, # s, id FROM t) TIMESTAMP(ts) SAMPLE BY 1h",
                "SELECT ts, s, sum(px) p FROM (SELECT ts, # s, px FROM t) SAMPLE BY 1h ORDER BY ts, s",
                "SELECT id, s FROM (SELECT id, # s, ts FROM t) TIMESTAMP(ts) LATEST ON ts PARTITION BY s"
        );
    }

    @Test
    public void testSetOperationsRunInDrivers() throws Exception {
        assertPlansOfVarchar(
                "SELECT id, # s FROM t UNION ALL SELECT id, # FROM u",
                "SELECT id, ts, # s FROM t UNION ALL SELECT id, ts, # FROM u ORDER BY ts",
                "SELECT # s FROM t UNION SELECT # FROM u",
                "SELECT # s FROM t EXCEPT SELECT # FROM u",
                "SELECT # s FROM u INTERSECT SELECT # FROM t",
                "SELECT s, count() c FROM (SELECT # s FROM t UNION ALL SELECT # FROM u) GROUP BY s",
                "SELECT s, count() c FROM (SELECT # s FROM t UNION SELECT # FROM u) GROUP BY s"
        );
    }

    @Test
    public void testSetOperationsShareDictionariesAcrossChains() throws Exception {
        // the branches bring SYMBOLs of two tables and of two casts, and texts that they share, that one alone has, and
        // that a cast repeats
        runParallel((engine, compiler, context) -> {
            createTables(engine, context);
            final String[][] pairs = {
                    {
                            "SELECT y FROM t UNION ALL SELECT y FROM u UNION ALL SELECT v::SYMBOL FROM u UNION ALL SELECT 'k1'::SYMBOL FROM u",
                            "SELECT y::STRING y FROM t UNION ALL SELECT y::STRING FROM u UNION ALL SELECT v::STRING FROM u UNION ALL SELECT 'k1'::STRING FROM u"
                    },
                    {
                            "SELECT y FROM t UNION SELECT y FROM u UNION SELECT v::SYMBOL FROM u UNION ALL SELECT s::SYMBOL FROM u",
                            "SELECT y::STRING y FROM t UNION SELECT y::STRING FROM u UNION SELECT v::STRING FROM u UNION ALL SELECT s FROM u"
                    },
                    {
                            "SELECT y FROM t UNION ALL (SELECT y FROM u UNION SELECT v::SYMBOL FROM u)",
                            "SELECT y::STRING y FROM t UNION ALL (SELECT y::STRING FROM u UNION SELECT v::STRING FROM u)"
                    },
                    {
                            "SELECT y FROM t UNION ALL SELECT v FROM u",
                            "SELECT y::STRING y FROM t UNION ALL SELECT v::STRING FROM u"
                    },
                    {
                            "SELECT y a, v::SYMBOL b FROM t UNION SELECT v::SYMBOL, y FROM u",
                            "SELECT y::STRING a, v::STRING b FROM t UNION SELECT v::STRING, y::STRING FROM u"
                    },
                    {
                            "SELECT y, y z FROM t UNION SELECT y, v::SYMBOL FROM u",
                            "SELECT y::STRING y, y::STRING z FROM t UNION SELECT y::STRING, v::STRING FROM u"
                    },
                    {
                            "SELECT y, id FROM t UNION ALL SELECT y, id::LONG FROM u",
                            "SELECT y::STRING y, id FROM t UNION ALL SELECT y::STRING, id::LONG FROM u"
                    },
                    {
                            "SELECT y FROM (SELECT y FROM t UNION ALL SELECT y FROM u) WHERE y = 'y3' OR y IS NULL",
                            "SELECT y FROM (SELECT y::STRING y FROM t UNION ALL SELECT y::STRING FROM u) WHERE y = 'y3' OR y IS NULL"
                    },
                    {
                            "SELECT a.y, b.id FROM (SELECT y FROM t UNION SELECT y FROM u) a JOIN u b ON (y)",
                            "SELECT a.y, b.id FROM (SELECT y::STRING y FROM t UNION SELECT y::STRING FROM u) a JOIN (SELECT y::STRING y, id FROM u) b ON (y)"
                    },
                    {
                            "SELECT count() FROM (SELECT y a, v::SYMBOL b FROM t UNION ALL SELECT y, y FROM u) WHERE a = b",
                            "SELECT count() FROM (SELECT y::STRING a, v::STRING b FROM t UNION ALL SELECT y::STRING, y::STRING FROM u) WHERE a = b"
                    },
                    {
                            "SELECT y FROM t EXCEPT SELECT v::SYMBOL FROM u",
                            "SELECT y::STRING y FROM t EXCEPT SELECT v::STRING FROM u"
                    },
                    {
                            "SELECT y FROM t UNION SELECT y FROM u EXCEPT SELECT 'y3'::SYMBOL FROM u",
                            "SELECT y::STRING y FROM t UNION SELECT y::STRING FROM u EXCEPT SELECT 'y3'::STRING FROM u"
                    },
                    {
                            "SELECT y FROM (SELECT y FROM t UNION ALL SELECT y FROM u) ORDER BY y LIMIT 50",
                            "SELECT y FROM (SELECT y::STRING y FROM t UNION ALL SELECT y::STRING FROM u) ORDER BY y LIMIT 50"
                    }
            };
            for (String[] pair : pairs) {
                assertMatchesNonSymbol(compiler, context, pair[1], pair[0]);
            }
            // Independent exact assertions for representative set-operation queries.
            assertBatchExact(compiler, context, pairs[9][0], "count\n9279:LONG\n");
            final StringSink fiftyNulls = new StringSink();
            fiftyNulls.put("y\n");
            for (int i = 0; i < 50; i++) {
                fiftyNulls.put(":SYMBOL\n");
            }
            assertBatchExact(compiler, context, pairs[12][0], fiftyNulls.toString());
            // the GROUP BY of a UNION compares keys, not texts, where the next operation of the chain goes on with its rows
            TestUtils.assertNotContains(explain(compiler, context, "SELECT y FROM t UNION SELECT y FROM u UNION ALL SELECT v::SYMBOL FROM u"), "::STRING");
            TestUtils.assertNotContains(explain(compiler, context, "SELECT y FROM t UNION ALL (SELECT y FROM u UNION SELECT v::SYMBOL FROM u)"), "::STRING");
            // GROUP BY over UNION ALL of scans aggregates in the drivers of the scans, as over a VARCHAR
            final String sql = "SELECT $, count() c, sum(id) i FROM (SELECT $, id FROM t UNION ALL SELECT $, id FROM u UNION ALL SELECT $, id FROM t WHERE id > 9) GROUP BY $";
            Assert.assertEquals(operations(compiler, context, sql.replace("$", "v")), operations(compiler, context, sql.replace("$", "y")));
            assertMatchesNonSymbol(compiler, context,
                    "SELECT y, count() c, sum(id) i FROM (SELECT y::STRING y, id FROM t UNION ALL SELECT y::STRING, id FROM u UNION ALL SELECT y::STRING, id FROM t WHERE id > 9) GROUP BY y",
                    sql.replace("$", "y"));
        });
    }

    @Test
    public void testSortReadsTheTextsOfKeys() throws Exception {
        assertPlansOfVarchar(
                "SELECT id, s FROM (SELECT id, # s FROM t) ORDER BY s, id",
                "SELECT id, s FROM (SELECT id, # s FROM t) ORDER BY s DESC, id LIMIT 100"
        );
    }

    @Test
    public void testSubqueryOfSymbolsKeepsItsValues() throws Exception {
        // IN over a sub-query stays an expression of a SYMBOL, a column of a table included, and joins for a VARCHAR
        runParallel((engine, compiler, context) -> {
            createTables(engine, context);
            final Set<String> uSmall = new HashSet<>();
            for (int x = 1; x < 50; x++) {
                uSmall.add(text(x));
            }
            final StringSink expectedIn = new StringSink();
            expectedIn.put("id\ts\n");
            final StringSink expectedNotIn = new StringSink();
            expectedNotIn.put("id\ts\n");
            for (int x = 1; x <= 40_000; x++) {
                final String val = text(x);
                if (uSmall.contains(val)) {
                    expectedIn.put(x).put(":INT\t").put(val).put(":SYMBOL\n");
                }
                if (val != null) {
                    expectedNotIn.put(x).put(":INT\t").put(val).put(":SYMBOL\n");
                }
            }
            assertBatchExact(compiler, context,
                    "SELECT id, s FROM (SELECT id, v::SYMBOL s FROM t) WHERE s IN (SELECT v::SYMBOL FROM u WHERE id < 50)",
                    expectedIn.toString());
            assertBatchExact(compiler, context,
                    "SELECT id, s FROM (SELECT id, v::SYMBOL s FROM t) WHERE s NOT IN (SELECT y FROM u)",
                    expectedNotIn.toString());
        });
    }

    @Test
    public void testWindowsRunInDrivers() throws Exception {
        assertPlansOfVarchar(
                "SELECT id, s, row_number() OVER (PARTITION BY s ORDER BY id) r FROM (SELECT id, # s FROM t)",
                "SELECT id, s, sum(px) OVER (PARTITION BY s ORDER BY ts) r FROM (SELECT id, # s, px, ts FROM t)",
                "SELECT id, s, count() OVER (PARTITION BY s) c FROM (SELECT id, # s FROM t)"
        );
    }

    /**
     * Asserts that batch returns {@code expected} (with types) in two executions of {@code sql}.
     */
    private static void assertBatchExact(SqlCompiler compiler, SqlExecutionContext context, String sql, String expected) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        try {
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int i = 0; i < 2; i++) {
                    TestUtils.assertEquals(sql, expected, print(factory, context));
                }
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * Asserts that {@code symbolSql} returns the same values as {@code nonSymbolSql} on the batch engine (in order if
     * {@code symbolSql} asks for one), across two executions of the compiled factory.
     */
    private static void assertMatchesNonSymbol(SqlCompiler compiler, SqlExecutionContext context, String nonSymbolSql, String symbolSql) throws SqlException {
        final boolean isJoined = symbolSql.contains(" JOIN ") && !symbolSql.contains("ASOF JOIN");
        final boolean isOrdered = symbolSql.contains("ORDER BY") || !isJoined && !symbolSql.contains("DISTINCT") && !symbolSql.contains("GROUP BY") && !symbolSql.contains("SAMPLE BY") && !symbolSql.contains("sum(")
                && !symbolSql.matches(".* (UNION|EXCEPT|INTERSECT) SELECT .*");
        final QueryEngine previousEngine = context.getQueryEngine();
        try {
            context.setQueryEngine(QueryEngine.BATCH);
            final String expected;
            final int[] baselineTypes;
            try (RecordCursorFactory baselineFactory = compiler.compile(nonSymbolSql, context).getRecordCursorFactory()) {
                final RecordMetadata baseMeta = baselineFactory.getMetadata();
                baselineTypes = new int[baseMeta.getColumnCount()];
                for (int c = 0; c < baselineTypes.length; c++) {
                    baselineTypes[c] = baseMeta.getColumnType(c);
                }
                expected = printValues(baselineFactory, context);
            }
            try (RecordCursorFactory factory = compiler.compile(symbolSql, context).getRecordCursorFactory()) {
                final RecordMetadata meta = factory.getMetadata();
                Assert.assertEquals(symbolSql, baselineTypes.length, meta.getColumnCount());
                for (int c = 0; c < baselineTypes.length; c++) {
                    final int symType = meta.getColumnType(c);
                    final int baseType = baselineTypes[c];
                    if (symType != baseType) {
                        Assert.assertTrue(symbolSql + " col " + c + ": expected text/symbol type match, got "
                                        + ColumnType.nameOf(baseType) + " vs " + ColumnType.nameOf(symType),
                                isTextType(symType) && isTextType(baseType));
                    }
                }
                for (int i = 0; i < 2; i++) {
                    final String actual = printValues(factory, context);
                    TestUtils.assertEquals(symbolSql, isOrdered ? expected : sorted(expected), isOrdered ? actual : sorted(actual));
                }
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static boolean isTextType(int columnType) {
        return ColumnType.isSymbol(columnType) || columnType == ColumnType.STRING || columnType == ColumnType.VARCHAR;
    }

    private static void assertPlanOfVarchar(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        for (String column : new String[]{"v", "upper(v)"}) {
            final String query = sql.replace("#", column + "::SYMBOL");
            final String plan = operations(compiler, context, sql.replace("#", column.equals("v") ? "lower(v)" : column));
            TestUtils.assertContains(plan, "| " + WORKERS + " |");
            Assert.assertEquals(query, plan, operations(compiler, context, query));
            // Use ::STRING (same UTF-16 semantics as SYMBOL for length/upper/ordering), except ASOF ON b.v = a.s where VARCHAR = VARCHAR.
            final String baselineExpr = sql.contains("ASOF JOIN") ? column : (column.equals("v") ? "v::STRING" : column);
            assertMatchesNonSymbol(compiler, context, sql.replace("#", baselineExpr), query);
        }
    }

    private static String expectedConcatGroupBy(@Nullable String suffix) {
        final String sfx = suffix == null ? "" : suffix;
        final TreeMap<String, long[]> groups = new TreeMap<>();
        for (int x = 1; x <= 40_000; x++) {
            final String val = text(x);
            final String key = (val == null ? "" : val) + sfx;
            final long firstRow = x;
            final long[] stat = groups.computeIfAbsent(key, k -> new long[]{0L, firstRow});
            stat[0]++;
        }
        final StringSink sink = new StringSink();
        sink.put("s\tc\ti\n");
        for (Map.Entry<String, long[]> entry : groups.entrySet()) {
            final long[] stat = entry.getValue();
            sink.put(entry.getKey()).put(":SYMBOL\t").put(stat[0]).put(":LONG\t").put(stat[1]).put(":INT\n");
        }
        return sink.toString();
    }

    private static String expectedFirstLastByK() {
        final String[] first = new String[7];
        final String[] last = new String[7];
        final String[] firstNotNull = new String[7];
        final String[] lastNotNull = new String[7];
        final boolean[] hasFirst = new boolean[7];
        for (int x = 1; x <= 40_000; x++) {
            final int k = x % 7;
            final String val = text(x);
            if (!hasFirst[k]) {
                hasFirst[k] = true;
                first[k] = val;
            }
            last[k] = val;
            if (val != null) {
                if (firstNotNull[k] == null) {
                    firstNotNull[k] = val;
                }
                lastNotNull[k] = val;
            }
        }
        final StringSink sink = new StringSink();
        sink.put("k\ta\tb\tc\td\n");
        for (int k = 0; k < 7; k++) {
            sink.put(k).put(":INT\t")
                    .put(first[k]).put(":SYMBOL\t")
                    .put(last[k]).put(":SYMBOL\t")
                    .put(firstNotNull[k]).put(":SYMBOL\t")
                    .put(lastNotNull[k]).put(":SYMBOL\n");
        }
        return sink.toString();
    }

    private static String expectedGroupByV() {
        final Map<String, Long> counts = new HashMap<>();
        long nullCount = 0;
        for (int x = 1; x <= 40_000; x++) {
            final String val = text(x);
            if (val == null) {
                nullCount++;
            } else {
                counts.merge(val, 1L, Long::sum);
            }
        }
        return formatSymbolCounts(nullCount, counts);
    }

    private static String expectedProjectionSymbol(int exprIdx) {
        final StringSink sink = new StringSink();
        sink.put("id\tz\n");
        for (int x = 1; x <= 40_000; x++) {
            sink.put(x).put(":INT\t");
            switch (exprIdx) {
                case 0 -> sink.put(x);
                case 1 -> sink.put((double) (x % 9));
                case 2 -> sink.put(DAY0_TS + (x - 1L) * 1_000_000L);
                case 3 -> sink.put(text(x));
                case 4 -> sink.put(yOfT(x));
                case 5 -> sink.put(x % 2 == 0);
                case 6 -> {
                    final String y = yOfT(x);
                    if (y != null) {
                        Chars.toUpperCase(y, sink);
                    }
                }
                case 7 -> sink.put("constant");
                case 8 -> {
                }
                case 9 -> sink.put(x % 3 == 0 ? yOfT(x) : text(x));
                case 10 -> {
                    final String v = text(x);
                    sink.put(v != null ? v : yOfT(x));
                }
                default -> throw new AssertionError("unexpected expr index: " + exprIdx);
            }
            // CASE (exprIdx 9) and coalesce (exprIdx 10) over SYMBOL expressions widen to STRING.
            sink.put(exprIdx >= 9 ? ":STRING\n" : ":SYMBOL\n");
        }
        return sink.toString();
    }

    private static String formatSymbolCounts(long nullCount, Map<String, Long> counts) {
        final TreeMap<String, Long> ordered = new TreeMap<>(counts);
        final StringSink sink = new StringSink();
        sink.put("s\tc\n");
        if (nullCount > 0) {
            sink.put(":SYMBOL\t").put(nullCount).put(":LONG\n");
        }
        for (Map.Entry<String, Long> entry : ordered.entrySet()) {
            sink.put(entry.getKey()).put(":SYMBOL\t").put(entry.getValue()).put(":LONG\n");
        }
        return sink.toString();
    }

    private static String rpadXyz(int len) {
        final StringBuilder sb = new StringBuilder(len);
        final String pat = "xyz";
        for (int i = 0; i < len; i++) {
            sb.append(pat.charAt(i % 3));
        }
        return sb.toString();
    }

    private static @Nullable String text(int x) {
        return switch (x % 11) {
            case 0 -> null;
            case 1 -> "";
            case 2 -> "\u00e9\u4e2d";
            case 3 -> "\ud83d\ude00" + (x % 7);
            case 4 -> rpadXyz(3_000 + (x % 5));
            default -> "k" + (x % 9_973);
        };
    }

    private static @Nullable String upperText(int x) {
        final String val = text(x);
        if (val == null) {
            return null;
        }
        final StringSink sink = new StringSink();
        Chars.toUpperCase(val, sink);
        return sink.toString();
    }

    private static @Nullable String yOfT(int x) {
        return x % 13 == 0 ? null : "y" + (x % 1_000);
    }

    private static void assertPlansOfVarchar(String... queries) throws Exception {
        runParallel((engine, compiler, context) -> {
            createTables(engine, context);
            for (String sql : queries) {
                assertPlanOfVarchar(compiler, context, sql);
            }
        });
    }

    private static void createTables(CairoEngine engine, SqlExecutionContext context) throws SqlException {
        for (String table : new String[]{"t", "u"}) {
            final boolean isLarge = table.equals("t");
            engine.execute("DROP TABLE IF EXISTS " + table, context);
            engine.execute("CREATE TABLE " + table + " AS (SELECT x::INT id, (x % 7)::INT k, (" + TEXT + ")::VARCHAR v, (" + TEXT + ")::STRING s,"
                    + " (CASE WHEN x % 13 = 0 THEN NULL ELSE 'y' || (x % " + (isLarge ? 1_000 : 1_100) + ") END)::SYMBOL y, (x % 9)::DOUBLE px,"
                    + " timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(" + (isLarge ? 40_000 : 9_000) + ")) TIMESTAMP(ts) PARTITION BY HOUR", context);
        }
    }

    private static String explain(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            return print(compiler, context, "EXPLAIN " + sql);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * The operations of the plan of batch, with their tables and workers, and the reasons for one worker. Leaves out the
     * projections of the drivers, as the branches of a UNION have one more for the keys of their SYMBOLs.
     */
    private static String operations(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final StringBuilder operations = new StringBuilder();
        for (String line : explain(compiler, context, sql).split("\n")) {
            if (line.startsWith("|") && !line.matches(".*Projection .* " + WORKERS + " \\|.*")) {
                // without the number of the operation, optional segment column, and the branches of the tree
                operations.append(line.replaceAll("^\\|[^|]*\\|(?:\\s*(?:Seg|S\\d+)\\s*\\|)?[^A-Z]*", "| ").replaceAll(" +", " ")).append('\n');
            } else if (line.contains("runs on one driver")) {
                operations.append(line.replaceAll(".*(runs on one driver)", "$1")).append('\n');
            }
        }
        return operations.toString();
    }

    private static String print(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink, true, true);
        }
        return sink.toString();
    }

    private static String print(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            return print(factory, context);
        }
    }

    private static String printValues(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink, true, false);
        }
        return sink.toString();
    }

    private static void runParallel(CustomisableRunnable runnable) throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(new TestWorkerPool("shared-dictionary", WORKERS, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST), runnable, configuration, LOG));
    }

    private static String sorted(String rows) {
        final String[] lines = rows.split("\n");
        Arrays.sort(lines);
        return String.join("\n", lines);
    }
}
