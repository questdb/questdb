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
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.stream.Stream;

import static io.questdb.cairo.TableUtils.PARQUET_PARTITION_NAME;

/**
 * Filters that the batch engine tests on the dictionaries of Parquet columns: each query matches the batch engine
 * with dictionary filtering declined and independently verified results.
 */
public class ParquetDictionaryFilterTest extends AbstractCairoTest {
    private static final String ERROR = "error: ";
    private static final int MEMORY_FLOOR_STEP = 16 * 1024;
    private static final int ROWS = 30_000;
    private static final int ROW_GROUP_ROWS = 10_000;
    private static final String TEXT_VALUES = "CASE x % 10 WHEN 0 THEN NULL WHEN 1 THEN '' WHEN 2 THEN 'ünï' WHEN 3 THEN 'a' WHEN 4 THEN '𝄞' "
            + "ELSE 'a value past the inline part ' || (x % 10) END";
    // a type, its values in the row x of a table, a NULL among them where the type has one, and filters over them
    private static final String[][] TYPES = {
            {"BYTE", "(x % 10 - 5)::BYTE", "v = -5", "v > 2", "v IN (1, 2, 3)"},
            {"SHORT", "((x % 10 - 5) * 6_000)::SHORT", "v = -30_000", "v < 0", "v IN (0, 6_000)"},
            {"CHAR", "CASE WHEN x % 10 = 0 THEN NULL ELSE rnd_char() END", "v = 'C'", "v IS NULL", "v IN ('B', 'D')"},
            {"INT", "CASE WHEN x % 10 = 0 THEN NULL WHEN x % 10 = 1 THEN 2_147_483_647 WHEN x % 10 = 2 THEN -2_147_483_647 ELSE (x % 10)::INT END",
                    "v = 2_147_483_647", "v IS NULL", "v IS NOT NULL", "v < 5", "v = -2_147_483_647 OR v IS NULL", "v + 1 > 5"},
            {"LONG", "CASE WHEN x % 10 = 0 THEN NULL WHEN x % 10 = 1 THEN 9_223_372_036_854_775_807 ELSE x % 10 END",
                    "v = 9_223_372_036_854_775_807", "v IS NULL", "v < 5", "v IN (3, 4)"},
            {"FLOAT", "CASE WHEN x % 10 = 0 THEN NULL WHEN x % 10 = 1 THEN -0.0::FLOAT ELSE (x % 10 * 0.5)::FLOAT END", "v = 0", "v IS NULL", "v > 2.5"},
            {"DOUBLE", "CASE WHEN x % 10 = 0 THEN NULL WHEN x % 10 = 1 THEN -0.0 WHEN x % 10 = 2 THEN 4.9e-324 ELSE x % 10 * 0.1 END",
                    "v = 0", "v IS NULL", "v > 0.5", "v >= 0.05 AND v < 0.35"},
            {"DATE", "CASE WHEN x % 10 = 0 THEN NULL ELSE ((x % 10 - 5) * 86_400_000)::DATE END", "v < '1970-01-01'", "v IS NULL", "v = '1970-01-02'"},
            {"TIMESTAMP", "CASE WHEN x % 10 = 0 THEN NULL ELSE ((x % 10 - 5) * 86_400_000_000)::TIMESTAMP END",
                    "v < '1970-01-01'", "v IS NULL", "v IN '1970-01-02'"},
            {"TIMESTAMP_NS", "CASE WHEN x % 10 = 0 THEN NULL ELSE ((x % 10 - 5) * 86_400_000_000)::TIMESTAMP::TIMESTAMP_NS END",
                    "v < '1970-01-01'", "v IS NULL", "v = '1970-01-02'"},
            {"UUID", "CASE WHEN x % 10 = 0 THEN NULL ELSE to_uuid(x % 10, 1) END", "v = to_uuid(3, 1)", "v IS NULL", "v <> to_uuid(3, 1)"},
            {"LONG256", "CASE WHEN x % 10 = 0 THEN NULL ELSE to_long256(x % 10, 0, 0, 1) END", "v = to_long256(3, 0, 0, 1)", "v IS NULL"},
            {"IPv4", "CASE WHEN x % 10 = 0 THEN NULL WHEN x % 10 = 1 THEN '255.0.0.1' ELSE '1.1.1.' || (x % 10) END::IPv4",
                    "v = '1.1.1.3'", "v IS NULL", "v > '1.1.1.7'"},
            {"GEOHASH(5b)", "CASE WHEN x % 10 = 0 THEN NULL ELSE (x % 10)::GEOHASH(5b) END", "v = 3::GEOHASH(5b)", "v IS NULL"},
            {"GEOHASH(3c)", "CASE WHEN x % 10 = 0 THEN NULL ELSE (x % 10)::GEOHASH(3c) END", "v = 3::GEOHASH(3c)", "v IS NULL"},
            {"GEOHASH(6c)", "CASE WHEN x % 10 = 0 THEN NULL ELSE (x % 10)::GEOHASH(6c) END", "v = 3::GEOHASH(6c)", "v IS NULL"},
            {"GEOHASH(12c)", "CASE WHEN x % 10 = 0 THEN NULL ELSE (x % 10)::GEOHASH(12c) END", "v = 3::GEOHASH(12c)", "v IS NULL"},
            {"DECIMAL(2, 1)", "CASE WHEN x % 10 = 0 THEN NULL ELSE (x % 10 - 5)::DECIMAL(2, 1) END", "v = 3m", "v IS NULL", "v < 0m"},
            {"DECIMAL(4, 2)", "CASE WHEN x % 10 = 0 THEN NULL ELSE (x % 10 - 5)::DECIMAL(4, 2) END", "v = 3m", "v IS NULL", "v < 0m"},
            {"DECIMAL(9, 3)", "CASE WHEN x % 10 = 0 THEN NULL ELSE (x % 10 - 5)::DECIMAL(9, 3) END", "v = 3m", "v IS NULL", "v < 0m"},
            {"DECIMAL(18, 4)", "CASE WHEN x % 10 = 0 THEN NULL ELSE (x % 10 - 5)::DECIMAL(18, 4) END", "v = 3m", "v IS NULL", "v < 0m"},
            {"DECIMAL(38, 5)", "CASE WHEN x % 10 = 0 THEN NULL ELSE (x % 10 - 5)::DECIMAL(38, 5) END", "v = 3m", "v IS NULL", "v < 0m"},
            {"DECIMAL(76, 6)", "CASE WHEN x % 10 = 0 THEN NULL ELSE (x % 10 - 5)::DECIMAL(76, 6) END", "v = 3m", "v IS NULL", "v < 0m"},
            {"STRING", TEXT_VALUES, "v = ''", "v IS NULL", "v LIKE '%past%'", "v IN ('a', 'ünï')", "length(v) > 3"},
            {"VARCHAR", TEXT_VALUES + "::VARCHAR", "v = ''", "v IS NULL", "v LIKE '%past%'", "v IN ('a', 'ünï')", "length(v) > 3"},
    };

    @Before
    public void setUp() {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, ROW_GROUP_ROWS);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_024);
        super.setUp();
        inputRoot = root;
    }

    @Test
    public void testAlteredColumn() throws Exception {
        assertMemoryLeak(() -> {
            final String value = "CASE WHEN x % 10 = 0 THEN NULL ELSE (x % 10)::INT END";
            // the decode widens the values, and those of the dictionary
            createParquet("widened", "INT", value);
            execute("ALTER TABLE widened ALTER COLUMN v TYPE LONG");
            assertFilter("widened", "v = 3", 3);
            assertFilter("widened", "v IS NULL", 3);
            TestUtils.assertEquals("n\ts\n3000\t44994000\n", print("SELECT count() n, sum(x) s FROM widened WHERE v = 3", QueryEngine.BATCH));
            TestUtils.assertEquals("n\ts\n3001\t45014999\n", print("SELECT count() n, sum(x) s FROM widened WHERE v IS NULL", QueryEngine.BATCH));
            // Java converts the decoded values, so the dictionary does not hold those of the filter
            createParquet("printed", "INT", value);
            execute("ALTER TABLE printed ALTER COLUMN v TYPE VARCHAR");
            createParquet("parsed", "VARCHAR", value + "::VARCHAR");
            execute("ALTER TABLE parsed ALTER COLUMN v TYPE INT");
            for (String[] converted : new String[][]{{"printed", "v LIKE '3%'"}, {"printed", "v IS NULL"}, {"parsed", "v = 3"}, {"parsed", "v IS NULL"}}) {
                assertFilter(converted[0], converted[1], 0);
                final String sql = "SELECT count() n, sum(x) s FROM " + converted[0] + " WHERE " + converted[1];
                assertDictionaryFilter(sql, "dictionary filter: " + converted[1]);
                final PlanAnalysis evidence = assertRows(sql);
                Assert.assertTrue(sql, evidence.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES) > 0);
                Assert.assertEquals(sql, 0, evidence.getMetric(PlanAnalysis.Metric.DICTIONARY_PAGES));
            }
        });
    }

    @Test
    public void testBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            createParquet("t", "INT", "CASE WHEN x % 10 = 0 THEN NULL ELSE (x % 10)::INT END");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            bindVariableService.clear();
            bindVariableService.setInt(0, 3);
            try (RecordCursorFactory factory = select("SELECT count() n, min(v) lo, max(v) hi FROM t WHERE v = $1")) {
                for (int value : new int[]{3, 4, 3, 77}) {
                    bindVariableService.setInt(0, value);
                    final String expected = value == 77 ? "0\tnull\tnull\n" : "3000\t" + value + "\t" + value + "\n";
                    TestUtils.assertEquals("n\tlo\thi\n" + expected, print(factory, sqlExecutionContext, null));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testCodecsAndPageVersions() throws Exception {
        assertMemoryLeak(() -> {
            int ordinal = 0;
            for (int version : new int[]{1, 2}) {
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_VERSION, version);
                for (String codec : new String[]{"UNCOMPRESSED", "SNAPPY", "GZIP(5)", "BROTLI(4)", "ZSTD(3)", "LZ4_RAW"}) {
                    final String table = "t" + ordinal++;
                    createRows(table, "VARCHAR PARQUET(RLE_DICTIONARY, " + codec + ")", TEXT_VALUES);
                    convert(table);
                    assertFilter(table, "v LIKE '%past%'", 3);
                    assertFilter(table, "v IS NULL AND x % 3 = 1", 0);
                }
            }
        });
    }

    @Test
    public void testColumnAddedAfterRows() throws Exception {
        assertMemoryLeak(() -> {
            createRows("t", "INT PARQUET(RLE_DICTIONARY)", "(x % 10)::INT");
            execute("ALTER TABLE t ADD COLUMN w INT");
            execute("ALTER TABLE t ALTER COLUMN w SET PARQUET(RLE_DICTIONARY)");
            execute("INSERT INTO t SELECT x, (x % 10)::INT, timestamp_sequence('1970-01-01T09', 1_000_000), (x % 5)::INT FROM long_sequence(5_000)");
            execute("INSERT INTO t SELECT x, (x % 10)::INT, timestamp_sequence('1970-01-02', 1_000_000), (x % 5)::INT FROM long_sequence(5_000)");
            execute("ALTER TABLE t ADD COLUMN absent INT");
            convert("t");
            assertFilter("t", "w = 3", 1);
            assertFilter("t", "w IS NULL", 1);
            assertFilter("t", "coalesce(w, 3) = 3 AND v = 3", 1);
            assertFilter("t", "absent IS NULL", 1);
            assertFilter("t", "absent = 1 AND v = 3", 0);
            // the files know nothing of a column that the table got after them, whose rows are all NULL
            execute("ALTER TABLE t ADD COLUMN later INT");
            execute("INSERT INTO t (x, ts, later) VALUES (-2, '1970-01-09T01', 1)");
            assertFilter("t", "later IS NULL AND v = 3", 1);
            assertFilter("t", "coalesce(later, 7) = 7 AND v = 3", 1);
            assertFilter("t", "later = 1", 1);
        });
    }

    @Test
    public void testColumnTypes() throws Exception {
        assertMemoryLeak(() -> {
            for (int i = 0; i < TYPES.length; i++) {
                final String[] type = TYPES[i];
                final String table = "t" + i;
                createParquet(table, type[0], type[1]);
                final String file = "read_parquet('" + partitionFile(table) + "')";
                for (int j = 2; j < type.length; j++) {
                    assertFilter(table, type[j], 1);
                    assertFilter(file, type[j], 1);
                }
                execute("DROP TABLE " + table);
            }
        });
    }

    @Test
    public void testDamagedPages() throws Exception {
        assertMemoryLeak(() -> {
            createParquet("t", "INT", "(x % 10)::INT");
            final String name = partitionFile("t");
            final Path file = Path.of(root, name);
            final byte[] intact = Files.readAllBytes(file);
            // the footer, whose length precedes the last 4 bytes, tells of pages that are none
            final byte[] damaged = intact.clone();
            final int footerBytes = ByteBuffer.wrap(intact).order(ByteOrder.LITTLE_ENDIAN).getInt(intact.length - 8);
            Arrays.fill(damaged, 4, intact.length - 8 - footerBytes, (byte) 0xFF);
            final String sql = "SELECT count() n, sum(x) s FROM read_parquet('" + name + "') WHERE v = 3";
            final String expected = "n\ts\n3000\t44994000\n";
            for (byte[] bytes : new byte[][]{damaged, intact, damaged, intact}) {
                Files.write(file, bytes);
                final String actual = print(sql, QueryEngine.BATCH);
                if (bytes == intact) {
                    TestUtils.assertEquals(expected, actual);
                } else {
                    TestUtils.assertContains(actual, "could not filter row group 0");
                }
            }
        });
    }

    @Test
    public void testExplain() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x LONG, v INT, s SYMBOL, c VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t SELECT x, (x % 10)::INT, 's' || (x % 3), 'c' || (x % 4), timestamp_sequence('1970-01-01', 1_000_000) FROM long_sequence(100)");
            // Fixed-width conjuncts split into Stage 1 ahead of variable-size VARCHAR c LIKE '%1' so Stage 1
            // filters on fixed columns before decoding VARCHAR; standalone VARCHAR LIKE still dictionary-filters.
            final String sql = "SELECT x, v, s, c FROM %s WHERE v = 3 AND x + v > 4 AND c LIKE '%%1' AND s = 's1' AND (x < 50 OR x > 60)";
            final String shown = "dictionary filter: v = 3 AND (x < 50 OR x > 60)";
            assertNoDictionaryFilter(String.format(sql, "t"));
            convert("t");
            assertDictionaryFilter(String.format(sql, "t"), shown);
            assertDictionaryFilter("SELECT x, c FROM t WHERE c LIKE '%1'", "dictionary filter: c LIKE '%1'");
            assertDictionaryFilter("SELECT count() FROM t WHERE v = 3", "dictionary filter: v = 3");
            assertDictionaryFilter("SELECT count() FROM t JOIN (SELECT 3 w) u ON t.v = u.w WHERE t.x < 50", "dictionary filter: t.x < 50");
            assertNoDictionaryFilter("SELECT count() FROM t WHERE s = 's1'");
            assertNoDictionaryFilter("SELECT count() FROM t WHERE x = v");
            assertNoDictionaryFilter("SELECT count() FROM t");
            // the rows that the conjuncts before it keep draw the random values, in their order and on one thread
            assertDictionaryFilter("SELECT count() FROM t WHERE v = 3 AND rnd_int(0, 9, 0) < 5", "dictionary filter: v = 3");
            assertNoDictionaryFilter("SELECT count() FROM t WHERE rnd_int(0, 9, 0) < 5 AND v = 3");
            assertDictionaryFilter("SELECT x FROM read_parquet('" + partitionFile("t") + "') WHERE v = 3 AND x + v > 4", "dictionary filter: v = 3");
        });
    }

    @Test
    public void testFailingEntries() throws Exception {
        assertMemoryLeak(() -> {
            // one row in 1_000 holds a text that is no number
            createParquet("t", "VARCHAR", "CASE WHEN x % 1_000 = 777 THEN 'bad' WHEN x % 10 = 0 THEN NULL ELSE (x % 10)::VARCHAR END");
            final String cast = "v::DECIMAL(4, 2) = 3m";
            // a row that the first conjunct lets through uses the entry
            Assert.assertTrue(assertFilter("t", cast, 0).contains(ERROR));
            Assert.assertTrue(assertFilter("t", "x % 2 = 1 AND " + cast, 0).contains(ERROR));
            Assert.assertTrue(assertFilter("t", cast + " AND x % 2 = 0", 0).contains(ERROR));
            // none does: a conjunct by row, one on a dictionary, and the LIMIT keep the rows out
            Assert.assertFalse(assertFilter("t", "x % 2 = 0 AND " + cast, 0).contains(ERROR));
            Assert.assertFalse(assertFilter("t", "v <> 'bad' AND " + cast, 3).contains(ERROR));
            Assert.assertFalse(assertFilter("t", "x < 777 AND " + cast, 0).contains(ERROR));
            // NULL, which no dictionary holds, fails for a row too, of a column with values or with none
            execute("ALTER TABLE t ADD COLUMN later VARCHAR");
            for (String column : new String[]{"v", "later"}) {
                final String absent = "coalesce(" + column + ", 'none')::DECIMAL(4, 2) = 3m";
                Assert.assertTrue(assertFilter("t", "x % 1_000 <> 777 AND " + absent, 0).contains(ERROR));
                Assert.assertFalse(assertFilter("t", column + " IS NOT NULL AND x % 1_000 <> 777 AND " + absent, 0).contains(ERROR));
            }
            // evaluating only the rows that LIMIT reads does not touch the bad row at x = 777
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final String limited = print("SELECT x, v FROM t WHERE " + cast + " LIMIT 50", (PlanAnalysis) null);
                final StringSink expectedLimited = new StringSink();
                expectedLimited.put("x\tv\n");
                for (int i = 0; i < 50; i++) {
                    expectedLimited.put(10 * i + 3).put("\t3\n");
                }
                TestUtils.assertEquals(expectedLimited, limited);
                TestUtils.assertEquals("n\ts\n3000\t44994000\n", print("SELECT count() n, sum(x) s FROM t WHERE v <> 'bad' AND " + cast, (PlanAnalysis) null));
                TestUtils.assertEquals("n\ts\n78\t30264\n", print("SELECT count() n, sum(x) s FROM t WHERE x < 777 AND " + cast, (PlanAnalysis) null));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            assertRows("SELECT x, CASE WHEN x % 1_000 <> 777 THEN v::DECIMAL(4, 2) END d FROM t WHERE v >= '3' LIMIT 5_000");
        });
    }

    @Test
    public void testJoinInputs() throws Exception {
        assertMemoryLeak(() -> {
            createParquet("t", "INT", "(x / 100 % 10)::INT");
            execute("CREATE TABLE u AS (SELECT x k, 'n' || x n, timestamp_sequence('1970-01-01', 7_000_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts)");
            for (String sql : new String[]{
                    // the drivers of the filtered scan probe the join, which reads some of its columns, or all
                    "SELECT count() n, sum(t.x) s FROM t LEFT JOIN u ON t.x = u.k WHERE t.v = 3",
                    "SELECT t.x, u.n FROM t LEFT JOIN u ON t.x = u.k WHERE t.v = 3 ORDER BY t.x",
                    "SELECT t.x, t.v, t.ts, u.n FROM t LEFT JOIN u ON t.x = u.k WHERE t.v IN (3, 4) AND t.x % 7 = 1 ORDER BY t.x",
                    "SELECT t.x, u.n FROM t JOIN u ON t.x = u.k AND t.v > u.k % 5 WHERE t.v = 3 ORDER BY t.x",
                    // the join reads the timestamps of its inputs, which none of its expressions names
                    "SELECT t.x, u.n FROM t ASOF JOIN u WHERE t.v = 3",
                    "SELECT t.x, u.n FROM t LT JOIN u WHERE t.v = 3 AND t.x > 20_000",
                    "SELECT t.x, u.n FROM (t WHERE v = 3) t SPLICE JOIN u",
                    // the filtered scan is the input that the others look up
                    "SELECT u.k, t.x FROM u LEFT JOIN (t WHERE v = 3) t ON t.x = u.k ORDER BY u.k",
                    "SELECT u.k, t.x FROM u ASOF JOIN (t WHERE v = 3) t",
                    "SELECT u.k, t.x FROM u LT JOIN (t WHERE v = 3 AND x % 7 = 1) t ON (u.k = t.x)",
                    "SELECT h.offset, u.k, t.x FROM u HORIZON JOIN (t WHERE v = 3) t LIST (0s, 1m) AS h"
            }) {
                TestUtils.assertContains(sql, plan(sql), "dictionary filter: ");
                Assert.assertTrue(sql, assertRows(sql).getMetric(PlanAnalysis.Metric.DICTIONARY_PAGES) > 0);
            }
        });
    }

    @Test
    public void testLateFilter() throws Exception {
        assertMemoryLeak(() -> {
            // few rows pass, so the filter reads its columns first; the dictionary drops many rows, some or none
            execute("CREATE TABLE t (x LONG, v INT PARQUET(RLE_DICTIONARY), y LONG, z VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t SELECT x, (x % 10)::INT, x * 7 % 1_000, 'a value past the inline part ' || x, timestamp_sequence('1970-01-01', 100_000)"
                    + " FROM long_sequence(200_000)");
            convert("t");
            for (String where : new String[]{"v = 3 AND y < 9", "v <> 3 AND y < 9", "v < 100 AND y < 9", "y < 9 AND v IN (3, 4) AND x > 1_000"}) {
                assertFilter("t", where, 0);
                assertRows("SELECT z, ts, x FROM t WHERE " + where + " ORDER BY ts DESC");
                assertRows("SELECT z, y FROM t WHERE " + where + " LIMIT -7");
            }
        });
    }

    @Test
    public void testMemoryFloor() throws Exception {
        // what the tests of dictionaries hold takes no query past the memory limit it runs under without them, or in the
        // legacy engine; the row groups and the pages have the sizes the server gives them
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_048_576);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT x, x % 100 few, 'a value past the inline part ' || (x % 5_000) text, timestamp_sequence('1970-01-01', 200_000) ts
                        FROM long_sequence(400_000)
                    ), CAST(text AS VARCHAR) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("ALTER TABLE t ALTER COLUMN few SET PARQUET(RLE_DICTIONARY)");
            execute("ALTER TABLE t ALTER COLUMN text SET PARQUET(RLE_DICTIONARY)");
            convert("t");
            // explicit reads hold the chunks of the row group they decode, F bytes, a quarter of the file at most. A decode of
            // the rows that the tests keep lists them, for as many bytes as the window has rows, and the windows take a share
            // of the limit: where the chunks raise it, the lists grow too, with the windows by up to 3 / 8 of the raise
            final long slack = configuration.getBatchReadMode().isExplicit() ? 8 * Files.size(Path.of(root, partitionFile("t"))) / 4 / 5 : 0;
            for (String sql : new String[]{
                    "SELECT x, few FROM t WHERE few < 90",
                    "SELECT x, few FROM t WHERE few < 70",
                    "SELECT x, few FROM t WHERE few = 9",
                    "SELECT x FROM t WHERE few < 90 AND x > 5",
                    "SELECT sum(x) FROM t WHERE few < 90",
                    "SELECT x, text FROM t WHERE text LIKE '%9%'",
                    "SELECT x FROM t WHERE text LIKE '%99%'",
                    "SELECT count() FROM t WHERE text LIKE '%9%'",
                    "SELECT x, text FROM t WHERE text LIKE 'a%'",
                    "SELECT x, few FROM t WHERE few < 90 AND text LIKE '%1%' AND x > 7",
                    // the rows that the first conjunct leaves lie in runs, and few of them decode their text
                    "SELECT x, text FROM t WHERE few < 30 AND x % 1_000 = 7"
            }) {
                TestUtils.assertContains(sql, plan(sql), "dictionary filter: ");
                final long floor = memoryFloor(sql);
                final long bound;
                engine.getBatchTestHooks().setDictionaryFiltersDeclined(true);
                try {
                    // Dictionary filtering on a 100k-row group may materialize a kept-row-id list (up to 800 KiB)
                    // alongside the active dictionary pages (5k distinct ~35-byte text entries plus aux/filter tables),
                    // staying well below a full row-group decode (~3.5+ MiB) while bounded independently of the legacy engine.
                    bound = Math.max(memoryFloor(sql), 2L << 20);
                } finally {
                    engine.getBatchTestHooks().setDictionaryFiltersDeclined(false);
                }
                Assert.assertTrue(sql + ": " + floor + " bytes, " + bound + " without dictionaries", floor <= bound + slack + MEMORY_FLOOR_STEP);
            }
        });
    }

    @Test
    public void testLargeDictionaryMemoryFloorStaysNearOneDictionary() throws Exception {
        // 4 row groups of 100k rows with a ~1.56 MB dictionary (12k distinct 126-byte strings).
        // With batched dictionary entry evaluation, immediate discard of filter-only dictionary pages,
        // QueryBudget admission before testing, and window narrowing under reserved pages, both 1 and 4
        // workers stay well below 2x the dictionary size (previously 3.5-6.9 MB for VARCHAR and 9.7-19.3 MB for STRING).
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_048_576);
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("dict-mem", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            try {
                execute("""
                        CREATE TABLE dt (
                            ts TIMESTAMP,
                            v VARCHAR PARQUET(RLE_DICTIONARY),
                            s STRING PARQUET(RLE_DICTIONARY),
                            w LONG
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
                execute("""
                        INSERT INTO dt
                        SELECT
                            ('2024-01-01'::TIMESTAMP + x * 200_000)::TIMESTAMP,
                            'entry_' || rpad((x % 12_000)::VARCHAR, 120, 'a'),
                            'entry_' || rpad((x % 12_000)::VARCHAR, 120, 'b'),
                            x
                        FROM long_sequence(400_000)""");
                execute("INSERT INTO dt (ts) VALUES ('2024-01-02')");
                execute("ALTER TABLE dt CONVERT PARTITION TO PARQUET LIST '2024-01-01'");

                // Explicit IO mode also holds compressed chunk bytes (~500 KB per row group) beside the dictionary.
                final long bound = configuration.getBatchReadMode().isExplicit() ? 3_600_000L : 2_500_000L;
                final String[] queries = {
                        "SELECT count(), sum(w) FROM dt WHERE v <> 'none'",
                        "SELECT count(), sum(w) FROM dt WHERE s <> 'none'",
                        "SELECT count(), sum(w) FROM dt WHERE v LIKE '%999%'",
                        "SELECT count(), sum(w) FROM dt WHERE s LIKE '%999%'",
                        "SELECT v, w FROM dt WHERE v LIKE '%9%'"
                };
                final String[] expected = new String[queries.length];
                // QuestDB evaluates NULL <> 'none' as true, so the day-2 NULL row is counted while sum(w) ignores NULL w.
                expected[0] = "count\tsum\n400001\t80000200000\n";
                expected[1] = expected[0];
                long count999 = 0;
                long sum999 = 0;
                final String[] entries = new String[12_000];
                final boolean[] has9 = new boolean[12_000];
                final boolean[] has999 = new boolean[12_000];
                for (int m = 0; m < 12_000; m++) {
                    final String digits = Integer.toString(m);
                    has9[m] = digits.indexOf('9') >= 0;
                    has999[m] = digits.contains("999");
                    if (has9[m]) {
                        entries[m] = "entry_" + digits + "a".repeat(120 - digits.length());
                    }
                }
                final StringSink expected9 = new StringSink();
                expected9.put("v\tw\n");
                for (int x = 1; x <= 400_000; x++) {
                    final int m = x % 12_000;
                    if (has999[m]) {
                        count999++;
                        sum999 += x;
                    }
                    if (has9[m]) {
                        expected9.put(entries[m]).put('\t').put(x).put('\n');
                    }
                }
                expected[2] = "count\tsum\n" + count999 + "\t" + sum999 + "\n";
                expected[3] = expected[2];
                expected[4] = expected9.toString();

                for (int workers : new int[]{1, 4}) {
                    try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine, workers)) {
                        for (int q = 0; q < queries.length; q++) {
                            final String sql = queries[q];
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, bound);
                            try {
                                final PlanAnalysis evidence = PlanAnalysis.forMetrics();
                                final String actual = print(engine, ctx, sql, QueryEngine.BATCH, evidence);
                                TestUtils.assertEquals("workers=" + workers + " " + sql, expected[q], actual);
                                final long decided = evidence.getMetric(PlanAnalysis.Metric.DICTIONARY_DECIDED_MORSELS);
                                Assert.assertTrue("workers=" + workers + " " + sql + " decidedMorsels=" + decided,
                                        decided > 0);
                            } finally {
                                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                            }
                        }
                    }
                }
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            createParquet("t", "VARCHAR", "'a value past the inline part ' || (x % 5_000)");
            final String sql = "SELECT count() n, sum(x) s FROM t WHERE v LIKE '%7'";
            final String expected = "n\ts\n3000\t45006000\n";
            final long initialLimit = configuration.getQueryMemoryLimitBytes();
            try {
                // from what holds a window of a batch on: where the dictionary does not fit, the rows evaluate one by one
                for (long limit = 1L << 20; limit <= 1L << 25; limit *= 2) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    try (SqlExecutionContext context = TestUtils.createSqlExecutionCtx(engine)) {
                        context.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = engine.select(sql, context)) {
                            TestUtils.assertEquals(expected, print(factory, context, null));
                        }
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, initialLimit);
            }
        });
    }

    @Test
    public void testPagesOfIndexesAndValues() throws Exception {
        assertMemoryLeak(() -> {
            // LONG c0, VARCHAR c1, CHAR c2 and an all-NULL LONG c3 of dictionaries, a LONG c4 of values, and a LONG c5
            // whose first pages hold indexes and the others values, in 1_000 rows of 100 to a page
            for (String file : new String[]{"dictionary_pages_v1.parquet", "dictionary_pages_v2.parquet"}) {
                try (InputStream input = ParquetDictionaryFilterTest.class.getResourceAsStream("/parquet/" + file)) {
                    Assert.assertNotNull(file, input);
                    Files.write(Path.of(root, file), input.readAllBytes());
                }
                final String from = "read_parquet('" + file + "')";
                for (String where : new String[]{"c5 < 100", "c5 = 7", "c5 IN (7, 14, 899)", "c5 IS NULL", "c4 = 11", "c4 IS NULL", "c3 IS NULL",
                        "c3 IS NOT NULL", "c0 = 37 AND c5 < 400", "c5 < 400 AND c0 = 37", "c1 = 'key-3' AND c5 > 100 AND c4 < 40", "c2 = 'T' AND c1 IS NULL",
                        "c5 + 0 > 890 AND c3 IS NULL", "c1 LIKE '%1%' OR c1 IS NULL"}) {
                    assertRows("SELECT * FROM " + from + " WHERE " + where);
                    assertRows("SELECT count() n, sum(c5) s FROM " + from + " WHERE " + where);
                }
            }
        });
    }

    @Test
    public void testParallelContexts() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 3_000);
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("parquet-dictionaries", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, _, context) -> {
                    engine.execute("CREATE TABLE t (x LONG, v VARCHAR PARQUET(RLE_DICTIONARY), k INT PARQUET(RLE_DICTIONARY), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
                    engine.execute("INSERT INTO t SELECT x, " + TEXT_VALUES + ", (x % 100)::INT, timestamp_sequence('1970-01-01', 2_000_000) FROM long_sequence(150_000)", context);
                    engine.execute("CREATE TABLE u AS (SELECT x::INT k, 'n' || x n FROM long_sequence(60))", context);
                    engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-03'", context);
                    final String[] queries = {
                            "SELECT k, count() n, sum(x) s FROM t WHERE v LIKE '%past%' AND k < 20 ORDER BY k",
                            "SELECT v, count() n FROM t WHERE k IN (1, 2, 3, 13) ORDER BY v",
                            "SELECT count() n, sum(t.x) s FROM t JOIN u ON t.k = u.k WHERE t.v = 'a' AND u.k > 5",
                            "SELECT u.n, count() n FROM u LEFT JOIN t ON t.k = u.k AND t.v IS NULL ORDER BY u.n",
                            // the drivers of the scan filter its rows and probe the join with them
                            "SELECT t.x, t.v, u.n FROM t LEFT JOIN u ON t.k = u.k WHERE t.k IN (13, 77) AND t.x < 9_000 ORDER BY t.x",
                            "SELECT count() n, sum(t.x) s, max(u.n) m FROM t LEFT JOIN u ON t.k = u.k WHERE t.v LIKE '%past%'",
                            "SELECT count() n, sum(t.x) s, max(u.n) m FROM u RIGHT JOIN t ON t.k = u.k WHERE t.v LIKE '%past%'",
                            "SELECT x, v FROM t WHERE k = 13 ORDER BY ts DESC LIMIT 100",
                            "SELECT x, v FROM t WHERE k = 13 LIMIT 700, 710",
                            "SELECT ts, count() n FROM t WHERE k = 13 AND v = 'a' SAMPLE BY 1h",
                            "SELECT x, sum(x) OVER (ORDER BY ts) s FROM t WHERE k = 13 AND x < 10_000",
                            "SELECT x FROM t WHERE k = 13 AND x < 500 UNION ALL SELECT x FROM t WHERE v = 'a' AND x < 100 ORDER BY x",
                            "WITH c AS (SELECT x, k FROM t WHERE v = 'a') SELECT max(x) m FROM c WHERE k = 3",
                            "SELECT count() n FROM t WHERE k = (SELECT max(k) - 7 FROM u)",
                    };
                    for (int q = 0; q < queries.length; q++) {
                        final String sql = queries[q];
                        final String baseline;
                        engine.getBatchTestHooks().setDictionaryFiltersDeclined(true);
                        try {
                            final PlanAnalysis declined = PlanAnalysis.forMetrics();
                            baseline = print(engine, context, sql, QueryEngine.BATCH, declined);
                            Assert.assertEquals(sql, 0, declined.getMetric(PlanAnalysis.Metric.DICTIONARY_PAGES));
                        } finally {
                            engine.getBatchTestHooks().setDictionaryFiltersDeclined(false);
                        }
                        final String actual = print(engine, context, sql, QueryEngine.BATCH, null);
                        TestUtils.assertEquals(sql, baseline, actual);
                        if (q == 2) {
                            TestUtils.assertEquals(sql, "n\ts\n7500\t562372500\n", actual);
                        } else if (q == 12) {
                            TestUtils.assertEquals(sql, "m\n149903\n", actual);
                        } else if (q == 13) {
                            TestUtils.assertEquals(sql, "n\n1500\n", actual);
                        }
                    }
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testRowIds() throws Exception {
        // the stages over the filter rank rows of equal keys, and those of the first and the last value, by the ids of
        // the rows in their frames, which the batches of the rows that the dictionaries left tell
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("parquet-dictionary-rows", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, _, context) -> {
                    engine.execute("CREATE TABLE t (x LONG, v INT PARQUET(RLE_DICTIONARY), y LONG, g LONG, z VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
                    engine.execute("INSERT INTO t SELECT x, (x / 100 % 10)::INT, x * 7 % 1_000, x * 31 % 7, 'a value past the inline part ' || x,"
                            + " timestamp_sequence('1970-01-01', 1_000_000) FROM long_sequence(200_000)", context);
                    engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-03'", context);
                    // the first conjuncts leave runs of rows, of which the filter keeps all, or few that decode their
                    // other columns later
                    final String[] expectedFirstLast = {
                            """
                            g\tf\tl\tz
                            0\t301\t199493\ta value past the inline part 301
                            1\t306\t199498\ta value past the inline part 306
                            2\t304\t199496\ta value past the inline part 304
                            3\t302\t199494\ta value past the inline part 302
                            4\t300\t199499\ta value past the inline part 300
                            5\t305\t199497\ta value past the inline part 305
                            6\t303\t199495\ta value past the inline part 303
                            """,
                            """
                            g\tf\tl\tz
                            0\t2429\t198429\ta value past the inline part 2429
                            1\t4429\t193429\ta value past the inline part 4429
                            2\t6429\t195429\ta value past the inline part 6429
                            3\t1429\t197429\ta value past the inline part 1429
                            4\t3429\t199429\ta value past the inline part 3429
                            5\t5429\t194429\ta value past the inline part 5429
                            6\t429\t196429\ta value past the inline part 429
                            """
                    };
                    final String[] wheres = {"v IN (3, 4)", "v IN (3, 4) AND y < 9"};
                    for (int w = 0; w < wheres.length; w++) {
                        final String where = wheres[w];
                        final String[] selects = {
                                "SELECT * FROM (SELECT g, first(x) f, last(x) l, first(z) z FROM t WHERE # ) ORDER BY g",
                                "SELECT x, g FROM t WHERE # ORDER BY g LIMIT 50",
                                "SELECT x, z FROM t WHERE # ORDER BY g DESC LIMIT -50",
                                "SELECT * FROM (SELECT * FROM t WHERE # ORDER BY ts DESC LIMIT 900) ORDER BY g, y LIMIT 70",
                                "SELECT ts, first(x) f, last(z) l FROM t WHERE # SAMPLE BY 1h ALIGN TO FIRST OBSERVATION"
                        };
                        for (int s = 0; s < selects.length; s++) {
                            final String sql = selects[s].replace("#", where);
                            final String baseline;
                            engine.getBatchTestHooks().setDictionaryFiltersDeclined(true);
                            try {
                                final PlanAnalysis declined = PlanAnalysis.forMetrics();
                                baseline = print(engine, context, sql, QueryEngine.BATCH, declined);
                                Assert.assertEquals(sql, 0, declined.getMetric(PlanAnalysis.Metric.DICTIONARY_PAGES));
                            } finally {
                                engine.getBatchTestHooks().setDictionaryFiltersDeclined(false);
                            }
                            final PlanAnalysis evidence = PlanAnalysis.forMetrics();
                            final String actual = print(engine, context, sql, QueryEngine.BATCH, evidence);
                            TestUtils.assertEquals(sql, baseline, actual);
                            if (s == 0) {
                                TestUtils.assertEquals(sql, expectedFirstLast[w], actual);
                            }
                            TestUtils.assertContains(sql, print(engine, context, "EXPLAIN " + sql, QueryEngine.BATCH, null), "dictionary filter: ");
                            // a Top K and a LIMIT may close their input, and with it the evidence, once they have their rows
                            if (sql.contains("first(")) {
                                Assert.assertTrue(sql, evidence.getMetric(PlanAnalysis.Metric.DICTIONARY_LISTED_MORSELS) > 0);
                            }
                        }
                    }
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testRunsOfRows() throws Exception {
        assertMemoryLeak(() -> {
            // the rows of a value lie in runs: a morsel does not read those alone that the dictionary left when they are short
            for (int run : new int[]{1, 15, 16, 17, 63, 64, 900, 7_000}) {
                createParquet("t" + run, "INT", "(x / " + run + " % 2)::INT");
                for (String where : new String[]{"v = 1", "v <> 1"}) {
                    final String from = " FROM t" + run + " WHERE " + where;
                    // one run of the kept rows takes as many rows of the table as two of the values
                    final PlanAnalysis evidence = assertRows("SELECT count() n, sum(x) s" + from);
                    Assert.assertEquals(from, run > 8, evidence.getMetric(PlanAnalysis.Metric.DICTIONARY_LISTED_MORSELS) > 0);
                    assertFilter("t" + run, where, ROWS / ROW_GROUP_ROWS);
                    // the other conjuncts evaluate for the rows of either read
                    assertRows("SELECT x, v, ts" + from + " AND x * 7 % 11 < 4 ORDER BY ts DESC");
                    assertRows("SELECT v, x" + from + " AND x % 500 = 3 LIMIT -5");
                }
            }
            // nor does it when most rows stay, whatever their runs
            createParquet("most", "INT", "(x / 100 % 10)::INT");
            Assert.assertTrue(assertRows("SELECT count() n, sum(x) s FROM most WHERE v < 7").getMetric(PlanAnalysis.Metric.DICTIONARY_LISTED_MORSELS) > 0);
            Assert.assertEquals(0, assertRows("SELECT count() n, sum(x) s FROM most WHERE v < 8").getMetric(PlanAnalysis.Metric.DICTIONARY_LISTED_MORSELS));
            Assert.assertEquals(0, assertRows("SELECT count() n, sum(x) s FROM most WHERE v < 10").getMetric(PlanAnalysis.Metric.DICTIONARY_LISTED_MORSELS));
        });
    }

    @Test
    public void testSkipsPages() throws Exception {
        assertMemoryLeak(() -> {
            // 100 rows of a value, those of a row group among 100 of 0, 2, 4, ...; the writer puts the indexes of a row
            // group into one page, and PLAIN + forced compression gives x many compressed pages per row group so
            // DECOMPRESSED_PAGES == rowGroups proves untouched pages of x were skipped.
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_MIN_COMPRESSION_RATIO, "0.0");
            try {
                execute("CREATE TABLE t (x LONG PARQUET(PLAIN, LZ4_RAW), v LONG PARQUET(RLE_DICTIONARY), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO t SELECT x, (x - 1) / 100 % 100 * 2, timestamp_sequence('1970-01-01', 1_000_000) FROM long_sequence(" + ROWS + ")");
                convert("t");
            } finally {
                setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_MIN_COMPRESSION_RATIO, "1.2");
            }
            final int rowGroups = ROWS / ROW_GROUP_ROWS;
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // no entry passes: the test decompresses the dictionary of each row group, and nothing else does a page
                final PlanAnalysis none = PlanAnalysis.forMetrics();
                TestUtils.assertEquals("n\ts\n0\tnull\n", print("SELECT count() n, sum(x) s FROM t WHERE v = 7", none));
                Assert.assertEquals(rowGroups, none.getMetric(PlanAnalysis.Metric.DICTIONARY_PAGES));
                Assert.assertEquals(0, none.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
                Assert.assertEquals(ROWS, none.getMetric(PlanAnalysis.Metric.DICTIONARY_DROPPED_ROWS));
                // the rows of an entry lie together, so the scan reads one page of the other column in each row group, and
                // none of the filter's, which no stage after it reads
                final PlanAnalysis few = PlanAnalysis.forMetrics();
                TestUtils.assertEquals("n\ts\n300\t3135150\n", print("SELECT count() n, sum(x) s FROM t WHERE v = 8", few));
                Assert.assertEquals(2 * rowGroups, few.getMetric(PlanAnalysis.Metric.DICTIONARY_PAGES));
                Assert.assertEquals(rowGroups, few.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
                Assert.assertEquals(ROWS - 300, few.getMetric(PlanAnalysis.Metric.DICTIONARY_DROPPED_ROWS));
                Assert.assertEquals(rowGroups, few.getMetric(PlanAnalysis.Metric.DICTIONARY_DECIDED_MORSELS));
                // nothing reads a column of the rows the dictionaries left
                final PlanAnalysis count = PlanAnalysis.forMetrics();
                TestUtils.assertEquals("n\n300\n", print("SELECT count() n FROM t WHERE v = 8", count));
                Assert.assertEquals(0, count.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSplitRowGroups() throws Exception {
        // the frames of a row group share its dictionary, and wait with one of more entries than rows until as many are read
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_000);
        assertMemoryLeak(() -> {
            createParquet("t", "INT", "(x * 7 % 3_000)::INT");
            for (String where : new String[]{"v = 21", "v % 100 = 7", "v IS NULL", "v >= 0", "v < 1_500 AND x % 2 = 0"}) {
                assertFilter("t", where, 0);
            }
            createParquet("few", "INT", "(x % 10)::INT");
            assertFilter("few", "v = 3", ROWS / ROW_GROUP_ROWS);
        });
    }

    @Test
    public void testExplicitIoDictionaryAdmissionAndCancel() throws Exception {
        // Verifies explicit-IO pendingDictionaryPageBytes admission on non-prefetched row groups under tight limits,
        // clean OOM fallback in ParquetDictionaryFilter (listKeptRows), and clean mid-stream cancellation/reuse.
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 20_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_048_576);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t_io_dict (
                        ts TIMESTAMP,
                        v VARCHAR PARQUET(RLE_DICTIONARY),
                        w LONG
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");
            execute("""
                    INSERT INTO t_io_dict
                    SELECT ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                        'entry_' || rpad((x % 4_000)::VARCHAR, 80, 'a'),
                        x
                    FROM long_sequence(80_000)""");
            // Add a tail row on day 2 so day 1 is inactive and converts to Parquet.
            execute("INSERT INTO t_io_dict VALUES ('2024-01-02T00:00:00.000000Z', 'tail', -1)");
            execute("ALTER TABLE t_io_dict CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            final String sql = "SELECT w, v FROM t_io_dict WHERE v LIKE '%99%'";
            final String[] ioEntries = new String[4_000];
            for (int m = 0; m < 4_000; m++) {
                final String digits = Integer.toString(m);
                if (digits.contains("99")) {
                    ioEntries[m] = "entry_" + digits + "a".repeat(80 - digits.length());
                }
            }
            final StringSink expectedSink = new StringSink();
            expectedSink.put("w\tv\n");
            for (int x = 1; x <= 80_000; x++) {
                final String entry = ioEntries[x % 4_000];
                if (entry != null) {
                    expectedSink.put(x).put('\t').put(entry).put('\n');
                }
            }
            final String expected = expectedSink.toString();

            // 1. Tight memory limit exercises both explicit-IO dictionary admission and OOM fallback to row-by-row.
            for (long limit : new long[]{512L << 10, 1L << 20, 2L << 20}) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                try {
                    final PlanAnalysis evidence = PlanAnalysis.forMetrics();
                    final String actual = print(engine, sqlExecutionContext, sql, QueryEngine.BATCH, evidence);
                    if (actual.contains(ERROR)) {
                        Assert.assertTrue("expected 2 MiB limit to succeed, got: " + actual, limit < (2L << 20));
                        TestUtils.assertContains(actual, "query memory limit exceeded");
                    } else {
                        TestUtils.assertEquals("limit=" + limit, expected, actual);
                        if (limit >= (2L << 20)) {
                            Assert.assertTrue("expected dictionary pages to be read at limit=" + limit,
                                    evidence.getMetric(PlanAnalysis.Metric.DICTIONARY_PAGES) > 0);
                        }
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            }

            // 2. Mid-stream cancel during explicit-IO dictionary filtering leaves zero leaks and next execution passes.
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1).with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker)) {
                ctx.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = engine.select(sql, ctx)) {
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        Assert.assertTrue(cursor.hasNext());
                        breaker.cancel();
                        final CairoException err = Assert.assertThrows(CairoException.class, () -> {
                            while (cursor.hasNext()) {
                                cursor.getRecord().getLong(0);
                            }
                        });
                        Assert.assertTrue(err.isInterruption());
                    } finally {
                        breaker.reset();
                    }
                    TestUtils.assertEquals(expected, print(factory, ctx, null));
                }
            }
        });
    }

    @Test
    public void testDictionaryConjunctWithServerFunctionUnderMemoryLimit() throws Exception {
        // Regression test: WHERE combining a dictionary-testable conjunct with a Java/server-evaluated function
        // (e.g. to_str(ts, 'yyyy') = '2024') under a query memory limit must not NPE in
        // RangeSelection.pendingDictionaryPageBytes() and must still apply the dictionary filter in both mmap and io modes.
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 2_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 1_048_576);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t_dict_srv (
                        ts TIMESTAMP,
                        v VARCHAR PARQUET(RLE_DICTIONARY),
                        w LONG
                    ) TIMESTAMP(ts) PARTITION BY YEAR BYPASS WAL""");
            execute("""
                    INSERT INTO t_dict_srv
                    SELECT ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                        CASE WHEN x % 200 = 0 THEN 'hit' ELSE 'miss_' || (x % 50) END,
                        x
                    FROM long_sequence(10_000)""");
            execute("""
                    INSERT INTO t_dict_srv
                    SELECT ('2025-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                        CASE WHEN x % 200 = 0 THEN 'hit' ELSE 'miss_' || (x % 50) END,
                        10_000 + x
                    FROM long_sequence(10_000)""");
            execute("INSERT INTO t_dict_srv VALUES ('2026-01-01T00:00:00.000000Z', 'tail', -1)");
            execute("ALTER TABLE t_dict_srv CONVERT PARTITION TO PARQUET LIST '2024', '2025'");

            final String sql = "SELECT w, v FROM t_dict_srv WHERE v = 'hit' AND to_str(ts, 'yyyy') = '2024'";
            final StringSink expectedSink = new StringSink();
            expectedSink.put("w\tv\n");
            for (int w = 200; w <= 10_000; w += 200) {
                expectedSink.put(w).put("\thit\n");
            }
            final String expected = expectedSink.toString();
            for (String readMode : new String[]{"mmap", "io"}) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, readMode);
                for (long limit : new long[]{8L << 20, 2L << 20}) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    try {
                        final PlanAnalysis evidence = PlanAnalysis.forMetrics();
                        final String actual = print(engine, sqlExecutionContext, sql, QueryEngine.BATCH, evidence);
                        TestUtils.assertEquals("mode=" + readMode + ", limit=" + limit, expected, actual);
                        Assert.assertTrue("mode=" + readMode + " expected dictionary pages > 0",
                                evidence.getMetric(PlanAnalysis.Metric.DICTIONARY_PAGES) > 0);
                        Assert.assertTrue("mode=" + readMode + " expected dictionary dropped rows > 0",
                                evidence.getMetric(PlanAnalysis.Metric.DICTIONARY_DROPPED_ROWS) > 0);
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                }
            }
        });
    }

    @Test
    public void testExchangeEvidenceAddAndClear() throws Exception {
        // Multi-segment UNION ALL and parallel OrderedGather aggregate all 4 dictionary-filter counters into
        // PlanAnalysis, and executing the same compiled factory a second time starts from fresh zero counters
        // (so run 2 does not double run 1's counts).
        assertMemoryLeak(() -> {
            final TestWorkerPool pool = new TestWorkerPool("ev-add-clear", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            try {
                createParquet("t_ev", "INT", "((x - 1) / 100 % 10)::INT");
                try (SqlExecutionContext ctx = TestUtils.createSqlExecutionCtx(engine, 2)) {
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    // 1. OrderedGather records metrics cleanly and a second execution does not double run 1's counts.
                    try (RecordCursorFactory factory = engine.select("SELECT x, v FROM t_ev WHERE v = 3", ctx)) {
                        final PlanAnalysis run1 = PlanAnalysis.forMetrics();
                        print(factory, ctx, run1);
                        Assert.assertTrue(run1.getMetric(PlanAnalysis.Metric.DICTIONARY_PAGES) > 0);
                        Assert.assertTrue(run1.getMetric(PlanAnalysis.Metric.DICTIONARY_DROPPED_ROWS) > 0);
                        Assert.assertTrue(run1.getMetric(PlanAnalysis.Metric.DICTIONARY_DECIDED_MORSELS) > 0);
                        Assert.assertTrue(run1.getMetric(PlanAnalysis.Metric.DICTIONARY_LISTED_MORSELS) > 0);

                        final PlanAnalysis run2 = PlanAnalysis.forMetrics();
                        print(factory, ctx, run2);
                        Assert.assertEquals(run1.getMetric(PlanAnalysis.Metric.DICTIONARY_PAGES), run2.getMetric(PlanAnalysis.Metric.DICTIONARY_PAGES));
                        Assert.assertEquals(run1.getMetric(PlanAnalysis.Metric.DICTIONARY_DROPPED_ROWS), run2.getMetric(PlanAnalysis.Metric.DICTIONARY_DROPPED_ROWS));
                        Assert.assertEquals(run1.getMetric(PlanAnalysis.Metric.DICTIONARY_DECIDED_MORSELS), run2.getMetric(PlanAnalysis.Metric.DICTIONARY_DECIDED_MORSELS));
                        Assert.assertEquals(run1.getMetric(PlanAnalysis.Metric.DICTIONARY_LISTED_MORSELS), run2.getMetric(PlanAnalysis.Metric.DICTIONARY_LISTED_MORSELS));
                    }

                    // 2. Multi-segment UNION ALL aggregates across both branches.
                    final PlanAnalysis single = PlanAnalysis.forMetrics();
                    print(engine, ctx, "SELECT count() FROM t_ev WHERE v = 3", QueryEngine.BATCH, single);
                    final PlanAnalysis union = PlanAnalysis.forMetrics();
                    print(engine, ctx,
                            "SELECT count() FROM t_ev WHERE v = 3 UNION ALL SELECT count() FROM t_ev WHERE v = 4",
                            QueryEngine.BATCH, union);
                    Assert.assertTrue(union.getMetric(PlanAnalysis.Metric.DICTIONARY_PAGES) >= 2 * single.getMetric(PlanAnalysis.Metric.DICTIONARY_PAGES));
                    Assert.assertTrue(union.getMetric(PlanAnalysis.Metric.DICTIONARY_DROPPED_ROWS) >= 2 * single.getMetric(PlanAnalysis.Metric.DICTIONARY_DROPPED_ROWS));
                    Assert.assertTrue(union.getMetric(PlanAnalysis.Metric.DICTIONARY_DECIDED_MORSELS) >= 2 * single.getMetric(PlanAnalysis.Metric.DICTIONARY_DECIDED_MORSELS));

                    // 3. Early-stopped Top-K sort in input timestamp order increments earlyStoppedSorts, and a second
                    //    execution on the same factory starts fresh without doubling.
                    try (RecordCursorFactory sortFactory = engine.select("SELECT ts, x, v FROM t_ev ORDER BY ts, x DESC LIMIT 5", ctx)) {
                        final PlanAnalysis sort1 = PlanAnalysis.forMetrics();
                        print(sortFactory, ctx, sort1);
                        Assert.assertTrue("expected earlyStoppedSorts > 0", sort1.getMetric(PlanAnalysis.Metric.EARLY_STOPPED_SORTS) > 0);
                        final PlanAnalysis sort2 = PlanAnalysis.forMetrics();
                        print(sortFactory, ctx, sort2);
                        Assert.assertEquals(sort1.getMetric(PlanAnalysis.Metric.EARLY_STOPPED_SORTS),
                                sort2.getMetric(PlanAnalysis.Metric.EARLY_STOPPED_SORTS));
                    }
                }
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testValueDistributions() throws Exception {
        assertMemoryLeak(() -> {
            final String[][] values = {
                    {"NULL::INT", "v IS NULL", "v IS NOT NULL", "v = 1"},
                    {"7", "v = 7", "v <> 7", "v IS NULL"},
                    {"CASE WHEN x % 2 = 0 THEN 7 END", "v = 7", "v <> 7", "v IS NULL"},
                    // as many entries as rows
                    {"x::INT", "v = 777", "v % 1_000 = 7", "v IS NULL", "v > 0"},
                    {"CASE WHEN x < 25_000 THEN 1 ELSE 2 END", "v = 1", "v = 2"},
            };
            for (int i = 0; i < values.length; i++) {
                createParquet("t" + i, "INT", values[i][0]);
                for (int j = 1; j < values[i].length; j++) {
                    assertFilter("t" + i, values[i][j], 0);
                }
            }
            TestUtils.assertEquals("n\ts\n30001\t450014999\n", print("SELECT count() n, sum(x) s FROM t0 WHERE v IS NULL", QueryEngine.BATCH));
            TestUtils.assertEquals("n\ts\n0\tnull\n", print("SELECT count() n, sum(x) s FROM t0 WHERE v IS NOT NULL", QueryEngine.BATCH));
            TestUtils.assertEquals("n\ts\n30000\t450015000\n", print("SELECT count() n, sum(x) s FROM t1 WHERE v = 7", QueryEngine.BATCH));
            TestUtils.assertEquals("n\ts\n1\t-1\n", print("SELECT count() n, sum(x) s FROM t1 WHERE v IS NULL", QueryEngine.BATCH));
            TestUtils.assertEquals("n\ts\n24999\t312487500\n", print("SELECT count() n, sum(x) s FROM t4 WHERE v = 1", QueryEngine.BATCH));
            TestUtils.assertEquals("n\ts\n5001\t137527500\n", print("SELECT count() n, sum(x) s FROM t4 WHERE v = 2", QueryEngine.BATCH));
        });
    }

    private static void assertDictionaryFilter(String sql, String shown) throws Exception {
        final String plan = plan(sql);
        Assert.assertTrue(plan, plan.lines().anyMatch(line -> line.trim().equals(shown)));
    }

    /**
     * Asserts the rows of {@code from} for which {@code where} holds in several queries, see {@link #assertRows}, and that
     * the dictionaries decide it for {@code decidedMorsels} morsels at least. Returns the rows.
     */
    private static String assertFilter(String from, String where, int decidedMorsels) throws Exception {
        final String all = "SELECT * FROM " + from + " WHERE " + where;
        final PlanAnalysis evidence = assertRows("SELECT count() n, sum(x) s FROM " + from + " WHERE " + where);
        if (decidedMorsels > 0) {
            final long decided = evidence.getMetric(PlanAnalysis.Metric.DICTIONARY_DECIDED_MORSELS);
            Assert.assertTrue(all + ": " + decided, decided >= decidedMorsels);
        }
        assertRows(all);
        assertRows(all + " ORDER BY ts DESC");
        assertRows(all + " LIMIT 2_500, 2_510");
        assertRows(all + " AND x % 3 = 1");
        return print(all, QueryEngine.BATCH);
    }

    private static void assertNoDictionaryFilter(String sql) throws Exception {
        final String plan = plan(sql);
        Assert.assertFalse(plan, plan.contains("dictionary filter"));
    }

    /**
     * Asserts the rows of {@code expected}, or its error, which a query of the batch engine may raise after more rows.
     */
    private static void assertOutcome(String sql, String expected, String actual) {
        final int error = expected.indexOf(ERROR);
        TestUtils.assertEquals(sql, error < 0 ? expected : expected.substring(error), error < 0 ? actual : actual.substring(Math.max(actual.indexOf(ERROR), 0)));
    }

    /**
     * Asserts that the batch engine returns the same rows, or error, with dictionary filters enabled (JIT on and off)
     * as with dictionary filters declined. Returns what the execution with dictionaries did.
     */
    private static PlanAnalysis assertRows(String sql) throws Exception {
        final PlanAnalysis evidence = PlanAnalysis.forMetrics();
        final int jitMode = sqlExecutionContext.getJitMode();
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            engine.getBatchTestHooks().setDictionaryFiltersDeclined(true);
            final PlanAnalysis declined = PlanAnalysis.forMetrics();
            final String expected = print(sql, declined);
            Assert.assertEquals(0, declined.getMetric(PlanAnalysis.Metric.DICTIONARY_PAGES));
            engine.getBatchTestHooks().setDictionaryFiltersDeclined(false);
            assertOutcome(sql, expected, print(sql, evidence));
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            assertOutcome(sql, expected, print(sql, PlanAnalysis.forMetrics()));
        } finally {
            engine.getBatchTestHooks().setDictionaryFiltersDeclined(false);
            sqlExecutionContext.setJitMode(jitMode);
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
        return evidence;
    }

    /**
     * Converts the partitions of {@code table} but the last, which stays native: that of a row after the others.
     */
    private static void convert(String table) throws Exception {
        execute("INSERT INTO " + table + " (x, ts) VALUES (-1, '1970-01-09')");
        execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET WHERE ts >= 0");
    }

    private static void createParquet(String table, String type, String value) throws Exception {
        createRows(table, type + " PARQUET(RLE_DICTIONARY)", value);
        convert(table);
    }

    private static void createRows(String table, String type, String value) throws Exception {
        execute("CREATE TABLE " + table + " (x LONG, v " + type + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO " + table + " SELECT x, " + value + ", timestamp_sequence('1970-01-01', 1_000_000) FROM long_sequence(" + ROWS + ")");
    }

    /**
     * The smallest memory limit, to {@link #MEMORY_FLOOR_STEP}, under which the batch engine runs {@code sql} to its end.
     */
    private static long memoryFloor(String sql) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql)) {
            long lo = 1;
            long hi = 1L << 28;
            while (hi - lo > MEMORY_FLOOR_STEP) {
                final long limit = (lo + hi) >>> 1;
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                if (print(factory, sqlExecutionContext, null).contains(ERROR)) {
                    lo = limit;
                } else {
                    hi = limit;
                }
            }
            return hi;
        } finally {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    /**
     * The path of the Parquet file that the first day of {@code table} became, under the root that read_parquet() reads.
     */
    private static String partitionFile(String table) throws Exception {
        final String directory = engine.verifyTableName(table).getDirName();
        engine.releaseInactive();
        try (Stream<Path> files = Files.walk(Path.of(root, directory))) {
            final Path file = files.filter(path -> path.getFileName().toString().equals(PARQUET_PARTITION_NAME)
                    && path.getParent().getFileName().toString().startsWith("1970-01-01")).findFirst().orElseThrow();
            return Path.of(root).relativize(file).toString();
        }
    }

    private static String plan(String sql) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            return print("EXPLAIN " + sql, (PlanAnalysis) null);
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private static String print(String sql, @Nullable PlanAnalysis evidence) throws Exception {
        return print(engine, sqlExecutionContext, sql, sqlExecutionContext.getQueryEngine(), evidence);
    }

    private static String print(String sql, QueryEngine queryEngine) throws Exception {
        return print(engine, sqlExecutionContext, sql, queryEngine, null);
    }

    private static String print(CairoEngine engine, SqlExecutionContext context, String sql, QueryEngine queryEngine, @Nullable PlanAnalysis evidence)
            throws Exception {
        final QueryEngine previous = context.getQueryEngine();
        context.setQueryEngine(queryEngine);
        try (RecordCursorFactory factory = engine.select(sql, context)) {
            return print(factory, context, evidence);
        } finally {
            context.setQueryEngine(previous);
        }
    }

    /**
     * The header and the rows of {@code factory}, and the error that ends them, if any; adds what a batch execution did to
     * {@code evidence}, unless null.
     */
    private static String print(RecordCursorFactory factory, SqlExecutionContext context, @Nullable PlanAnalysis evidence) throws Exception {
        final StringSink sink = new StringSink();
        CursorPrinter.println(factory.getMetadata(), sink);
        try (
                BatchMetrics ignored = evidence != null ? BatchMetrics.open(evidence) : null;
                RecordCursor cursor = factory.getCursor(context)
        ) {
            while (cursor.hasNext()) {
                CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
            }
        } catch (CairoException | ImplicitCastException e) {
            sink.put(ERROR).put(((FlyweightMessageContainer) e).getFlyweightMessage()).put('\n');
        }
        return sink.toString();
    }
}
