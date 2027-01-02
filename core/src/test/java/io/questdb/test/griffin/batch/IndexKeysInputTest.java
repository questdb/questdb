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
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.PartitionFrameStateFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.DirectBitSet;
import io.questdb.std.FilesFacade;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.CairoTestConfiguration;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * DISTINCT over a SYMBOL column with a posting index, which reads the keys of the index and no row. Expected keys come
 * from an independent Java reference model (plus a plain non-indexed copy of the table on the batch engine): one driver
 * puts the keys out in dictionary order with NULL last, while several drivers put them out in any order.
 */
public class IndexKeysInputTest extends AbstractCairoTest {
    // the keys that the index of the first partition has with its delta, or null where no partition has one
    private static volatile int[] deltaKeys;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        configurationFactory = (root, telemetry, overrides) -> new CairoTestConfiguration(root, telemetry, overrides) {
            @Override
            public PartitionFrameStateFactory newPartitionFrameStateFactory(TableToken tableToken) {
                return deltaKeys != null ? new DeltaStates(new DeltaIndex()) : super.newPartitionFrameStateFactory(tableToken);
            }
        };
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testCancellationAtEachCheck() throws Exception {
        assertMemoryLeak(() -> {
            // the keys of the last hour make each execution read every partition
            createTables("CASE WHEN x > 990 THEN 'last' ELSE 'k' || x % 5 END", 1_000, 100);
            final AtomicInteger checks = new AtomicInteger();
            final AtomicInteger cancelAt = new AtomicInteger();
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine) {
                @Override
                public void statefulThrowExceptionIfTrippedNoThrottle() {
                    if (checks.incrementAndGet() == cancelAt.get()) {
                        cancel();
                    }
                    super.statefulThrowExceptionIfTrippedNoThrottle();
                }
            };
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT DISTINCT s FROM t")) {
                int cancellations = 0;
                for (int at = 1; ; at++) {
                    checks.set(0);
                    cancelAt.set(at);
                    breaker.clear();
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        TestUtils.assertCursor("s\nk1\nk2\nk3\nk4\nk0\nlast\n", cursor, factory.getMetadata(), true, new StringSink());
                        if (checks.get() < at) {
                            break;
                        }
                    } catch (CairoException e) {
                        Assert.assertTrue(e.getFlyweightMessage().toString(), e.isInterruption());
                        cancellations++;
                    }
                }
                Assert.assertTrue("cancellations=" + cancellations, cancellations > 0);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
        });
    }

    @Test
    public void testKeysOfAColdDelta() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertKeysOfAColdDelta(compiler, sqlExecutionContext);
            }
        });
    }

    @Test
    public void testKeysOfAColdDeltaWithSeveralDrivers() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("index-keys", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> assertKeysOfAColdDelta(compiler, context), configuration, LOG));
    }

    @Test
    public void testMemoryLimitFailsTheQueryAlone() throws Exception {
        assertMemoryLeak(() -> {
            createTables("'k' || x", 40_000, 20_000);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT DISTINCT s FROM t")) {
                final StringSink expected = new StringSink();
                print(factory, expected);
                for (long limit : new long[]{1, 1_000}) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    try {
                        print(factory, new StringSink());
                        Assert.fail("limit=" + limit);
                    } catch (CairoException e) {
                        Assert.assertTrue(e.getFlyweightMessage().toString(), e.isOutOfMemory());
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                    final StringSink actual = new StringSink();
                    print(factory, actual);
                    TestUtils.assertEquals(expected, actual);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testNullWithoutTheFlagOfTheColumn() throws Exception {
        // a database of an older version may have NULLs that the flag of the column does not tell of
        assertMemoryLeak(() -> {
            createTables("CASE WHEN x = 990 THEN NULL ELSE 'k' || x % 5 END", 1_000, 100);
            unsetSymbolNullFlag("t", "s");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                assertRows("s\nk1\nk2\nk3\nk4\nk0\n\n", "SELECT DISTINCT s FROM t");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testParallelRead() throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("index-keys", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> assertAllShapes(compiler, context, false), configuration, LOG));
    }

    @Test
    public void testReadEndsWithTheLastKey() throws Exception {
        final AtomicInteger openCount = new AtomicInteger();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (Utf8s.containsAscii(name, "s.pk")) {
                    openCount.incrementAndGet();
                }
                return super.openRO(name);
            }
        };
        assertMemoryLeak(ff, () -> {
            // the first of the 10 partitions has every key and NULL
            createTables("CASE WHEN x % 6 > 0 THEN 'k' || x % 6 END", 1_000, 100);
            assertPartitionsRead(1, "SELECT DISTINCT s FROM t", "s\nk1\nk2\nk3\nk4\nk5\n\n", openCount);
            assertPartitionsRead(1, "SELECT DISTINCT s FROM t LIMIT 5", "s\nk1\nk2\nk3\nk4\nk5\n", openCount);
            execute("DROP TABLE t");
            execute("DROP TABLE plain");
            // only a read of all partitions tells that none has a NULL, which the symbols do not wait for
            createTables("'k' || x % 5", 1_000, 100);
            assertPartitionsRead(10, "SELECT DISTINCT s FROM t", "s\nk1\nk2\nk3\nk4\nk0\n", openCount);
            assertPartitionsRead(1, "SELECT DISTINCT s FROM t LIMIT 5", "s\nk1\nk2\nk3\nk4\nk0\n", openCount);
        });
    }

    @Test
    public void testSerialRead() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertAllShapes(compiler, sqlExecutionContext, true);
            }
        });
    }

    @Test
    public void testEmptyTableWithIntervalFilterReportsZeroSize() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE empty_idx (s SYMBOL INDEX TYPE POSTING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String sql : new String[]{
                        "SELECT DISTINCT s FROM empty_idx WHERE ts IN '2024-01-01'",
                        "SELECT DISTINCT s FROM empty_idx WHERE ts >= '2024-01-01T00:00:00.000000Z' AND ts < '2024-01-02T00:00:00.000000Z'",
                        "SELECT DISTINCT s FROM empty_idx"
                }) {
                    try (RecordCursorFactory factory = select(sql);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertEquals(sql, 0L, cursor.size());
                        Assert.assertFalse(sql, cursor.hasNext());
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    /**
     * Expects from {@code keys} under {@code limit} exactly {@code expectedCount} distinct keys from {@code allExpected}:
     * several drivers put the keys out in any order, so the LIMIT may take any of them.
     */
    private static void assertAnyKeys(String keys, String limit, List<String> allExpected, int expectedCount, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final Set<String> untaken = new HashSet<>(allExpected);
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            final List<String> actual = readKeys(keys + limit, compiler, context);
            Assert.assertEquals(keys + limit, expectedCount, actual.size());
            for (String key : actual) {
                Assert.assertTrue(keys + limit + ": " + key, untaken.remove(key));
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * The delta of the first day adds a NULL and the key z to its rows, which no other day has, and its index has keys only
     * for a caller that tells the timestamps.
     */
    private static void assertKeysOfAColdDelta(SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final CairoEngine engine = context.getCairoEngine();
        // as many computed bytes a row as have the gather of the drivers lower the rows of a morsel to 10,000 under a limit
        final StringSink columns = new StringSink();
        columns.put("s");
        for (int i = 0; i < 12; i++) {
            columns.put(", length(s) * ").put(i + 1).put("_000_000_000 c").put(i);
        }
        engine.execute("CREATE TABLE e AS (SELECT ('v' || x % 100)::SYMBOL s, x::TIMESTAMP ts FROM long_sequence(200_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
        // one stride of the index, and more keys than such a morsel
        for (int others : new int[]{0, 12_000}) {
            engine.execute("CREATE TABLE d (s SYMBOL INDEX TYPE POSTING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("INSERT INTO d VALUES ('a', '1970-01-01T00'), ('b', '1970-01-01T01'), ('c', '1970-01-02T00'), ('d', '1970-01-02T01'), ('a', '1970-01-03T00')", context);
            engine.execute("INSERT INTO d SELECT 'k' || (10_000 + x), (172_800_000_000 + x)::TIMESTAMP FROM long_sequence(" + others + ")", context);
            engine.execute("INSERT INTO d VALUES ('z', '1970-01-04T00'), ('a', '1970-01-05T00')", context);
            engine.execute("ALTER TABLE d DROP PARTITION LIST '1970-01-04'", context);
            DeltaStates.addDelta(engine, "d");
            final StringSink expected = new StringSink();
            expected.put("\na\nb\nc\nd\n");
            for (int i = 1; i <= others; i++) {
                expected.put('k').put(10_000 + i).put('\n');
            }
            expected.put("s\nz\n");
            deltaKeys = new int[]{0, 1, 2, others + 5};
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                context.setQueryEngine(QueryEngine.BATCH);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8L << 20);
                for (String sql : new String[]{
                        "SELECT DISTINCT s FROM d",
                        "SELECT " + columns + " FROM (SELECT DISTINCT s FROM d) UNION ALL SELECT " + columns + " FROM e WHERE s = 'none'",
                }) {
                    final StringSink actual = new StringSink();
                    TestUtils.printSql(compiler, context, sql, actual);
                    TestUtils.assertEquals(sql, expected, sortedFirstColumn(actual));
                }
            } finally {
                context.setQueryEngine(previousEngine);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                engine.releaseAllReaders();
                deltaKeys = null;
            }
            engine.execute("DROP TABLE d", context);
        }
    }

    private static void assertAllShapes(SqlCompiler compiler, SqlExecutionContext context, boolean isSerial) throws SqlException {
        // the keys, the rows and the rows of an hour: ranges of 256 keys or all at once, a few partitions or many, keys that
        // each partition has and keys that one has
        final Object[][] shapes = {
                {"'k' || x % 5", 1_000, 10},
                {"'k' || x % 1_000", 16_000, 200},
                {"'k' || x % 256", 16_000, 200},
                {"CASE WHEN x % 7 = 0 THEN NULL ELSE 'k' || x % 1_000 END", 16_000, 200},
                {"'k' || x", 40_000, 20_000},
                {"CASE WHEN x > 39_990 THEN NULL ELSE 'k' || x / 3 END", 40_000, 400},
                {"NULL", 1_000, 100},
                {"'k'", 0, 1},
        };
        for (int shapeIdx = 0; shapeIdx < shapes.length; shapeIdx++) {
            final Object[] shape = shapes[shapeIdx];
            final int rows = (int) shape[1];
            final int hourRows = (int) shape[2];
            createTables(context, (String) shape[0], rows, hourRows);
            assertTableShapes(compiler, context, isSerial, shapeIdx, rows, hourRows);
            // the first half of the partitions, whose keys come behind those of the others
            if (rows > 0) {
                final long half = rows / 2 * (3_600_000_000L / hourRows);
                context.getCairoEngine().execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < " + half, context);
                assertTableShapes(compiler, context, isSerial, shapeIdx, rows, hourRows);
            }
            context.getCairoEngine().execute("DROP TABLE t", context);
            context.getCairoEngine().execute("DROP TABLE plain", context);
        }
    }

    /**
     * Expects {@code expected} from {@code sql} on the batch engine, which opens the indexes of {@code count} partitions, as
     * {@code openCount} tells.
     */
    private static void assertPartitionsRead(int count, String sql, String expected, AtomicInteger openCount) throws SqlException {
        engine.releaseAllReaders();
        engine.releaseAllWriters();
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            openCount.set(0);
            assertRows(expected, sql);
            Assert.assertEquals(sql, count, openCount.get());
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    private static void assertRows(CharSequence expected, String sql) throws SqlException {
        final StringSink actual = new StringSink();
        try (RecordCursorFactory factory = select(sql)) {
            print(factory, actual);
        }
        TestUtils.assertEquals(sqlExecutionContext.getQueryEngine() + ": " + sql, expected, actual);
    }

    private static void assertTableShapes(
            SqlCompiler compiler,
            SqlExecutionContext context,
            boolean isSerial,
            int shapeIdx,
            int rows,
            int hourRows
    ) throws SqlException {
        final String[] filters = {
                "",
                " WHERE ts IN '1970-01-01T02'",
                " WHERE ts >= '1970-01-01T01:30' AND ts < '1970-01-03T07:10'",
                " WHERE ts > '1980-01-01'",
        };
        final long[] filterLo = {
                Long.MIN_VALUE,
                2L * 3_600_000_000L,
                (3600L + 30L * 60L) * 1_000_000L,
                10L * 365L * 86_400_000_000L,
        };
        final long[] filterHi = {
                Long.MAX_VALUE,
                3L * 3_600_000_000L,
                ((2L * 24L + 7L) * 3600L + 10L * 60L) * 1_000_000L,
                Long.MAX_VALUE,
        };
        final String[] limits = {"", " LIMIT 5", " LIMIT 300, 310", " LIMIT -3"};

        for (String column : new String[]{"s", "late"}) {
            final boolean isLate = column.equals("late");
            for (int f = 0; f < filters.length; f++) {
                final String filter = filters[f];
                final String keys = "SELECT DISTINCT " + column + " FROM t" + filter;
                final QueryEngine prev = context.getQueryEngine();
                final StringSink plan = new StringSink();
                context.setQueryEngine(QueryEngine.BATCH);
                try {
                    TestUtils.printSql(compiler, context, "EXPLAIN " + keys, plan);
                } finally {
                    context.setQueryEngine(prev);
                }
                TestUtils.assertContains(plan, "Distinct Index Scan");

                final List<String> dictOrder = expectedDistinctKeys(shapeIdx, rows, hourRows, isLate, filterLo[f], filterHi[f]);
                final List<String> sortedOrder = new ArrayList<>(dictOrder);
                Collections.sort(sortedOrder);
                final String expectedSorted = formatKeys(column, sortedOrder);
                assertBatchTwice(keys + " ORDER BY 1", expectedSorted, compiler, context);
                // Indexed scan must also match the non-indexed plain copy on the batch engine.
                assertBatchTwice(keys.replace("FROM t", "FROM plain") + " ORDER BY 1", expectedSorted, compiler, context);

                for (String limit : limits) {
                    final List<String> sliced = sliceLimit(dictOrder, limit);
                    if (isSerial) {
                        assertBatchTwice(keys + limit, formatKeys(column, sliced), compiler, context);
                    } else {
                        assertAnyKeys(keys, limit, dictOrder, sliced.size(), compiler, context);
                    }
                }
            }
        }
    }

    /**
     * Expects {@code expected} from {@code sql} on the batch engine, across two executions of the same factory.
     */
    private static void assertBatchTwice(String sql, String expected, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            for (int i = 0; i < 2; i++) {
                final StringSink actual = new StringSink();
                try (RecordCursor cursor = factory.getCursor(context)) {
                    CursorPrinter.println(cursor, factory.getMetadata(), actual);
                }
                TestUtils.assertEquals(sql, expected, actual);
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static String evalShapeKey(int shapeIdx, int x) {
        return switch (shapeIdx) {
            case 0 -> "k" + (x % 5);
            case 1 -> "k" + (x % 1_000);
            case 2 -> "k" + (x % 256);
            case 3 -> x % 7 == 0 ? null : "k" + (x % 1_000);
            case 4 -> "k" + x;
            case 5 -> x > 39_990 ? null : "k" + (x / 3);
            case 6 -> null;
            case 7 -> "k";
            default -> throw new IllegalArgumentException("shape=" + shapeIdx);
        };
    }

    /**
     * Computes distinct values for {@code column} under {@code [tsLo, tsHi)} in symbol dictionary order, with NULL
     * (represented as empty string) last.
     */
    private static List<String> expectedDistinctKeys(int shapeIdx, int rows, int hourRows, boolean isLate, long tsLo, long tsHi) {
        final int half = rows / 2;
        final long step = 3_600_000_000L / hourRows;
        final Map<String, Integer> dict = new LinkedHashMap<>();
        final List<String> dictValues = new ArrayList<>();
        for (int x = isLate ? half + 1 : 1; x <= rows; x++) {
            final String val = evalShapeKey(shapeIdx, x);
            if (val != null && !dict.containsKey(val)) {
                dict.put(val, dictValues.size());
                dictValues.add(val);
            }
        }
        final boolean[] present = new boolean[dictValues.size()];
        boolean hasNull = false;
        for (int x = 1; x <= rows; x++) {
            final long ts = (x - 1L) * step;
            if (ts < tsLo || ts >= tsHi) {
                continue;
            }
            final String val = (isLate && x <= half) ? null : evalShapeKey(shapeIdx, x);
            if (val == null) {
                hasNull = true;
            } else {
                present[dict.get(val)] = true;
            }
        }
        final List<String> out = new ArrayList<>();
        for (int i = 0; i < dictValues.size(); i++) {
            if (present[i]) {
                out.add(dictValues.get(i));
            }
        }
        if (hasNull) {
            out.add("");
        }
        return out;
    }

    private static String formatKeys(String column, List<String> keys) {
        final StringBuilder sb = new StringBuilder();
        sb.append(column).append('\n');
        for (String key : keys) {
            sb.append(key).append('\n');
        }
        return sb.toString();
    }

    private static List<String> sliceLimit(List<String> keys, String limit) {
        final int n = keys.size();
        return switch (limit) {
            case "" -> keys;
            case " LIMIT 5" -> keys.subList(0, Math.min(5, n));
            case " LIMIT 300, 310" -> keys.subList(Math.min(300, n), Math.min(310, n));
            case " LIMIT -3" -> keys.subList(Math.max(0, n - 3), n);
            default -> throw new IllegalArgumentException("limit=" + limit);
        };
    }

    private static void createTables(String key, int rows, int hourRows) throws SqlException {
        createTables(sqlExecutionContext, key, rows, hourRows);
    }

    /**
     * Creates the table t of {@code rows} rows, {@code hourRows} in each partition, whose column s has the values of
     * {@code key} and a posting index, and whose column late has them, too, but only in the second half of the rows. The
     * table plain has the same rows and no index.
     */
    private static void createTables(SqlExecutionContext context, String key, int rows, int hourRows) throws SqlException {
        final String columns = "SELECT (" + key + ")::SYMBOL s, ((x - 1) * " + 3_600_000_000L / hourRows + ")::TIMESTAMP ts";
        final String halves = " FROM long_sequence(" + rows + ") WHERE x ";
        final int half = rows / 2;
        for (String table : new String[]{"t", "plain"}) {
            final String index = table.equals("t") ? " INDEX TYPE POSTING" : "";
            for (String ddl : new String[]{
                    "CREATE TABLE " + table + " (s SYMBOL" + index + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL",
                    "INSERT INTO " + table + " " + columns + halves + "<= " + half,
                    "ALTER TABLE " + table + " ADD COLUMN late SYMBOL" + index,
                    "INSERT INTO " + table + " " + columns + ", (" + key + ")::SYMBOL late" + halves + "> " + half,
            }) {
                context.getCairoEngine().execute(ddl, context);
            }
        }
    }

    private static void print(RecordCursorFactory factory, StringSink sink) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
    }

    /**
     * The keys that {@code sql} returns, NULL as an empty one.
     */
    private static List<String> readKeys(String sql, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        final StringSink rows = new StringSink();
        TestUtils.printSql(compiler, context, sql, rows);
        return rows.toString().lines().skip(1).toList();
    }

    /**
     * The first column of the printed rows {@code rows}, their header included, in ascending order.
     */
    private static StringSink sortedFirstColumn(StringSink rows) {
        final StringSink sorted = new StringSink();
        rows.toString().lines().map(row -> row.split("\t", 2)[0]).sorted().forEach(value -> sorted.put(value).put('\n'));
        return sorted;
    }

    /**
     * The index of the first partition with its delta, which has the {@link #deltaKeys}.
     */
    private static final class DeltaIndex extends DeltaStates.Index {

        @Override
        public int collectDistinctKeysInRange(
                DirectBitSet foundKeys,
                long rowLo,
                long rowHi,
                long timestampLo,
                long timestampHi,
                SqlExecutionCircuitBreaker circuitBreaker
        ) {
            int newlyFound = 0;
            for (int key : deltaKeys) {
                if (!foundKeys.getAndSet(key)) {
                    newlyFound++;
                }
            }
            return newlyFound;
        }
    }
}
