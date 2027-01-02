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
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.vm.api.MemoryCR;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.PlanAnalysis.Metric;
import io.questdb.griffin.batch.scan.ReadPathPolicy;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Chars;
import io.questdb.std.Numbers;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.CustomisableRunnable;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.regex.Pattern;

/**
 * The batch engine chooses how each scan of a plan reads its table through {@link ReadPathPolicy}: through the mapped
 * page frames of the table, or with explicit reads of its column files. Each shape below reaches one reason of the
 * policy, and the test asserts the path and the reason of every scan each execution of the plan builds, as the test
 * hook of the builds reports them, against the paths the policy specifies: the scans of the plan's first execution,
 * which its generation builds, and those of an execution the plan builds for a concurrent cursor. A scan that some
 * code built other than from its read path would go unreported, or would report a path it does not read in. EXPLAIN
 * shows each explicit read, the scans of the segments read the column files exactly where an explicit read is
 * reported, and the rows match the independently derived expected results.
 */
public class ReadPathPolicyTest extends AbstractCairoTest {
    private static final String EXPLICIT = "EXPLICIT READ_MODE";
    private static final Pattern TOUCH_OUTPUT = Pattern.compile(
            "^touch\\n\\{\"data_pages\": (\\d+), \"index_key_pages\":0, \"index_values_pages\": 0}\\n$"
    );

    @Test
    public void testExplicitReadModeChoosesThePathOfEachScan() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        assertReadPaths(true);
    }

    @Test
    public void testDirectIoConfigReportsDirectIoInExplain() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "direct_io");
        assertReadPaths(true);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE d AS (SELECT x, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final StringSink explain = new StringSink();
                printSql("EXPLAIN SELECT sum(x) FROM d", explain);
                TestUtils.assertContains(explain, "read: direct_io");
                TestUtils.assertNotContains(explain, "read: io\n");

                final StringSink analyzed = new StringSink();
                printSql("EXPLAIN ANALYZE SELECT sum(x) FROM d", analyzed);
                TestUtils.assertContains(analyzed, "read mode: direct_io (native)");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMappedReadModeMapsEveryScan() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
        assertReadPaths(false);
    }

    /**
     * Asserts that an execution of {@code sql} builds the scans of {@code expected}, in any order, each the path and
     * the reason the policy chose for a scan; see {@link #assertReadPaths(boolean)}.
     */
    private static void assertReadPaths(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context, String sql,
                                        @Nullable CharSequence expectedRows, String... expected)
            throws Exception {
        assertReadPaths(engine, compiler, context, sql, expectedRows, false, false, expected);
    }

    /**
     * As {@link #assertReadPaths(CairoEngine, SqlCompiler, SqlExecutionContext, String, CharSequence, String...)}, for a shape whose
     * scan reads through an index with {@code isIndexRead}, which may choose to scan the frames instead as it opens.
     */
    private static void assertReadPaths(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context, String sql,
                                        @Nullable CharSequence expectedRows, boolean isIndexRead,
                                        String... expected) throws Exception {
        assertReadPaths(engine, compiler, context, sql, expectedRows, isIndexRead, false, expected);
    }

    private static void assertReadPaths(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context, String sql,
                                        @Nullable CharSequence expectedRows, boolean isIndexRead,
                                        boolean isExternalParquetIo, String... expected) throws Exception {
        final List<String> built = Collections.synchronizedList(new ArrayList<>());
        final List<String> expectedBuilds = sorted(expected);
        int explicitCount = 0;
        for (String read : expected) {
            explicitCount += read.equals(EXPLICIT) ? 1 : 0;
        }
        final QueryEngine previousEngine = context.getQueryEngine();
        engine.getBatchTestHooks().setCompileObserver(new Builds(built));
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            final StringSink plan = new StringSink();
            TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
            final String expectedReadDetail = engine.getConfiguration().getBatchReadMode().isDirectIo() ? "read: direct_io" : "read: io";
            Assert.assertEquals(sql + '\n' + plan, explicitCount, count(plan, expectedReadDetail));
            built.clear();
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                Assert.assertEquals(sql + ": first execution", expectedBuilds, sorted(built));
                built.clear();
                final PlanAnalysis evidence;
                try (
                        RecordCursor first = factory.getCursor(context);
                        BatchMetrics metrics = BatchMetrics.open();
                        RecordCursor concurrent = factory.getCursor(context)
                ) {
                    Assert.assertEquals(sql + ": concurrent execution", expectedBuilds, sorted(built));
                    if (expectedRows != null) {
                        TestUtils.assertCursor(expectedRows, first, factory.getMetadata(), true, new StringSink());
                        if (!isIndexRead) {
                            Assert.assertFalse(sql, first.isUsingIndex());
                        }
                        TestUtils.assertCursor(expectedRows, concurrent, factory.getMetadata(), true, new StringSink());
                    } else {
                        // touch() reports OS page counts, which vary by platform page size (4 KiB vs 16 KiB).
                        final StringSink firstSink = new StringSink();
                        CursorPrinter.println(first, factory.getMetadata(), firstSink);
                        final java.util.regex.Matcher matcher = TOUCH_OUTPUT.matcher(firstSink.toString());
                        Assert.assertTrue(sql + ": unexpected touch() output: " + firstSink, matcher.matches());
                        if (!sql.contains("read_parquet")) {
                            Assert.assertTrue(sql + ": expected positive data_pages: " + firstSink, Long.parseLong(matcher.group(1)) > 0);
                        }
                        if (!isIndexRead) {
                            Assert.assertFalse(sql, first.isUsingIndex());
                        }
                        TestUtils.assertCursor(firstSink, concurrent, factory.getMetadata(), true, new StringSink());
                    }
                    evidence = metrics.metrics();
                }
                if (explicitCount > 0) {
                    Assert.assertTrue(sql + " reads the column files", evidence.getMetric(Metric.DECODE_WINDOWS) > 0);
                } else if (isExternalParquetIo) {
                    // P0-16b: external read_parquet() always reads via explicit pread I/O (never mmap)
                    // so external file truncation cannot SIGBUS the server.
                    Assert.assertTrue(sql + " reads external parquet via explicit I/O", evidence.getMetric(Metric.DECODE_WINDOWS) > 0);
                    Assert.assertTrue(sql + " reads external parquet bytes via pread", evidence.getMetric(Metric.READ_BYTES) > 0);
                } else {
                    Assert.assertEquals(sql + " reads no column file", 0, evidence.getMetric(Metric.READ_BYTES));
                }
            }
        } finally {
            engine.getBatchTestHooks().setCompileObserver(null);
            context.setQueryEngine(previousEngine);
        }
    }

    private static String expectedAsofJoin() {
        final StringSink sink = new StringSink();
        sink.put("a\tb\n");
        for (int a = 1; a <= 10_000; a++) {
            final long b = a < 7 ? Numbers.LONG_NULL : Math.min(1_000L, a / 7L);
            sink.put(a).put('\t').put(b).put('\n');
        }
        return sink.toString();
    }

    private static String expectedHorizonJoin() {
        final StringSink sink = new StringSink();
        sink.put("a\toffset\tb\n");
        for (int a = 1; a <= 10_000; a++) {
            for (int offSec : new int[]{-30, 0}) {
                final int target = a + offSec;
                final long b = target < 7 ? Numbers.LONG_NULL : Math.min(1_000L, target / 7L);
                sink.put(a).put('\t').put(offSec * 1_000_000L).put('\t').put(b).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedLatestOnK1K2(String[] tSymbols) {
        int lastK1 = -1;
        int lastK2 = -1;
        for (int a = 10_000; a >= 1 && (lastK1 < 0 || lastK2 < 0); a--) {
            if (a % 3 != 0) {
                continue;
            }
            final String s = tSymbols[a - 1];
            if (lastK1 < 0 && "k1".equals(s)) {
                lastK1 = a;
            } else if (lastK2 < 0 && "k2".equals(s)) {
                lastK2 = a;
            }
        }
        final StringSink sink = new StringSink();
        sink.put("s\ta\tts\n");
        final int firstA = Math.min(lastK1, lastK2);
        final int secondA = Math.max(lastK1, lastK2);
        if (firstA > 0) {
            sink.put(tSymbols[firstA - 1]).put('\t').put(firstA).put('\t');
            MicrosFormatUtils.appendDateTimeUSec(sink, firstA * 1_000_000L);
            sink.put('\n');
        }
        if (secondA > 0 && secondA != firstA) {
            sink.put(tSymbols[secondA - 1]).put('\t').put(secondA).put('\t');
            MicrosFormatUtils.appendDateTimeUSec(sink, secondA * 1_000_000L);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedRange(String column, int from, int to) {
        final StringSink sink = new StringSink();
        sink.put(column).put('\n');
        for (int i = from; i <= to; i++) {
            sink.put(i).put('\n');
        }
        return sink.toString();
    }

    private static String expectedTop5000ByMod7() {
        final StringSink sink = new StringSink();
        sink.put("a\tts\n");
        for (int rem = 0; rem < 7; rem++) {
            for (int a = 5_001; a <= 10_000; a++) {
                if (a % 7 == rem) {
                    sink.put(a).put('\t');
                    MicrosFormatUtils.appendDateTimeUSec(sink, a * 1_000_000L);
                    sink.put('\n');
                }
            }
        }
        return sink.toString();
    }

    private static String expectedWhereSymbolK1(String[] tSymbols) {
        final StringSink sink = new StringSink();
        sink.put("a\n");
        for (int a = 1; a <= tSymbols.length; a++) {
            if ("k1".equals(tSymbols[a - 1])) {
                sink.put(a).put('\n');
            }
        }
        return sink.toString();
    }

    private static String expectedWindowJoin() {
        final StringSink sink = new StringSink();
        sink.put("a\ts\n");
        for (int a = 1; a <= 10_000; a++) {
            final long lo = a - 10L;
            final long hi = a;
            int bLo = lo <= 7 ? 1 : (int) Math.min(1_001L, (lo + 6) / 7);
            final int bHi = hi < 7 ? 0 : (int) Math.min(1_000L, hi / 7);
            if ((bLo > bHi || bLo * 7L > lo) && bLo > 1) {
                bLo--;
            }
            long sum = Numbers.LONG_NULL;
            if (bLo <= bHi) {
                sum = 0;
                for (int b = bLo; b <= bHi; b++) {
                    sum += b;
                }
            }
            sink.put(a).put('\t').put(sum).put('\n');
        }
        return sink.toString();
    }

    private static String[] readSymbolColumn(CairoEngine engine, String tableName, int rowCount) {
        final String[] symbols = new String[rowCount];
        try (TableReader reader = engine.getReader(tableName)) {
            final SymbolMapReader symReader = reader.getSymbolMapReader(0);
            int row = 0;
            for (int p = 0, np = reader.getPartitionCount(); p < np; p++) {
                final long count = reader.openPartition(p);
                final MemoryCR col = reader.getColumn(TableReader.getPrimaryColumnIndex(reader.getColumnBase(p), 0));
                for (long r = 0; r < count; r++) {
                    final int key = col.getInt(r * Integer.BYTES);
                    symbols[row++] = key == SymbolTable.VALUE_IS_NULL ? null : Chars.toString(symReader.valueOf(key));
                }
            }
            Assert.assertEquals(rowCount, row);
        }
        return symbols;
    }

    private static int count(CharSequence text, String part) {
        int count = 0;
        for (int i = Chars.indexOf(text, 0, text.length(), part); i >= 0; i = Chars.indexOf(text, i + part.length(), text.length(), part)) {
            count++;
        }
        return count;
    }

    private static void runParallel(CustomisableRunnable runnable) throws Exception {
        assertMemoryLeak(() -> executeWithPool(new TestWorkerPool("read-path", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST), runnable));
    }

    private static List<String> sorted(String... reads) {
        final List<String> list = new ArrayList<>(List.of(reads));
        Collections.sort(list);
        return list;
    }

    private static List<String> sorted(List<String> reads) {
        final List<String> list;
        synchronized (reads) {
            list = new ArrayList<>(reads);
        }
        Collections.sort(list);
        return list;
    }

    private static void writeParquet(CairoEngine engine, String table, String file) throws Exception {
        if (inputRoot == null) {
            inputRoot = temp.newFolder().getAbsolutePath();
        }
        try (Path path = new Path(); PartitionDescriptor descriptor = new PartitionDescriptor(); TableReader reader = engine.getReader(table)) {
            PartitionEncoder.populateFromTableReader(reader, descriptor, 0);
            PartitionEncoder.encodeWithOptions(descriptor, path.of(inputRoot).concat(file), ParquetCompression.COMPRESSION_UNCOMPRESSED,
                    true, false, 0, 0, ParquetVersion.PARQUET_VERSION_V1, 0.0);
        }
    }

    /**
     * Asserts the paths of the scans of each shape, which read explicitly where {@code isExplicitReadMode} and nothing
     * requires the frames of a scan, and map every scan otherwise, for the reason that the read mode decides it.
     */
    private void assertReadPaths(boolean isExplicitReadMode) throws Exception {
        runParallel((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT rnd_symbol('k1', 'k2', 'k3') s, x a, 'v' || x v, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(10_000)
                    ), INDEX(s) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("CREATE TABLE u AS (SELECT x b, (x * 7_000_000)::TIMESTAMP ts FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE p AS (SELECT x a, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("ALTER TABLE p CONVERT PARTITION TO PARQUET LIST '1970-01-01T00'", context);
            engine.execute("CREATE TABLE c AS (SELECT * FROM p) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("ALTER TABLE c CONVERT PARTITION TO PARQUET LIST '1970-01-01T00'", context);
            try (TableWriter writer = engine.getWriter(engine.verifyTableName("c"), "test")) {
                // the partition has no file of its own any more
                writer.getTxWriter().setPartitionRemote(0, true);
                writer.getTxWriter().setPartitionParquetGenerated(0, false);
                writer.bumpPartitionTableVersion();
            }
            engine.execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", context);
            engine.execute("CREATE TABLE e AS (SELECT x, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(1_000))", context);
            writeParquet(engine, "e", "e.parquet");
            context.getBindVariableService().clear();
            context.getBindVariableService().setTimestamp("lo", 3_600_000_000L);
            final String[] tSymbols = readSymbolColumn(engine, "t", 10_000);
            final String allA = expectedRange("a", 1, 10_000);
            final String hour1A = expectedRange("a", 3_600, 7_199);
            final String geLoA = expectedRange("a", 3_600, 10_000);
            final String top5000ByMod7 = expectedTop5000ByMod7();
            final String explicit = isExplicitReadMode ? EXPLICIT : "MAPPED READ_MODE";
            final String mapped = "MAPPED READ_MODE";

            assertReadPaths(engine, compiler, context, "SELECT a FROM t", allA, explicit);
            assertReadPaths(engine, compiler, context, "SELECT a FROM t WHERE ts IN '1970-01-01T01'", hour1A, explicit);
            assertReadPaths(engine, compiler, context, "SELECT a FROM t WHERE ts >= :lo", geLoA, explicit);
            assertReadPaths(engine, compiler, context, "SELECT a FROM t WHERE s = 'k1'", expectedWhereSymbolK1(tSymbols), true, isExplicitReadMode ? "MAPPED INDEX_READ" : mapped);
            // the drivers of a latest read through the index evaluate the residual on the candidates the index selects
            assertReadPaths(engine, compiler, context, "SELECT s, a, ts FROM t WHERE s IN ('k1', 'k2') AND a % 3 = 0 LATEST ON ts PARTITION BY s",
                    expectedLatestOnK1K2(tSymbols), true, isExplicitReadMode ? "MAPPED INDEX_READ" : mapped);
            // the partitions of the table are read as the files of each allow
            assertReadPaths(engine, compiler, context, "SELECT a FROM p", allA, explicit);
            // but only the frames of the table reader find the file of one that cold storage serves
            assertReadPaths(engine, compiler, context, "SELECT a FROM c", allA, isExplicitReadMode ? "MAPPED CATALOG_PARTITIONS" : mapped);
            assertReadPaths(engine, compiler, context, "SELECT a FROM t WHERE ts > CASE WHEN wait_wal_table('waiting') THEN 10::TIMESTAMP END",
                    allA, isExplicitReadMode ? "MAPPED WAITING_INTERVALS" : mapped);
            // the partial groups of first and last know the morsels of their values, which every read keeps in order
            assertReadPaths(engine, compiler, context, "SELECT first(a), last(a) FROM t", "first\tlast\n1\t10000\n", explicit);
            // the drivers find the first observation, which anchors their grids, in the rows that they read
            assertReadPaths(engine, compiler, context, "SELECT ts, sum(a) FROM t SAMPLE BY 1h ALIGN TO FIRST OBSERVATION",
                    """
                            ts\tsum
                            1970-01-01T00:00:01.000000Z\t6481800
                            1970-01-01T01:00:01.000000Z\t19441800
                            1970-01-01T02:00:01.000000Z\t24081400
                            """, explicit);
            // the sort of a scan from the last row to the first breaks the ties of its keys by the row ids of the frames,
            // after the segment chose the read of the scan, and the late read of the filter's
            assertReadPaths(engine, compiler, context, "SELECT a, ts FROM (SELECT a, ts FROM t ORDER BY ts DESC LIMIT 5_000) ORDER BY a % 7, a",
                    top5000ByMod7, isExplicitReadMode ? "MAPPED SCAN_FRAMES" : mapped);
            assertReadPaths(engine, compiler, context, "SELECT a, ts FROM (SELECT a, ts FROM t WHERE a > 5 ORDER BY ts DESC LIMIT 5_000) ORDER BY a % 7, a",
                    top5000ByMod7, isExplicitReadMode ? "MAPPED SCAN_FRAMES" : mapped);
            // touch() faults in the pages of the frames of its sub-query
            assertReadPaths(engine, compiler, context, "SELECT touch(SELECT a, ts FROM t)", null, isExplicitReadMode ? "MAPPED PAGE_FRAME_CONSUMER" : mapped);
            // the drivers of the ASOF join read the master as a segment does, and its lookup the frames of its table
            final String joinFrames = isExplicitReadMode ? "MAPPED JOIN_FRAMES" : mapped;
            assertReadPaths(engine, compiler, context, "SELECT t.a, u.b FROM t ASOF JOIN u", expectedAsofJoin(), explicit, joinFrames);
            // the drivers of a parallel WINDOW JOIN read the master as a segment does, and the slave's frames themselves
            assertReadPaths(engine, compiler, context, "SELECT t.a, sum(u.b) s FROM t WINDOW JOIN u RANGE BETWEEN 10 seconds PRECEDING AND CURRENT ROW",
                    expectedWindowJoin(), explicit, joinFrames);
            // and so do the drivers of a parallel HORIZON JOIN, which look up the frames of the slave themselves
            assertReadPaths(engine, compiler, context, "SELECT t.a, h.offset, u.b FROM t HORIZON JOIN u RANGE FROM -30s TO 0s STEP 30s AS h",
                    expectedHorizonJoin(), explicit, joinFrames);
            assertReadPaths(engine, compiler, context, "SELECT x FROM read_parquet('e.parquet')", expectedRange("x", 1, 1_000), false, true, explicit);
            assertReadPaths(engine, compiler, context, "SELECT touch(SELECT x FROM read_parquet('e.parquet'))",
                    null, isExplicitReadMode ? "MAPPED PAGE_FRAME_CONSUMER" : mapped);

            // runtime intervals whose bounds keep no template, which each execution extracts again, read as those that
            // build from their template
            engine.getBatchTestHooks().setIntervalTemplatesDeclined(true);
            try {
                assertReadPaths(engine, compiler, context, "SELECT a FROM t WHERE ts >= :lo", geLoA, explicit);
            } finally {
                engine.getBatchTestHooks().setIntervalTemplatesDeclined(false);
            }
            context.setPartitionFormatChangeTolerated(true);
            try {
                assertReadPaths(engine, compiler, context, "SELECT a FROM t", allA, isExplicitReadMode ? "MAPPED FORMAT_CHANGE_TOLERATED" : mapped);
            } finally {
                context.setPartitionFormatChangeTolerated(false);
            }

            // an UPDATE writes the rows that the row ids of the frames of its scan name
            final List<String> built = Collections.synchronizedList(new ArrayList<>());
            engine.getBatchTestHooks().setCompileObserver(new Builds(built));
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                engine.execute("UPDATE u SET b = b + 1_000 WHERE b > 500", context);
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                context.setQueryEngine(previousEngine);
            }
            Assert.assertEquals(sorted(isExplicitReadMode ? "MAPPED ROW_IDS" : mapped), sorted(built));
            final StringSink updated = new StringSink();
            TestUtils.printSql(compiler, context, "SELECT count(), min(b), max(b) FROM u WHERE b > 1_000", updated);
            TestUtils.assertEquals("count\tmin\tmax\n500\t1501\t2000\n", updated);
        });
    }

    /**
     * Records the path and the reason of each scan that a build of an execution builds, see
     * {@link BatchTestHooks.CompileObserver#onScanBuild}.
     */
    private record Builds(List<String> built) implements BatchTestHooks.CompileObserver {
        @Override
        public void onGenerate() {
        }

        @Override
        public void onScanBuild(ReadPathPolicy.Path path, ReadPathPolicy.Reason reason) {
            built.add(path.name() + ' ' + reason.name());
        }
    }
}
