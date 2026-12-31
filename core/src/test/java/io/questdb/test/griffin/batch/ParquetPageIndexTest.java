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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.read.FileTask;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.CustomisableRunnable;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongPredicate;
import java.util.stream.Stream;

import static io.questdb.cairo.TableUtils.PARQUET_PARTITION_NAME;

/**
 * End-to-end integration tests for Parquet Page Index ({@code ColumnIndex} + {@code OffsetIndex})
 * page-level pruning, O(1) page seek / 1-round explicit IO, and multi-core intra-row-group
 * page-aligned parallel slicing across {@code mmap}, {@code io}, and {@code direct_io}, and across
 * both {@code _pm}-backed table partitions and {@code read_parquet()} external files.
 */
@RunWith(Parameterized.class)
public class ParquetPageIndexTest extends AbstractCairoTest {
    private final boolean isDirect;
    private final String readMode;

    public ParquetPageIndexTest(String readMode, boolean isDirect) {
        this.readMode = readMode;
        this.isDirect = isDirect;
    }

    @Parameterized.Parameters(name = "mode={0},direct={1}")
    public static Collection<Object[]> data() {
        return Arrays.asList(new Object[][]{
                {"mmap", false},
                {"io", false},
                {"io", true},
        });
    }

    @Override
    @Before
    public void setUp() {
        super.setUp();
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, isDirect ? "direct_io" : readMode);
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 2);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_DATA_PAGE_SIZE, 4_096);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "snappy");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_MIN_COMPRESSION_RATIO, "0.0");
        engine.getBatchTestHooks().setSmallDataShared(true);
        inputRoot = root;
    }

    @Override
    @After
    public void tearDown() throws Exception {
        setProperty(PropertyKey.CAIRO_PARQUET_PAGE_INDEX_MIN_SLICE_ROWS, ParquetMetaFileReader.DEFAULT_MIN_SLICE_ROWS);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_MIN_COMPRESSION_RATIO, "1.2");
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        super.tearDown();
    }

    @Test
    public void testPagePruningRangeEqualityNullsAndDisjointEmptyRg() throws Exception {
        for (boolean isWal : new boolean[]{false, true}) {
            final String walClause = isWal ? "WAL" : "BYPASS WAL";
            final String tbl = isWal ? "pi_prune_wal" : "pi_prune_nowal";
            assertMemoryLeak(() -> {
                execute(
                        "CREATE TABLE " + tbl + " ("
                                + "ts TIMESTAMP, "
                                + "k LONG PARQUET(PLAIN), "
                                + "rev LONG PARQUET(PLAIN), "
                                + "d DOUBLE PARQUET(PLAIN), "
                                + "s VARCHAR, "
                                + "payload VARCHAR"
                                + ") TIMESTAMP(ts) PARTITION BY DAY " + walClause
                );
                // 20,000 rows in 1 row group (~40 pages per column):
                // - k ascends monotonically 1..20_000 (tight per-page min/max)
                // - rev descends monotonically 20_000..1 (so k <= 2_000 AND rev <= 2_000 is disjoint across pages
                //   even though RG-level min/max [1, 20_000] covers both!)
                // - d has NULLs only on rows 1..1_000, -0.0 on rows 5_000..5_010, finite values elsewhere
                // - s has monotone strings + 4-byte UTF-8 prefix on rows 18_000..18_050
                execute(
                        "INSERT INTO " + tbl + " "
                                + "SELECT ('2024-01-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP, "
                                + "  x, "
                                + "  20_001 - x, "
                                + "  CASE WHEN x <= 1_000 THEN NULL WHEN x BETWEEN 5_000 AND 5_010 THEN -0.0 ELSE x * 0.25 END, "
                                + "  CASE WHEN x <= 1_000 THEN NULL WHEN x BETWEEN 18_000 AND 18_050 THEN '𝄞_' || lpad(x::VARCHAR, 5, '0') "
                                + "       ELSE 'str_' || lpad(x::VARCHAR, 5, '0') END, "
                                + "  rpad('p_' || x, 128, 'x') "
                                + "FROM long_sequence(20_000)"
                );
                execute(
                        "INSERT INTO " + tbl + " VALUES ('2024-01-02T00:00:00.000000Z', 999_999, 0, 1.0, 'tail', 'tail')"
                );
                if (isWal) {
                    drainWalQueue();
                }
                execute("ALTER TABLE " + tbl + " CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
                if (isWal) {
                    drainWalQueue();
                }

                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    final SqlExecutionContext context = sqlExecutionContext;
                    final String baseWhere = "WHERE ts IN '2024-01-01'";
                    final StringSink expectedFull = new StringSink();
                    expectedFull.put("k\trev\td\ts\tpayload\n");
                    for (long x = 1; x <= 20_000; x++) {
                        expectedFull.put(x).put('\t').put(20_001 - x).put('\t');
                        if (x <= 1_000) {
                            expectedFull.put("null\t\t");
                        } else {
                            expectedFull.put(x <= 5_010 && x >= 5_000 ? -0.0 : x * 0.25).put('\t');
                            expectedFull.put(x >= 18_000 && x <= 18_050 ? "𝄞_" : "str_").put(lpad5(x)).put('\t');
                        }
                        expectedFull.put(rpad("p_" + x, 128, 'x')).put('\n');
                    }
                    final PlanAnalysis fullEv = readEvidence(compiler, context,
                            "SELECT k, rev, d, s, payload FROM " + tbl + " " + baseWhere, expectedFull);
                    final long fullPages = fullEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
                    final long fullRead = fullEv.getMetric(PlanAnalysis.Metric.READ_BYTES);
                    Assert.assertTrue("expected multi-page Parquet RG, decompressed=" + fullPages,
                            fullPages >= 20);

                    // 1. Selective range filter (hits ~1-2 pages out of ~40) -- forward AND backward!
                    final StringSink expectedRangeFwd = new StringSink();
                    expectedRangeFwd.put("k\ts\tpayload\n");
                    for (long x = 10_000; x <= 10_100; x++) {
                        expectedRangeFwd.put(x).put("\tstr_").put(lpad5(x)).put('\t').put(rpad("p_" + x, 128, 'x')).put('\n');
                    }
                    final StringSink expectedRangeBwd = new StringSink();
                    expectedRangeBwd.put("k\ts\tpayload\n");
                    for (long x = 10_100; x >= 10_000; x--) {
                        expectedRangeBwd.put(x).put("\tstr_").put(lpad5(x)).put('\t').put(rpad("p_" + x, 128, 'x')).put('\n');
                    }
                    final PlanAnalysis rangeFwd = readEvidence(compiler, context,
                            "SELECT k, s, payload FROM " + tbl + " " + baseWhere + " AND k BETWEEN 10_000 AND 10_100",
                            expectedRangeFwd);
                    final PlanAnalysis rangeBwd = readEvidence(compiler, context,
                            "SELECT k, s, payload FROM " + tbl + " " + baseWhere + " AND k BETWEEN 10_000 AND 10_100 ORDER BY ts DESC",
                            expectedRangeBwd);
                    final long rangeFwdPages = rangeFwd.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
                    final long rangeBwdPages = rangeBwd.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
                    final long rangeFwdRead = rangeFwd.getMetric(PlanAnalysis.Metric.READ_BYTES);
                    final long rangeBwdRead = rangeBwd.getMetric(PlanAnalysis.Metric.READ_BYTES);
                    Assert.assertTrue("forward page pruning must drop decompressedPages sharply [pruned="
                                    + rangeFwdPages + ", full=" + fullPages + ']',
                            rangeFwdPages * 4 < fullPages);
                    Assert.assertTrue("backward page pruning must drop decompressedPages sharply [pruned="
                                    + rangeBwdPages + ", full=" + fullPages + ']',
                            rangeBwdPages * 4 < fullPages);
                    if ("io".equals(readMode)) {
                        Assert.assertTrue("explicit IO range pruning must cut readBytes sharply [pruned="
                                        + rangeFwdRead + ", full=" + fullRead + ']',
                                rangeFwdRead * 4 < fullRead);
                        Assert.assertTrue("explicit IO backward range pruning must cut readBytes sharply [pruned="
                                        + rangeBwdRead + ", full=" + fullRead + ']',
                                rangeBwdRead * 4 < fullRead);
                    }

                    // 2. Selective equality filter.
                    final StringSink expectedEq = new StringSink();
                    expectedEq.put("k\td\ts\tpayload\n15432\t").put(15_432 * 0.25).put("\tstr_15432\t")
                            .put(rpad("p_15432", 128, 'x')).put('\n');
                    final PlanAnalysis eqEv = readEvidence(compiler, context,
                            "SELECT k, d, s, payload FROM " + tbl + " " + baseWhere + " AND k = 15_432",
                            expectedEq);
                    final long eqPages = eqEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
                    final long eqRead = eqEv.getMetric(PlanAnalysis.Metric.READ_BYTES);
                    Assert.assertTrue("equality pruning must cut decompressedPages sharply [pruned="
                                    + eqPages + ", full=" + fullPages + ']',
                            eqPages * 4 < fullPages);
                    if ("io".equals(readMode)) {
                        Assert.assertTrue("explicit IO equality pruning must cut readBytes sharply [pruned="
                                        + eqRead + ", full=" + fullRead + ']',
                                eqRead * 4 < fullRead);
                    }

                    // 3. Disjoint multi-column conjunctive filter: RG min/max [1, 20_000] cannot skip RG,
                    //    but page-level intersection of (k <= 2_000) AND (rev <= 2_000) is EMPTY -> 0 data reads, 0 decompressions!
                    final PlanAnalysis emptyEv = readEvidence(compiler, context,
                            "SELECT k, rev, payload FROM " + tbl + " " + baseWhere + " AND k <= 2_000 AND rev <= 2_000",
                            "k\trev\tpayload\n");
                    final long emptyPages = emptyEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
                    final long emptyRead = emptyEv.getMetric(PlanAnalysis.Metric.READ_BYTES);
                    Assert.assertEquals("disjoint page intersection must decompress 0 pages", 0, emptyPages);
                    Assert.assertEquals("disjoint page intersection must decode 0 windows", 0, emptyEv.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
                    if ("io".equals(readMode)) {
                        // Only the coalesced page-index tail + footer is read (zero data chunks read).
                        // With byte-accurate 4 KiB pages on 128-byte payload, the page-index tail holds ~645 pages,
                        // so compare against both fullRead and the exact file tail byte length.
                        final Path pqPath = findParquetFile(engine, tbl);
                        final byte[] pqBytes = Files.readAllBytes(pqPath);
                        long minIdxOff = Long.MAX_VALUE;
                        for (ChunkIndexMeta cm : parseRg0IndexMetas(pqBytes)) {
                            if (cm.columnIndexOffset > 0 && cm.columnIndexOffset < minIdxOff) {
                                minIdxOff = cm.columnIndexOffset;
                            }
                            if (cm.offsetIndexOffset > 0 && cm.offsetIndexOffset < minIdxOff) {
                                minIdxOff = cm.offsetIndexOffset;
                            }
                        }
                        final long indexTailAndFooter = pqBytes.length - minIdxOff;
                        Assert.assertTrue("disjoint page intersection must skip all chunk data reads [empty="
                                        + emptyRead + ", full=" + fullRead + ", tail=" + indexTailAndFooter + ']',
                                emptyRead * 5 < fullRead && emptyRead <= indexTailAndFooter + 8_192);
                    }
                    LOG.info().$("PAGE_INDEX_METRICS_PRUNE [mode=").$(readMode).$(", direct=").$(isDirect)
                            .$(", wal=").$(isWal)
                            .$(", fullPages=").$(fullPages)
                            .$(", rangeFwdPages=").$(rangeFwdPages)
                            .$(", rangeBwdPages=").$(rangeBwdPages)
                            .$(", eqPages=").$(eqPages)
                            .$(", emptyPages=").$(emptyPages)
                            .$(", fullReadBytes=").$(fullRead)
                            .$(", rangeFwdReadBytes=").$(rangeFwdRead)
                            .$(", eqReadBytes=").$(eqRead)
                            .$(", emptyReadBytes=").$(emptyRead)
                            .$(']').$();

                    // 4. Null-matching & edge-value semantics: IS NULL, IS NOT NULL, !=, NOT IN, -0.0, 4-byte UTF-8.
                    readEvidence(compiler, context, "SELECT count(), sum(k) FROM " + tbl + " " + baseWhere + " AND d IS NULL",
                            "count\tsum\n1000\t500500\n");
                    readEvidence(compiler, context, "SELECT count(), sum(k) FROM " + tbl + " " + baseWhere + " AND d IS NOT NULL",
                            "count\tsum\n19000\t199509500\n");
                    readEvidence(compiler, context, "SELECT count(), sum(k) FROM " + tbl + " " + baseWhere + " AND d = 0.0",
                            "count\tsum\n11\t55055\n");
                    readEvidence(compiler, context, "SELECT count(), sum(k) FROM " + tbl + " " + baseWhere + " AND d != 2500.0",
                            "count\tsum\n19999\t200000000\n");
                    readEvidence(compiler, context, "SELECT count(), sum(k) FROM " + tbl + " " + baseWhere + " AND k NOT IN (1, 10_000, 20_000)",
                            "count\tsum\n19997\t199979999\n");
                    readEvidence(compiler, context, "SELECT count(), min(s), max(s) FROM " + tbl + " " + baseWhere + " AND s >= '𝄞_18000' AND s <= '𝄞_18050'",
                            "count\tmin\tmax\n51\t𝄞_18000\t𝄞_18050\n");
                    readEvidence(compiler, context, "SELECT count() FROM " + tbl + " " + baseWhere + " AND k > 5_000 AND k < 15_000 AND s >= 'str_09000' AND s <= 'str_09200'",
                            "count\n201\n");

                    // 5. Non-order-preserving column type cast must NEVER falsely prune pages.
                    if (!isWal) {
                        execute("ALTER TABLE " + tbl + " ALTER COLUMN k TYPE VARCHAR");
                        readEvidence(compiler, context, "SELECT count(), min(k), max(k) FROM " + tbl + " " + baseWhere + " AND k >= '9000' AND k <= '9999'",
                                "count\tmin\tmax\n1108\t9000\t9999\n");
                    }
                }
            });
        }
    }

    @Test
    public void testReadParquetPagePruningAndIntraRowGroupSlicing() throws Exception {
        runParallel((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE rp_src (
                        ts TIMESTAMP,
                        k LONG,
                        g SYMBOL,
                        payload VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
            engine.execute("""
                    INSERT INTO rp_src
                    SELECT ('2024-02-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                        x,
                        'g' || (x % 8),
                        rpad('rp_' || x, 128, '.')
                    FROM long_sequence(20_000)""", context);
            engine.execute("INSERT INTO rp_src VALUES ('2024-02-02T00:00:00.000000Z', 0, 'g0', 'tail')", context);
            engine.execute("ALTER TABLE rp_src CONVERT PARTITION TO PARQUET LIST '2024-02-01'", context);

            final Path parquetFile = findParquetFile(engine, "rp_src");
            final String relPath = Path.of(root).relativize(parquetFile).toString().replace('\\', '/');
            final String src = "read_parquet('" + relPath + "')";

            final StringSink expectedFull = new StringSink();
            expectedFull.put("k\tpayload\n");
            for (long x = 1; x <= 20_000; x++) {
                expectedFull.put(x).put('\t').put(rpad("rp_" + x, 128, '.')).put('\n');
            }
            final PlanAnalysis fullEv = readEvidence(compiler, context,
                    "SELECT k, payload FROM " + src, expectedFull);
            final long fullPages = fullEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
            Assert.assertTrue("expected multi-page read_parquet file", fullPages >= 20);

            final StringSink expectedPruned = new StringSink();
            expectedPruned.put("k\tpayload\n");
            for (long x = 12_000; x <= 12_150; x++) {
                expectedPruned.put(x).put('\t').put(rpad("rp_" + x, 128, '.')).put('\n');
            }
            final PlanAnalysis prunedEv = readEvidence(compiler, context,
                    "SELECT k, payload FROM " + src + " WHERE k BETWEEN 12_000 AND 12_150", expectedPruned);
            final long prunedPages = prunedEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
            Assert.assertTrue("read_parquet page pruning must sharply cut decompressedPages [pruned="
                            + prunedPages + ", full=" + fullPages + ']',
                    prunedPages * 4 < fullPages);

            // Every 20th row leaves a row in every 4 KiB page (31 rows/page on 128-byte payload): the short first
            // window and the ones after it decompress the pages of the filter column and those of the kept rows once,
            // as the read of all rows does.
            final StringSink expectedDense = new StringSink();
            expectedDense.put("k\tpayload\n");
            for (long x = 20; x <= 20_000; x += 20) {
                expectedDense.put(x).put('\t').put(rpad("rp_" + x, 128, '.')).put('\n');
            }
            final PlanAnalysis denseLateEv = readEvidence(compiler, context,
                    "SELECT k, payload FROM " + src + " WHERE k % 20 = 0", expectedDense);
            assertBetween(denseLateEv.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS), 2, Long.MAX_VALUE);
            Assert.assertEquals(denseLateEv.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS), denseLateEv.getMetric(PlanAnalysis.Metric.LATE_WINDOWS));
            Assert.assertEquals(fullPages, denseLateEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES));

            // Every 100th row skips ~2/3 of the byte-accurate 31-row payload pages during late materialization.
            final StringSink expectedSparse = new StringSink();
            expectedSparse.put("k\tpayload\n");
            for (long x = 100; x <= 20_000; x += 100) {
                expectedSparse.put(x).put('\t').put(rpad("rp_" + x, 128, '.')).put('\n');
            }
            final PlanAnalysis sparseLateEv = readEvidence(compiler, context,
                    "SELECT k, payload FROM " + src + " WHERE k % 100 = 0", expectedSparse);
            assertBetween(sparseLateEv.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS), 2, Long.MAX_VALUE);
            Assert.assertEquals(sparseLateEv.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS), sparseLateEv.getMetric(PlanAnalysis.Metric.LATE_WINDOWS));
            Assert.assertTrue("sparse late materialization must skip untouched byte-accurate payload pages [sparse="
                            + sparseLateEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES) + ", full=" + fullPages + ']',
                    sparseLateEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES) * 2 < fullPages);

            // Intra-RG parallel page slicing on single-RG read_parquet().
            final long[] gCounts = new long[8];
            final long[] gSums = new long[8];
            for (long x = 1; x <= 20_000; x++) {
                final int r = (int) (x % 8);
                gCounts[r]++;
                gSums[r] += x;
            }
            final StringSink expectedGroup = new StringSink();
            expectedGroup.put("g\tn\ts\tml\n");
            for (int r = 0; r < 8; r++) {
                expectedGroup.put('g').put(r).put('\t').put(gCounts[r]).put('\t').put(gSums[r]).put("\t128\n");
            }
            final StringSink expectedTop20Desc = new StringSink();
            expectedTop20Desc.put("k\tpayload\n");
            for (long x = 20_000; x >= 19_981; x--) {
                expectedTop20Desc.put(x).put('\t').put(rpad("rp_" + x, 128, '.')).put('\n');
            }
            final StringSink expectedTail15 = new StringSink();
            expectedTail15.put("k\tpayload\n");
            for (long x = 19_986; x <= 20_000; x++) {
                expectedTail15.put(x).put('\t').put(rpad("rp_" + x, 128, '.')).put('\n');
            }
            setProperty(PropertyKey.CAIRO_PARQUET_PAGE_INDEX_MIN_SLICE_ROWS, 2_000);
            try {
                final PlanAnalysis slicedEv = readEvidence(compiler, context,
                        "SELECT g, count() n, sum(k) s, max(length(payload)) ml FROM " + src + " GROUP BY g ORDER BY g",
                        expectedGroup);
                final long slicedMorsels = slicedEv.getMetric(PlanAnalysis.Metric.MORSELS);
                Assert.assertTrue("expected read_parquet intra-RG slicing morsels > 1, got " + slicedMorsels,
                        slicedMorsels > 1);
                readEvidence(compiler, context, "SELECT k, payload FROM " + src + " ORDER BY k DESC LIMIT 20", expectedTop20Desc);
                readEvidence(compiler, context, "SELECT k, payload FROM " + src + " LIMIT -15", expectedTail15);
            } finally {
                setProperty(PropertyKey.CAIRO_PARQUET_PAGE_INDEX_MIN_SLICE_ROWS, ParquetMetaFileReader.DEFAULT_MIN_SLICE_ROWS);
            }
        });
    }

    /**
     * Whether a window decodes the columns of the filter first depends on what the filter kept of the window before, not
     * of whole row groups before: with several drivers most row groups would be past by then.
     */
    @Test
    public void testLateFilterDecidesForEachWindow() throws Exception {
        runParallel((engine, compiler, context) -> {
            final int partitions = 4;
            engine.execute("""
                    CREATE TABLE lw AS (
                        SELECT ('2024-01-01'::TIMESTAMP + (x - 1) / 50_000 * 86_400_000_000L + (x - 1) % 50_000 * 1_000_000L)::TIMESTAMP ts,
                            x - 1 k,
                            CASE WHEN x % 7 = 0 THEN NULL ELSE x * 0.25 END d,
                            CASE WHEN x % 11 = 0 THEN NULL ELSE rpad('p_' || x, 60, 'x') END p,
                            (x % 13)::INT n
                        FROM long_sequence(200_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
            engine.execute("INSERT INTO lw VALUES ('2024-01-05', -1, 1.0, 'native', 1)", context);
            engine.execute("ALTER TABLE lw CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-05'", context);
            engine.execute("CREATE TABLE few AS (SELECT x * 100 k FROM long_sequence(1_999))", context);
            engine.execute("CREATE TABLE most AS (SELECT x - 1 k FROM long_sequence(180_000))", context);
            final int drivers = context.getSharedQueryWorkerCount() + 1;
            final String sql = "SELECT ts, k, d, p, n FROM lw WHERE ";
            final String join = "SELECT /*+ leading(lw b) runtime_filter */ count(), sum(lw.n), max(lw.p), max(lw.ts) FROM lw JOIN ";
            final long lwBaseTs = MicrosFormatUtils.parseTimestamp("2024-01-01T00:00:00.000000Z");
            final long lwNativeTs = MicrosFormatUtils.parseTimestamp("2024-01-05T00:00:00.000000Z");
            final String expectedFew = expectedLwJoin(lwBaseTs, k -> k >= 100 && k <= 199_900 && k % 100 == 0);
            final String expectedMost = expectedLwJoin(lwBaseTs, k -> k >= 0 && k < 180_000);
            final String[] expectedDense = {
                    expectedLwScan(lwBaseTs, lwNativeTs, k -> k % 10 != 0, false),
                    expectedLwScan(lwBaseTs, lwNativeTs, k -> k % 10 != 0, true),
            };
            final String[] expectedSparse = {
                    expectedLwScan(lwBaseTs, lwNativeTs, k -> k % 100 == 0, false),
                    expectedLwScan(lwBaseTs, lwNativeTs, k -> k % 100 == 0, true),
            };
            final String[][] expectedMixed = {
                    {
                            expectedLwScan(lwBaseTs, lwNativeTs, k -> (k % 50_000) < 25_000 || k % 100 == 0, false),
                            expectedLwScan(lwBaseTs, lwNativeTs, k -> (k % 50_000) >= 25_000 || k % 100 == 0, false),
                    },
                    {
                            expectedLwScan(lwBaseTs, lwNativeTs, k -> (k % 50_000) < 25_000 || k % 100 == 0, true),
                            expectedLwScan(lwBaseTs, lwNativeTs, k -> (k % 50_000) >= 25_000 || k % 100 == 0, true),
                    },
            };
            // no limit: a window has room for a row group, and only the first one of a driver is short. With the limit, one
            // has less than a quarter of a row group
            final String[] orders = {"", " ORDER BY ts DESC"};
            final String[] halves = {"k % 50_000 < 25_000", "k % 50_000 >= 25_000"};
            for (long limit : new long[]{0, 8L << 20}) {
                final int leastWindows = limit == 0 ? partitions + 1 : 5 * partitions;
                // a filter by the keys of a build joins the scan as a driver has begun its first frame, and decides for the
                // rest of that frame, too. An explicit read of the native row is a window that may come before the filter
                final PlanAnalysis few = readEvidence(compiler, context, join + "few b ON lw.k = b.k", expectedFew, limit);
                assertBetween(few.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS), leastWindows, Long.MAX_VALUE);
                assertBetween(few.getMetric(PlanAnalysis.Metric.LATE_WINDOWS),
                        few.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) - 1,
                        few.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS));
                final PlanAnalysis most = readEvidence(compiler, context, join + "most b ON lw.k = b.k", expectedMost, limit);
                assertBetween(most.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS), leastWindows, Long.MAX_VALUE);
                assertBetween(most.getMetric(PlanAnalysis.Metric.LATE_WINDOWS), 1,
                        most.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) - 1);
                for (int oi = 0; oi < orders.length; oi++) {
                    final String order = orders[oi];
                    // the filter keeps most rows: each driver finds out in its first window
                    final PlanAnalysis dense = readEvidence(compiler, context, sql + "k % 10 <> 0" + order, expectedDense[oi], limit);
                    assertBetween(dense.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS), leastWindows, Long.MAX_VALUE);
                    assertBetween(dense.getMetric(PlanAnalysis.Metric.LATE_WINDOWS), 1, drivers);
                    // it keeps few: every window decodes the other columns for the rows it kept alone
                    final PlanAnalysis sparse = readEvidence(compiler, context, sql + "k % 100 = 0" + order, expectedSparse[oi], limit);
                    assertBetween(sparse.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS), leastWindows, Long.MAX_VALUE);
                    Assert.assertEquals(sparse.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS), sparse.getMetric(PlanAnalysis.Metric.LATE_WINDOWS));
                    if (limit != 0) {
                        // it keeps all rows of one half and few of the other: each row group has windows of both kinds
                        for (int hi = 0; hi < halves.length; hi++) {
                            final PlanAnalysis mixed = readEvidence(compiler, context, sql + halves[hi] + " OR k % 100 = 0" + order, expectedMixed[oi][hi], limit);
                            assertBetween(mixed.getMetric(PlanAnalysis.Metric.LATE_WINDOWS), partitions,
                                    mixed.getMetric(PlanAnalysis.Metric.DECODE_WINDOWS) - partitions);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testLateMaterializedPackedFilterExplicitIoReadsOnlySurvivingPages() throws Exception {
        final AtomicInteger parquetReadCalls = new AtomicInteger();
        final AtomicLong parquetReadBytes = new AtomicLong();
        final Set<Long> parquetFds = ConcurrentHashMap.newKeySet();
        final FilesFacade countingFf = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                parquetFds.remove(fd);
                return super.close(fd);
            }

            @Override
            public long openRO(LPSZ name) {
                final long fd = super.openRO(name);
                if (fd >= 0 && Utf8s.endsWithAscii(name, PARQUET_PARTITION_NAME)) {
                    parquetFds.add(fd);
                }
                return fd;
            }

            @Override
            public long openRODirect(LPSZ name) {
                final long fd = super.openRODirect(name);
                if (fd >= 0 && Utf8s.endsWithAscii(name, PARQUET_PARTITION_NAME)) {
                    parquetFds.add(fd);
                }
                return fd;
            }

            @Override
            public long openRONoCache(LPSZ name) {
                final long fd = super.openRONoCache(name);
                if (fd >= 0 && Utf8s.endsWithAscii(name, PARQUET_PARTITION_NAME)) {
                    parquetFds.add(fd);
                }
                return fd;
            }

            @Override
            public long read(long fd, long buf, long len, long offset) {
                final long res = super.read(fd, buf, len, offset);
                if (parquetFds.contains(fd) && res > 0) {
                    parquetReadCalls.incrementAndGet();
                    parquetReadBytes.addAndGet(res);
                }
                return res;
            }
        };

        assertMemoryLeak(countingFf, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE packed_pi (
                        ts TIMESTAMP,
                        tag LONG,
                        p1 VARCHAR,
                        p2 VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
            // 20,000 rows in 1 RG (~40 pages for wide p1/p2).
            // tag = 777 only on 2 rows in the middle and tail (rows 5_000 and 16_000), while all other rows
            // alternate 0 and 1_000 so RG/page min/max cannot prune tag = 777 -- forcing late materialization
            // of sparse surviving rows on p1 and p2!
            engine.execute("""
                    INSERT INTO packed_pi
                    SELECT ('2024-03-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                        CASE WHEN x = 5_000 OR x = 16_000 THEN 777L WHEN x % 2 = 0 THEN 0L ELSE 1_000L END,
                        rpad('p1_' || x, 160, 'a'),
                        rpad('p2_' || x, 160, 'b')
                    FROM long_sequence(20_000)""", context);
            engine.execute("INSERT INTO packed_pi VALUES ('2024-03-02T00:00:00.000000Z', 0, 't', 't')", context);
            engine.execute("ALTER TABLE packed_pi CONVERT PARTITION TO PARQUET LIST '2024-03-01'", context);

            final StringSink expectedFull = new StringSink();
            expectedFull.put("tag\tp1\tp2\n");
            for (long x = 1; x <= 20_000; x++) {
                final long tag = (x == 5_000 || x == 16_000) ? 777L : ((x % 2 == 0) ? 0L : 1_000L);
                expectedFull.put(tag).put('\t').put(rpad("p1_" + x, 160, 'a')).put('\t').put(rpad("p2_" + x, 160, 'b')).put('\n');
            }
            final PlanAnalysis fullEv = readEvidence(compiler, context,
                    "SELECT tag, p1, p2 FROM packed_pi WHERE ts IN '2024-03-01'", expectedFull);
            final long fullPages = fullEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
            final long fullRead = fullEv.getMetric(PlanAnalysis.Metric.READ_BYTES);

            parquetReadCalls.set(0);
            parquetReadBytes.set(0);
            final String expectedSparse = "tag\tp1\tp2\n"
                    + "777\t" + rpad("p1_5000", 160, 'a') + '\t' + rpad("p2_5000", 160, 'b') + '\n'
                    + "777\t" + rpad("p1_16000", 160, 'a') + '\t' + rpad("p2_16000", 160, 'b') + '\n';
            final PlanAnalysis sparseEv = readEvidence(compiler, context,
                    "SELECT tag, p1, p2 FROM packed_pi WHERE ts IN '2024-03-01' AND tag = 777", expectedSparse);
            final long sparsePages = sparseEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
            final long sparseRead = sparseEv.getMetric(PlanAnalysis.Metric.READ_BYTES);
            Assert.assertTrue("sparse late-materialized packed decode must decompress far fewer pages [sparse="
                            + sparsePages + ", full=" + fullPages + ']',
                    sparsePages * 2 < fullPages);
            if ("io".equals(readMode)) {
                Assert.assertTrue("sparse packed explicit IO must skip unread payload pages [sparseRead="
                                + sparseRead + ", fullRead=" + fullRead + ']',
                        sparseRead * 2 < fullRead);
                // OffsetIndex eliminates iterative header-probe loops: total preads stay tiny (1 tail + filter + surviving payload pages).
                Assert.assertTrue("expected low non-zero pread count with OffsetIndex, got " + parquetReadCalls.get(),
                        parquetReadCalls.get() > 0 && parquetReadCalls.get() <= 10);
            }
            LOG.info().$("PAGE_INDEX_METRICS_PACKED [mode=").$(readMode).$(", direct=").$(isDirect)
                    .$(", fullPages=").$(fullPages)
                    .$(", sparsePages=").$(sparsePages)
                    .$(", fullReadBytes=").$(fullRead)
                    .$(", sparseReadBytes=").$(sparseRead)
                    .$(", preadCalls=").$(parquetReadCalls.get())
                    .$(']').$();
        }, configuration, LOG));
    }

    @Test
    public void testIntraRowGroupParallelPageSlicingAllSqlShapes() throws Exception {
        runParallel((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE slice_t (
                        ts TIMESTAMP,
                        k LONG,
                        sym SYMBOL,
                        val DOUBLE,
                        wide VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
            engine.execute("""
                    INSERT INTO slice_t
                    SELECT ('2024-04-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                        x,
                        's' || (x % 16),
                        (x % 100) * 1.5,
                        rpad('wide_payload_' || x, 192, 'w')
                    FROM long_sequence(20_000)""", context);
            engine.execute("INSERT INTO slice_t VALUES ('2024-04-02T00:00:00.000000Z', 99_999, 's0', 1.0, 'tail')", context);
            engine.execute("ALTER TABLE slice_t CONVERT PARTITION TO PARQUET LIST '2024-04-01'", context);

            // Second small table for ASOF JOIN test.
            engine.execute("""
                    CREATE TABLE slice_rhs (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        mark LONG
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
            engine.execute("""
                    INSERT INTO slice_rhs
                    SELECT ('2024-04-01'::TIMESTAMP + x * 250_000_000L)::TIMESTAMP,
                        's' || (x % 16),
                        x * 10
                    FROM long_sequence(80)""", context);

            // Baseline unsliced decompression count (default 65_536 > 20_000 -> 1 morsel for day 1).
            final String expectedSliceSum = "sum\tsum1\n200010000\t3840000\n";
            final PlanAnalysis unslicedEv = readEvidence(compiler, context,
                    "SELECT sum(k), sum(length(wide)) FROM slice_t WHERE ts IN '2024-04-01'", expectedSliceSum);
            final long unslicedMorsels = unslicedEv.getMetric(PlanAnalysis.Metric.MORSELS);
            final long unslicedPages = unslicedEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
            Assert.assertEquals("without slicing, 1-RG partition must emit 1 morsel", 1, unslicedMorsels);

            final long sliceBaseTs = MicrosFormatUtils.parseTimestamp("2024-04-01T00:00:00.000000Z");
            final StringSink expectedFwd = new StringSink();
            expectedFwd.put("ts\tk\tsym\tval\tleft\n");
            for (long x = 1; x <= 20_000; x++) {
                MicrosFormatUtils.appendDateTimeUSec(expectedFwd, sliceBaseTs + x * 1_000_000L);
                expectedFwd.put('\t').put(x).put("\ts").put(x % 16).put('\t').put((x % 100) * 1.5).put('\t')
                        .put(rpad("wide_payload_" + x, 24, 'w')).put('\n');
            }
            final StringSink expectedBwd = new StringSink();
            expectedBwd.put("ts\tk\tsym\tval\tleft\n");
            for (long x = 20_000; x >= 1; x--) {
                MicrosFormatUtils.appendDateTimeUSec(expectedBwd, sliceBaseTs + x * 1_000_000L);
                expectedBwd.put('\t').put(x).put("\ts").put(x % 16).put('\t').put((x % 100) * 1.5).put('\t')
                        .put(rpad("wide_payload_" + x, 24, 'w')).put('\n');
            }
            final StringSink expectedFiltered = new StringSink();
            expectedFiltered.put("k\tsym\tleft\n");
            for (long x = 3_000; x <= 17_000; x++) {
                if (x % 17 == 0) {
                    expectedFiltered.put(x).put("\ts").put(x % 16).put('\t')
                            .put(rpad("wide_payload_" + x, 20, 'w')).put('\n');
                }
            }
            final Map<String, long[]> symAgg = new TreeMap<>();
            for (long x = 1; x <= 20_000; x++) {
                final long[] acc = symAgg.computeIfAbsent("s" + (x % 16), k -> new long[3]);
                acc[0]++;
                acc[1] += x;
                acc[2] += (x % 100) * 3L; // 2 * val, exact integer
            }
            final StringSink expectedGroupBy = new StringSink();
            expectedGroupBy.put("sym\tc\tsk\tsv\tml\n");
            for (Map.Entry<String, long[]> entry : symAgg.entrySet()) {
                final long[] acc = entry.getValue();
                expectedGroupBy.put(entry.getKey()).put('\t').put(acc[0]).put('\t').put(acc[1]).put('\t')
                        .put(acc[2] * 0.5).put("\t192\n");
            }
            final long[] hourCounts = new long[6];
            final long[] hourSums = new long[6];
            for (long x = 1; x <= 20_000; x++) {
                final int h = (int) (x / 3_600);
                hourCounts[h]++;
                hourSums[h] += x;
            }
            final StringSink expectedSampleBy = new StringSink();
            expectedSampleBy.put("ts\tc\tsk\n");
            for (int h = 0; h < 6; h++) {
                MicrosFormatUtils.appendDateTimeUSec(expectedSampleBy, sliceBaseTs + h * 3_600_000_000L);
                expectedSampleBy.put('\t').put(hourCounts[h]).put('\t').put(hourSums[h]).put('\n');
            }
            final StringSink expectedTop50Desc = new StringSink();
            expectedTop50Desc.put("k\tsym\tleft\n");
            for (long x = 20_000; x >= 19_951; x--) {
                expectedTop50Desc.put(x).put("\ts").put(x % 16).put('\t')
                        .put(rpad("wide_payload_" + x, 24, 'w')).put('\n');
            }
            final StringSink expectedLim25 = new StringSink();
            expectedLim25.put("k\tleft\n");
            for (long x = 1; x <= 25; x++) {
                expectedLim25.put(x).put('\t').put(rpad("wide_payload_" + x, 24, 'w')).put('\n');
            }
            final StringSink expectedLimSlice = new StringSink();
            expectedLimSlice.put("k\tleft\n");
            for (long x = 5_001; x <= 5_030; x++) {
                expectedLimSlice.put(x).put('\t').put(rpad("wide_payload_" + x, 24, 'w')).put('\n');
            }
            final StringSink expectedLimNeg25 = new StringSink();
            expectedLimNeg25.put("k\tleft\n");
            for (long x = 19_976; x <= 20_000; x++) {
                expectedLimNeg25.put(x).put('\t').put(rpad("wide_payload_" + x, 24, 'w')).put('\n');
            }
            final StringSink expectedLatestOn = new StringSink();
            expectedLatestOn.put("ts\tsym\tk\tleft\n");
            for (long x = 19_985; x <= 20_000; x++) {
                MicrosFormatUtils.appendDateTimeUSec(expectedLatestOn, sliceBaseTs + x * 1_000_000L);
                expectedLatestOn.put("\ts").put(x % 16).put('\t').put(x).put('\t')
                        .put(rpad("wide_payload_" + x, 20, 'w')).put('\n');
            }
            final StringSink expectedUnion = new StringSink();
            expectedUnion.put("k\tw\n");
            for (long x = 1; x <= 50; x++) {
                expectedUnion.put(x).put('\t').put(rpad("wide_payload_" + x, 16, 'w')).put('\n');
            }
            for (long x = 19_951; x <= 20_000; x++) {
                expectedUnion.put(x).put('\t').put(rpad("wide_payload_" + x, 16, 'w')).put('\n');
            }
            final StringSink expectedAsof = new StringSink();
            expectedAsof.put("k\tsym\tmark\n");
            for (long x = 1; x <= 50; x++) {
                expectedAsof.put(x).put("\ts").put(x % 16).put("\tnull\n");
            }

            // Enable intra-RG parallel page slicing at 2,000 rows/slice across 4 workers.
            setProperty(PropertyKey.CAIRO_PARQUET_PAGE_INDEX_MIN_SLICE_ROWS, 2_000);
            try {
                final PlanAnalysis slicedEv = readEvidence(compiler, context,
                        "SELECT sum(k), sum(length(wide)) FROM slice_t WHERE ts IN '2024-04-01'", expectedSliceSum);
                final long slicedMorsels = slicedEv.getMetric(PlanAnalysis.Metric.MORSELS);
                final long slicedPages = slicedEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
                Assert.assertTrue("intra-RG slicing must emit multiple morsels for 1-RG table, got " + slicedMorsels,
                        slicedMorsels >= 4);
                // Widest driving column (`wide`) is sliced strictly on its OffsetIndex page boundaries -> 0 duplicate
                // decompression on `wide`; only small fixed columns (`k`, `ts`) may straddle a cut boundary.
                Assert.assertTrue("intra-RG slicing must not cause wide duplicate decompression [sliced="
                                + slicedPages + ", unsliced=" + unslicedPages + ']',
                        slicedPages <= unslicedPages + 16);
                LOG.info().$("PAGE_INDEX_METRICS_SLICE [mode=").$(readMode).$(", direct=").$(isDirect)
                        .$(", unslicedMorsels=").$(unslicedMorsels)
                        .$(", slicedMorsels=").$(slicedMorsels)
                        .$(", unslicedPages=").$(unslicedPages)
                        .$(", slicedPages=").$(slicedPages)
                        .$(']').$();

                // Verify ALL SQL shapes produce exact results (including exact rowIdOffset preservation):
                // 1. Forward & backward full SELECT
                readEvidence(compiler, context, "SELECT ts, k, sym, val, left(wide, 24) FROM slice_t WHERE ts IN '2024-04-01'", expectedFwd);
                readEvidence(compiler, context, "SELECT ts, k, sym, val, left(wide, 24) FROM slice_t WHERE ts IN '2024-04-01' ORDER BY ts DESC", expectedBwd);
                // 2. WHERE (pushdown + residual)
                readEvidence(compiler, context, "SELECT k, sym, left(wide, 20) FROM slice_t WHERE ts IN '2024-04-01' AND k BETWEEN 3_000 AND 17_000 AND k % 17 = 0", expectedFiltered);
                // 3. GROUP BY + StreamGroupBy (SAMPLE BY)
                readEvidence(compiler, context, "SELECT sym, count() c, sum(k) sk, sum(val) sv, max(length(wide)) ml FROM slice_t WHERE ts IN '2024-04-01' GROUP BY sym ORDER BY sym", expectedGroupBy);
                readEvidence(compiler, context, "SELECT ts, count() c, sum(k) sk FROM slice_t WHERE ts IN '2024-04-01' SAMPLE BY 1h", expectedSampleBy);
                // 4. ORDER BY non-timestamp (exercises rowIdOffset retention & read-back!)
                readEvidence(compiler, context, "SELECT k, sym, left(wide, 24) FROM slice_t WHERE ts IN '2024-04-01' ORDER BY k DESC LIMIT 50", expectedTop50Desc);
                // 5. LIMIT, LIMIT lo,hi, and negative LIMIT -N
                readEvidence(compiler, context, "SELECT k, left(wide, 24) FROM slice_t WHERE ts IN '2024-04-01' LIMIT 25", expectedLim25);
                readEvidence(compiler, context, "SELECT k, left(wide, 24) FROM slice_t WHERE ts IN '2024-04-01' LIMIT 5000, 5030", expectedLimSlice);
                readEvidence(compiler, context, "SELECT k, left(wide, 24) FROM slice_t WHERE ts IN '2024-04-01' LIMIT -25", expectedLimNeg25);
                // 6. LATEST ON
                readEvidence(compiler, context, "SELECT ts, sym, k, left(wide, 20) FROM slice_t WHERE ts IN '2024-04-01' LATEST ON ts PARTITION BY sym", expectedLatestOn);
                // 7. UNION ALL
                readEvidence(compiler, context,
                        "SELECT k, left(wide, 16) w FROM slice_t WHERE ts IN '2024-04-01' AND k <= 50 "
                                + "UNION ALL "
                                + "SELECT k, left(wide, 16) w FROM slice_t WHERE ts IN '2024-04-01' AND k > 19_950",
                        expectedUnion);
                // 8. ASOF JOIN
                readEvidence(compiler, context,
                        "SELECT a.k, a.sym, b.mark FROM (SELECT ts, k, sym FROM slice_t WHERE ts IN '2024-04-01') a "
                                + "ASOF JOIN slice_rhs b ON (sym) LIMIT 50",
                        expectedAsof);
            } finally {
                setProperty(PropertyKey.CAIRO_PARQUET_PAGE_INDEX_MIN_SLICE_ROWS, ParquetMetaFileReader.DEFAULT_MIN_SLICE_ROWS);
            }
        });
    }

    @Test
    public void testCorruptPageIndexFallsBackSilentlyWithoutLeak() throws Exception {
        runParallel((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE corrupt_pi (
                        ts TIMESTAMP,
                        k LONG,
                        v VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
            engine.execute("""
                    INSERT INTO corrupt_pi
                    SELECT ('2024-05-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                        x,
                        rpad('v_' || x, 96, '.')
                    FROM long_sequence(10_000)""", context);
            engine.execute("INSERT INTO corrupt_pi VALUES ('2024-05-02T00:00:00.000000Z', 0, 'tail')", context);
            engine.execute("ALTER TABLE corrupt_pi CONVERT PARTITION TO PARQUET LIST '2024-05-01'", context);

            // Corrupt the page-index region right before the Parquet Thrift footer (keeping data pages + footer intact!).
            final Path parquetFile = findParquetFile(engine, "corrupt_pi");
            engine.releaseInactive();
            final byte[] bytes = Files.readAllBytes(parquetFile);
            final int footerLen = ByteBuffer.wrap(bytes, bytes.length - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
            final int footerStart = bytes.length - 8 - footerLen;
            // Overwrite 512 bytes right before the footer (where OffsetIndex / ColumnIndex reside).
            final int corruptStart = Math.max(4, footerStart - 512);
            for (int i = corruptStart; i < footerStart; i++) {
                bytes[i] = (byte) 0xFF;
            }
            Files.write(parquetFile, bytes);

            setProperty(PropertyKey.CAIRO_PARQUET_PAGE_INDEX_MIN_SLICE_ROWS, 1_000);
            try {
                // Must silently fall back to read_directory() + whole-RG path with exact results and 0 leaks.
                final String expectedCorruptAgg = "count\tsum\tmin\tmax\n2001\t10005000\t"
                        + rpad("v_4000", 96, '.') + '\t' + rpad("v_6000", 96, '.') + '\n';
                final StringSink expectedCorruptTop30 = new StringSink();
                expectedCorruptTop30.put("k\tv\n");
                for (long x = 10_000; x >= 9_971; x--) {
                    expectedCorruptTop30.put(x).put('\t').put(rpad("v_" + x, 96, '.')).put('\n');
                }
                readEvidence(compiler, context,
                        "SELECT count(), sum(k), min(v), max(v) FROM corrupt_pi WHERE ts IN '2024-05-01' AND k BETWEEN 4_000 AND 6_000",
                        expectedCorruptAgg);
                readEvidence(compiler, context,
                        "SELECT k, v FROM corrupt_pi WHERE ts IN '2024-05-01' ORDER BY ts DESC LIMIT 30",
                        expectedCorruptTop30);
            } finally {
                setProperty(PropertyKey.CAIRO_PARQUET_PAGE_INDEX_MIN_SLICE_ROWS, ParquetMetaFileReader.DEFAULT_MIN_SLICE_ROWS);
            }
        });
    }

    @Test
    public void testExplicitIoAsyncPageIndexHandOffHasZeroLeaks() throws Exception {
        if (!"io".equals(readMode)) {
            return;
        }
        final Set<Long> parquetFds = ConcurrentHashMap.newKeySet();
        final AtomicBoolean armed = new AtomicBoolean();
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final FilesFacade holdFf = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                parquetFds.remove(fd);
                return super.close(fd);
            }

            @Override
            public long openRO(LPSZ name) {
                return track(super.openRO(name), name);
            }

            @Override
            public long openRODirect(LPSZ name) {
                return track(super.openRODirect(name), name);
            }

            @Override
            public long openRONoCache(LPSZ name) {
                return track(super.openRONoCache(name), name);
            }

            @Override
            public long read(long fd, long buf, long len, long offset) {
                if (parquetFds.contains(fd) && armed.compareAndSet(true, false)) {
                    entered.countDown();
                    TestUtils.await(release);
                }
                return super.read(fd, buf, len, offset);
            }

            private long track(long fd, LPSZ name) {
                if (fd >= 0 && Utf8s.endsWithAscii(name, PARQUET_PARTITION_NAME)) {
                    parquetFds.add(fd);
                }
                return fd;
            }
        };
        assertMemoryLeak(holdFf, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE handoff_pi (
                        ts TIMESTAMP,
                        k LONG,
                        payload VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
            engine.execute("""
                    INSERT INTO handoff_pi
                    SELECT ('2024-07-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                        x,
                        rpad('ho_' || x, 160, 'h')
                    FROM long_sequence(20_000)""", context);
            engine.execute("INSERT INTO handoff_pi VALUES ('2024-07-02T00:00:00.000000Z', 0, 'tail')", context);
            engine.execute("ALTER TABLE handoff_pi CONVERT PARTITION TO PARQUET LIST '2024-07-01'", context);

            final CountDownLatch handedOff = new CountDownLatch(1);
            final CountDownLatch settled = new CountDownLatch(1);
            engine.getFileReadPool().setTaskReleaseObserver(new FileTask.ReleaseObserver() {
                @Override
                public void onHandOff(FileTask task) {
                    handedOff.countDown();
                }

                @Override
                public void onSettled(FileTask task) {
                    settled.countDown();
                }
            });
            final String sql = "SELECT k, payload FROM handoff_pi WHERE ts IN '2024-07-01' AND k BETWEEN 10_000 AND 10_050";
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            final TaskWait.Sink previous = TaskWait.enter(wait -> {
            });
            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 4)
                    .with(context.getSecurityContext(), null, null, -1, breaker)) {
                ctx.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                    armed.set(true);
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                        Assert.assertEquals(ResultBatch.Status.PENDING, batch.poll());
                        Assert.assertTrue("PageIndexTask read did not enter", entered.await(30, TimeUnit.SECONDS));
                        // Closing cursor while PageIndexTask is mid-read must hand it off without blocking or leaking.
                    }
                    Assert.assertTrue("PageIndexTask hand-off not observed", handedOff.await(30, TimeUnit.SECONDS));
                    release.countDown();
                    Assert.assertTrue("PageIndexTask did not settle", settled.await(30, TimeUnit.SECONDS));
                }
            } finally {
                release.countDown();
                TaskWait.enter(previous);
                engine.getFileReadPool().setTaskReleaseObserver(null);
            }
            // Subsequent query must succeed with exact results and zero leaks.
            final StringSink expectedHandoff = new StringSink();
            expectedHandoff.put("k\tpayload\n");
            for (long x = 10_000; x <= 10_050; x++) {
                expectedHandoff.put(x).put('\t').put(rpad("ho_" + x, 160, 'h')).put('\n');
            }
            readEvidence(compiler, context, sql, expectedHandoff);
        }, configuration, LOG));
    }

    @Test
    public void testAllNullPagesRangeFiltersWithNullBoundsAndBindVars() throws Exception {
        runParallel((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE null_bound_pi (
                        ts TIMESTAMP,
                        k LONG,
                        d DOUBLE,
                        f FLOAT,
                        i INT,
                        l LONG,
                        s VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
            // Partition 1: first 5_000 rows are all-NULL (multiple all-null pages), remaining 5_000 are non-NULL.
            engine.execute("""
                    INSERT INTO null_bound_pi
                    SELECT ('2024-08-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                        x,
                        CASE WHEN x <= 5_000 THEN NULL::DOUBLE ELSE x * 0.5 END,
                        CASE WHEN x <= 5_000 THEN NULL::FLOAT ELSE (x * 0.5)::FLOAT END,
                        CASE WHEN x <= 5_000 THEN NULL::INT ELSE x::INT END,
                        CASE WHEN x <= 5_000 THEN NULL::LONG ELSE x END,
                        CASE WHEN x <= 5_000 THEN NULL::VARCHAR ELSE 'v_' || x END
                    FROM long_sequence(10_000)""", context);
            // Partition 2: entire row group is all-NULL.
            engine.execute("""
                    INSERT INTO null_bound_pi
                    SELECT ('2024-08-02'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                        100_000 + x,
                        NULL::DOUBLE,
                        NULL::FLOAT,
                        NULL::INT,
                        NULL::LONG,
                        NULL::VARCHAR
                    FROM long_sequence(4_000)""", context);
            engine.execute("INSERT INTO null_bound_pi VALUES ('2024-08-03T00:00:00.000000Z', 0, 1.0, 1.0::FLOAT, 1, 1, 'tail')", context);
            engine.execute("ALTER TABLE null_bound_pi CONVERT PARTITION TO PARQUET LIST '2024-08-01', '2024-08-02'", context);

            final String allNullBoth = "count\tsum\n9000\t420504500\n";
            final String allNullP2 = "count\tsum\n4000\t408002000\n";
            final String emptyAgg = "count\tsum\n0\tnull\n";
            final String[][] literalCases = {
                    {"SELECT count(), sum(k) FROM null_bound_pi WHERE ts < '2024-08-03' AND d <= NULL", allNullBoth},
                    {"SELECT count(), sum(k) FROM null_bound_pi WHERE ts < '2024-08-03' AND d >= NULL", allNullBoth},
                    {"SELECT count(), sum(k) FROM null_bound_pi WHERE ts < '2024-08-03' AND d < NULL", emptyAgg},
                    {"SELECT count(), sum(k) FROM null_bound_pi WHERE ts < '2024-08-03' AND d > NULL", emptyAgg},
                    {"SELECT count(), sum(k) FROM null_bound_pi WHERE ts < '2024-08-03' AND d >= NULL AND d <= 3000.0", emptyAgg},
                    {"SELECT count(), sum(k) FROM null_bound_pi WHERE ts < '2024-08-03' AND d >= 3000.0 AND d <= NULL", emptyAgg},
                    {"SELECT count(), sum(k) FROM null_bound_pi WHERE ts < '2024-08-03' AND l BETWEEN NULL AND 7000", emptyAgg},
                    {"SELECT count(), sum(k) FROM null_bound_pi WHERE ts < '2024-08-03' AND l BETWEEN 7000 AND NULL", emptyAgg},
                    {"SELECT count(), sum(k) FROM null_bound_pi WHERE ts < '2024-08-03' AND f <= NULL", allNullBoth},
                    {"SELECT count(), sum(k) FROM null_bound_pi WHERE ts < '2024-08-03' AND f >= NULL", allNullBoth},
                    {"SELECT count(), sum(k) FROM null_bound_pi WHERE ts < '2024-08-03' AND i <= NULL", allNullBoth},
                    {"SELECT count(), sum(k) FROM null_bound_pi WHERE ts < '2024-08-03' AND i >= NULL", allNullBoth},
                    {"SELECT count(), sum(k) FROM null_bound_pi WHERE ts < '2024-08-03' AND l <= NULL", allNullBoth},
                    {"SELECT count(), sum(k) FROM null_bound_pi WHERE ts < '2024-08-03' AND l >= NULL", allNullBoth},
                    {"SELECT count(), sum(k) FROM null_bound_pi WHERE ts IN '2024-08-02' AND d <= NULL", allNullP2},
                    {"SELECT count(), sum(k) FROM null_bound_pi WHERE ts IN '2024-08-02' AND d >= NULL", allNullP2},
            };
            for (String[] tc : literalCases) {
                readEvidence(compiler, context, tc[0], tc[1]);
            }

            final BindVariableService bvs = new BindVariableServiceImpl(engine.getConfiguration());
            try (SqlExecutionContextImpl bindCtx = new SqlExecutionContextImpl(engine, 4)
                    .with(context.getSecurityContext(), bvs, null, -1, null)) {
                bvs.clear();
                bvs.setDouble(0, Double.NaN);
                readEvidence(compiler, bindCtx, "SELECT count(), sum(k) FROM null_bound_pi WHERE ts < '2024-08-03' AND d <= $1", allNullBoth);
                readEvidence(compiler, bindCtx, "SELECT count(), sum(k) FROM null_bound_pi WHERE ts < '2024-08-03' AND d >= $1", allNullBoth);
                readEvidence(compiler, bindCtx, "SELECT count(), sum(k) FROM null_bound_pi WHERE ts IN '2024-08-02' AND d <= $1", allNullP2);

                bvs.clear();
                bvs.setFloat(0, Float.NaN);
                readEvidence(compiler, bindCtx, "SELECT count(), sum(k) FROM null_bound_pi WHERE ts < '2024-08-03' AND f <= $1", allNullBoth);
                readEvidence(compiler, bindCtx, "SELECT count(), sum(k) FROM null_bound_pi WHERE ts < '2024-08-03' AND f >= $1", allNullBoth);

                bvs.clear();
                bvs.setInt(0, io.questdb.std.Numbers.INT_NULL);
                readEvidence(compiler, bindCtx, "SELECT count(), sum(k) FROM null_bound_pi WHERE ts < '2024-08-03' AND i <= $1", allNullBoth);
                readEvidence(compiler, bindCtx, "SELECT count(), sum(k) FROM null_bound_pi WHERE ts < '2024-08-03' AND i >= $1", allNullBoth);

                bvs.clear();
                bvs.setLong(0, io.questdb.std.Numbers.LONG_NULL);
                readEvidence(compiler, bindCtx, "SELECT count(), sum(k) FROM null_bound_pi WHERE ts < '2024-08-03' AND l <= $1", allNullBoth);
                readEvidence(compiler, bindCtx, "SELECT count(), sum(k) FROM null_bound_pi WHERE ts < '2024-08-03' AND l >= $1", allNullBoth);
            }
        });
    }

    @Test
    public void testSemanticallyCorruptOffsetIndexFallbackPlainDictAndArray() throws Exception {
        runParallel((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE sem_corrupt_oi (
                        ts TIMESTAMP,
                        k LONG,
                        sym SYMBOL,
                        dict_v VARCHAR,
                        arr DOUBLE[]
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
            engine.execute("""
                    INSERT INTO sem_corrupt_oi
                    SELECT ('2024-08-10'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                        x,
                        'sym_' || (x % 8),
                        'dict_' || (x % 20),
                        ARRAY[x * 1.0, x * 2.0, x * 3.0, x * 4.0]
                    FROM long_sequence(20_000)""", context);
            engine.execute("INSERT INTO sem_corrupt_oi VALUES ('2024-08-11T00:00:00.000000Z', 0, 'sym_0', 'dict_0', ARRAY[0.0])", context);
            engine.execute("ALTER TABLE sem_corrupt_oi CONVERT PARTITION TO PARQUET LIST '2024-08-10'", context);

            final String[] queries = {
                    "SELECT count(), sum(k) FROM sem_corrupt_oi WHERE ts IN '2024-08-10'",
                    "SELECT k, sym, dict_v, arr[1] FROM sem_corrupt_oi WHERE ts IN '2024-08-10' AND k BETWEEN 1_500 AND 4_500 AND sym = 'sym_3'",
                    "SELECT sym, count(), sum(k), sum(arr[2]) FROM sem_corrupt_oi WHERE ts IN '2024-08-10' AND dict_v = 'dict_2' GROUP BY sym ORDER BY sym",
                    "SELECT k, sym, arr[4] FROM sem_corrupt_oi WHERE ts IN '2024-08-10' ORDER BY ts DESC LIMIT 40",
            };
            final StringSink expSem1 = new StringSink();
            expSem1.put("k\tsym\tdict_v\t[]\n");
            for (long x = 1_500; x <= 4_500; x++) {
                if (x % 8 == 3) {
                    expSem1.put(x).put("\tsym_3\tdict_").put(x % 20).put('\t').put(x * 1.0).put('\n');
                }
            }
            final Map<String, long[]> expSem2Map = new TreeMap<>();
            for (long x = 1; x <= 20_000; x++) {
                if (x % 20 == 2) {
                    final long[] acc = expSem2Map.computeIfAbsent("sym_" + (x % 8), k -> new long[2]);
                    acc[0]++;
                    acc[1] += x;
                }
            }
            final StringSink expSem2 = new StringSink();
            expSem2.put("sym\tcount\tsum\tsum1\n");
            for (Map.Entry<String, long[]> e : expSem2Map.entrySet()) {
                final long[] acc = e.getValue();
                expSem2.put(e.getKey()).put('\t').put(acc[0]).put('\t').put(acc[1]).put('\t').put(acc[1] * 2.0).put('\n');
            }
            final StringSink expSem3 = new StringSink();
            expSem3.put("k\tsym\t[]\n");
            for (long x = 20_000; x >= 19_961; x--) {
                expSem3.put(x).put("\tsym_").put(x % 8).put('\t').put(x * 4.0).put('\n');
            }
            final String[] expected = {
                    "count\tsum\n20000\t200010000\n",
                    expSem1.toString(),
                    expSem2.toString(),
                    expSem3.toString(),
            };
            final QueryEngine previousEngine = context.getQueryEngine();

            final Path parquetFile = findParquetFile(engine, "sem_corrupt_oi");
            engine.releaseInactive();
            final byte[] original = Files.readAllBytes(parquetFile);
            final List<ChunkIndexMeta> colMetas = parseRg0IndexMetas(original);
            Assert.assertEquals(5, colMetas.size());

            // Columns: 1=k (plain), 2=sym (dict), 3=dict_v (dict), 4=arr (ARRAY).
            final int[] targetCols = {1, 2, 3, 4};
            final int[] modes = {PATCH_BAD_OFFSET, PATCH_BAD_SIZE, PATCH_SHIFTED_FIRST_ROW};
            setProperty(PropertyKey.CAIRO_PARQUET_PAGE_INDEX_MIN_SLICE_ROWS, 1_500);
            try {
                for (int col : targetCols) {
                    final ChunkIndexMeta cm = colMetas.get(col);
                    Assert.assertTrue("col " + col + " must have OffsetIndex", cm.offsetIndexOffset > 0 && cm.offsetIndexLength > 0);
                    for (int mode : modes) {
                        final byte[] patched = original.clone();
                        patchOffsetIndexInPlace(patched, (int) cm.offsetIndexOffset, cm.offsetIndexLength, mode);
                        Files.write(parquetFile, patched);
                        engine.releaseInactive();

                        context.setQueryEngine(QueryEngine.BATCH);
                        for (int q = 0; q < queries.length; q++) {
                            try (
                                    RecordCursorFactory factory = compiler.compile(queries[q], context).getRecordCursorFactory();
                                    RecordCursor cursor = factory.getCursor(context)
                            ) {
                                TestUtils.assertCursor(expected[q], cursor, factory.getMetadata(), true, new StringSink());
                            } catch (Throwable t) {
                                throw new AssertionError("col=" + col + ", mode=" + mode + ", sql=" + queries[q], t);
                            }
                        }
                    }
                }
            } finally {
                Files.write(parquetFile, original);
                engine.releaseInactive();
                context.setQueryEngine(previousEngine);
                setProperty(PropertyKey.CAIRO_PARQUET_PAGE_INDEX_MIN_SLICE_ROWS, ParquetMetaFileReader.DEFAULT_MIN_SLICE_ROWS);
            }
        });
    }

    @Test
    public void testColumnIndexAbsentNullCountsDoesNotPruneNullMatchingPredicates() throws Exception {
        runParallel((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE ci_no_null_counts (
                        ts TIMESTAMP,
                        k LONG,
                        v DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
            engine.execute("""
                    INSERT INTO ci_no_null_counts
                    SELECT ('2024-08-20'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                        x,
                        CASE WHEN x % 500 = 0 THEN NULL::DOUBLE ELSE x * 1.0 END
                    FROM long_sequence(10_000)""", context);
            engine.execute("INSERT INTO ci_no_null_counts VALUES ('2024-08-21T00:00:00.000000Z', 0, 1.0)", context);
            engine.execute("ALTER TABLE ci_no_null_counts CONVERT PARTITION TO PARQUET LIST '2024-08-20'", context);

            final Path parquetFile = findParquetFile(engine, "ci_no_null_counts");
            engine.releaseInactive();
            final byte[] bytes = Files.readAllBytes(parquetFile);
            final List<ChunkIndexMeta> colMetas = parseRg0IndexMetas(bytes);
            int stripped = 0;
            for (ChunkIndexMeta cm : colMetas) {
                if (cm.columnIndexOffset > 0 && cm.columnIndexLength > 0) {
                    if (stripColumnIndexNullCountsInPlace(bytes, (int) cm.columnIndexOffset, cm.columnIndexLength)) {
                        stripped++;
                    }
                }
            }
            Assert.assertTrue("expected null_counts stripped from at least one ColumnIndex", stripped >= 2);
            Files.write(parquetFile, bytes);
            engine.releaseInactive();

            readEvidence(compiler, context, "SELECT count(), sum(k) FROM ci_no_null_counts WHERE ts IN '2024-08-20' AND v IS NULL",
                    "count\tsum\n20\t105000\n");
            readEvidence(compiler, context, "SELECT count(), sum(k) FROM ci_no_null_counts WHERE ts IN '2024-08-20' AND v != 5000.0",
                    "count\tsum\n10000\t50005000\n");
            readEvidence(compiler, context, "SELECT count(), sum(k) FROM ci_no_null_counts WHERE ts IN '2024-08-20' AND v NOT IN (1000.0, 5000.0, 9000.0)",
                    "count\tsum\n10000\t50005000\n");
            readEvidence(compiler, context, "SELECT count(), sum(k) FROM ci_no_null_counts WHERE ts IN '2024-08-20' AND NOT (v >= 2000.0 AND v <= 8000.0)",
                    "count\tsum\n4012\t20065000\n");
            readEvidence(compiler, context, "SELECT count(), sum(k) FROM ci_no_null_counts WHERE ts IN '2024-08-20' AND k NOT BETWEEN 2000 AND 8000",
                    "count\tsum\n3999\t20000000\n");
            readEvidence(compiler, context, "SELECT count(), sum(k) FROM ci_no_null_counts WHERE ts IN '2024-08-20' AND k NOT IN (1, 5000, 10000)",
                    "count\tsum\n9997\t49989999\n");
        });
    }

    @Test
    public void testPagePruningAllColumnTypesAndSpecialValues() throws Exception {
        runParallel((engine, compiler, context) -> {
            // Keep scalar types in a dedicated table so parquet2 emits ColumnIndex for every column
            // (ARRAY pages have no min/max bounds and suppress file-wide ColumnIndex in parquet2;
            // ARRAY IS NOT NULL / IS NULL is tested in its own table below).
            final String allTypesDdl = """
                    CREATE TABLE %s (
                        ts TIMESTAMP,
                        d8 DECIMAL(2,1),
                        d16 DECIMAL(4,2),
                        d32 DECIMAL(9,3),
                        d64 DECIMAL(18,4),
                        d128 DECIMAL(38,5),
                        d256 DECIMAL(76,6),
                        ip IPV4,
                        ch CHAR,
                        b BYTE,
                        sh SHORT,
                        dt DATE,
                        ts_ns TIMESTAMP_NS,
                        u UUID,
                        g GEOHASH(5c),
                        sym SYMBOL,
                        s STRING,
                        flag BOOLEAN,
                        f FLOAT,
                        d DOUBLE,
                        pad VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""";
            engine.execute(String.format(allTypesDdl, "all_types_pi"), context);
            engine.execute("""
                    INSERT INTO all_types_pi
                    SELECT ('2024-09-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                        cast((x / 1_500)::LONG as DECIMAL(2,1)),
                        cast((x / 200)::LONG as DECIMAL(4,2)),
                        cast(x as DECIMAL(9,3)),
                        cast(x * 10 as DECIMAL(18,4)),
                        cast(x * 100 as DECIMAL(38,5)),
                        cast(x * 1_000 as DECIMAL(76,6)),
                        CASE WHEN x <= 5_000
                             THEN cast('10.0.' || ((x / 256) % 256) || '.' || (x % 256) as IPV4)
                             ELSE cast('200.1.' || (((x - 5_000) / 256) % 256) || '.' || (x % 256) as IPV4)
                        END,
                        substring('ABCDEFGHIJ', (((x - 1) / 1_000) + 1)::INT, 1)::CHAR,
                        (((x - 1) / 100) - 50)::BYTE,
                        (x - 5_000)::SHORT,
                        cast(('2020-01-01'::TIMESTAMP + x * 86_400_000_000L) as DATE),
                        ('2024-09-01'::TIMESTAMP_NS + x * 1_000_000_000L + ((x * 7919) % 997_000_000L))::TIMESTAMP_NS,
                        cast(lpad(x::VARCHAR, 8, '0') || '-0000-0000-0000-000000000000' as UUID),
                        CASE WHEN x <= 2_500 THEN #9q8yy WHEN x <= 5_000 THEN #ezs42 WHEN x <= 7_500 THEN #u09tv ELSE #xn774 END,
                        'sym_' || lpad(((x - 1) / 500)::VARCHAR, 2, '0'),
                        'str_' || lpad(x::VARCHAR, 5, '0'),
                        x > 5_000,
                        CASE WHEN x = 1_000 THEN (0.0 / 0.0)::FLOAT
                             WHEN x = 2_000 THEN (-0.0)::FLOAT
                             WHEN x = 3_000 THEN (1.0 / 0.0)::FLOAT
                             WHEN x = 4_000 THEN (-1.0 / 0.0)::FLOAT
                             ELSE (x * 0.5)::FLOAT
                        END,
                        CASE WHEN x = 1_000 THEN 0.0 / 0.0
                             WHEN x = 2_000 THEN -0.0
                             WHEN x = 3_000 THEN 1.0 / 0.0
                             WHEN x = 4_000 THEN -1.0 / 0.0
                             ELSE x * 0.5
                        END,
                        rnd_str(24, 24, 0) || 'pppppppppppppppppppppppppppppppp'
                    FROM long_sequence(10_000)""", context);
            engine.execute(
                    "INSERT INTO all_types_pi (ts, pad) VALUES ('2024-09-02T00:00:00.000000Z', 'tail')",
                    context
            );
            // Keep an identical native twin so Parquet vs native BATCH parity checks max(pad) (with rnd_str)
            // alongside independently derived exact row counts and min/max bounds.
            engine.execute(String.format(allTypesDdl, "all_types_native"), context);
            engine.execute("INSERT INTO all_types_native SELECT * FROM all_types_pi", context);
            engine.execute("ALTER TABLE all_types_pi CONVERT PARTITION TO PARQUET LIST '2024-09-01'", context);

            // Verify every scalar column actually carries a ColumnIndex + OffsetIndex in data.parquet.
            final List<ChunkIndexMeta> allMetas = parseRg0IndexMetas(Files.readAllBytes(findParquetFile(engine, "all_types_pi")));
            Assert.assertEquals(21, allMetas.size());
            for (int c = 0; c < allMetas.size(); c++) {
                Assert.assertTrue("col " + c + " must carry ColumnIndex", allMetas.get(c).columnIndexOffset > 0);
                Assert.assertTrue("col " + c + " must carry OffsetIndex", allMetas.get(c).offsetIndexOffset > 0);
            }

            final String w = "WHERE ts IN '2024-09-01' AND ";
            final PlanAnalysis fullEv = readEvidence(compiler, context,
                    "SELECT count(), sum(sh), max(length(pad)) FROM all_types_pi WHERE ts IN '2024-09-01'",
                    "count\tsum\tmax\n10000\t5000\t56\n");
            final long fullPages = fullEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
            Assert.assertTrue("expected multi-page partition, got " + fullPages,
                    fullPages >= 20);

            // Decimal widths 8/16/32/64/128/256
            readParquetMatchesNative(compiler, context, "SELECT count(), max(pad) FROM all_types_pi " + w + "d8 = 5.0::DECIMAL(2,1)",
                    "all_types_pi", "all_types_native", "count\tmax\n1500\t");
            readParquetMatchesNative(compiler, context, "SELECT count(), max(pad) FROM all_types_pi " + w + "d16 BETWEEN 30.00::DECIMAL(4,2) AND 35.00::DECIMAL(4,2)",
                    "all_types_pi", "all_types_native", "count\tmax\n1200\t");
            final PlanAnalysis dec32Ev = readParquetMatchesNative(compiler, context,
                    "SELECT count(), max(pad) FROM all_types_pi " + w + "d32 BETWEEN 7000.000::DECIMAL(9,3) AND 7100.000::DECIMAL(9,3)",
                    "all_types_pi", "all_types_native", "count\tmax\n101\t");
            final long dec32Pages = dec32Ev.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
            Assert.assertTrue("DECIMAL32 pruning must drop decompressed pages [pruned="
                            + dec32Pages + ", full=" + fullPages + ']',
                    dec32Pages * 3 < fullPages);
            readParquetMatchesNative(compiler, context, "SELECT count(), max(pad) FROM all_types_pi " + w + "d64 BETWEEN 80000.0000::DECIMAL(18,4) AND 81000.0000::DECIMAL(18,4)",
                    "all_types_pi", "all_types_native", "count\tmax\n101\t");
            readParquetMatchesNative(compiler, context, "SELECT count(), max(pad) FROM all_types_pi " + w + "d128 BETWEEN 800000.00000::DECIMAL(38,5) AND 810000.00000::DECIMAL(38,5)",
                    "all_types_pi", "all_types_native", "count\tmax\n101\t");
            readParquetMatchesNative(compiler, context, "SELECT count(), max(pad) FROM all_types_pi " + w + "d256 BETWEEN 8000000.000000::DECIMAL(76,6) AND 8100000.000000::DECIMAL(76,6)",
                    "all_types_pi", "all_types_native", "count\tmax\n101\t");

            // IPv4 including unsigned > 0x7FFFFFFF (200.1.x.y)
            final PlanAnalysis ipv4Ev = readParquetMatchesNative(compiler, context,
                    "SELECT count(), min(ip), max(ip), max(pad) FROM all_types_pi " + w + "ip >= '200.1.15.0'::IPV4 AND ip <= '200.1.16.0'::IPV4",
                    "all_types_pi", "all_types_native", "count\tmin\tmax\tmax1\n257\t200.1.15.0\t200.1.16.0\t");
            final long ipv4Pages = ipv4Ev.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
            Assert.assertTrue("IPv4 > 0x7FFFFFFF page pruning must reduce decompressed pages [pruned="
                            + ipv4Pages + ", full=" + fullPages + ']',
                    ipv4Pages * 3 < fullPages);
            readEvidence(compiler, context, "SELECT count() FROM all_types_pi " + w + "ip < '10.0.1.0'::IPV4", "count\n255\n");

            // CHAR, BYTE, SHORT, DATE, TIMESTAMP_NS, UUID, GEOHASH, SYMBOL, STRING, BOOLEAN
            readParquetMatchesNative(compiler, context, "SELECT count(), max(pad) FROM all_types_pi " + w + "ch = 'H'",
                    "all_types_pi", "all_types_native", "count\tmax\n1000\t");
            readParquetMatchesNative(compiler, context, "SELECT count(), max(pad) FROM all_types_pi " + w + "b BETWEEN 30::BYTE AND 35::BYTE",
                    "all_types_pi", "all_types_native", "count\tmax\n600\t");
            readParquetMatchesNative(compiler, context, "SELECT count(), max(pad) FROM all_types_pi " + w + "sh BETWEEN 3000::SHORT AND 3100::SHORT",
                    "all_types_pi", "all_types_native", "count\tmax\n101\t");
            readParquetMatchesNative(compiler, context, "SELECT count(), max(pad) FROM all_types_pi " + w + "dt BETWEEN '2040-01-01'::DATE AND '2040-06-01'::DATE",
                    "all_types_pi", "all_types_native", "count\tmax\n153\t");
            // Test both BETWEEN (exactness) and >= / <= (direct TIMESTAMP_NS pushdown pruning).
            readParquetMatchesNative(compiler, context,
                    "SELECT count(), max(pad) FROM all_types_pi " + w + "ts_ns BETWEEN '2024-09-01T02:00:00.000000000Z'::TIMESTAMP_NS AND '2024-09-01T02:02:00.000000000Z'::TIMESTAMP_NS",
                    "all_types_pi", "all_types_native", "count\tmax\n120\t");
            final PlanAnalysis tsNsEv = readParquetMatchesNative(compiler, context,
                    "SELECT count(), max(pad) FROM all_types_pi " + w + "ts_ns >= '2024-09-01T02:00:00.000000000Z'::TIMESTAMP_NS AND ts_ns <= '2024-09-01T02:02:00.000000000Z'::TIMESTAMP_NS",
                    "all_types_pi", "all_types_native", "count\tmax\n120\t");
            final long tsNsPages = tsNsEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
            Assert.assertTrue("TIMESTAMP_NS pruning must drop decompressed pages [pruned="
                            + tsNsPages + ", full=" + fullPages + ']',
                    tsNsPages * 3 < fullPages);
            readParquetMatchesNative(compiler, context,
                    "SELECT count(), max(pad) FROM all_types_pi " + w + "u = '00007500-0000-0000-0000-000000000000'::UUID",
                    "all_types_pi", "all_types_native", "count\tmax\n1\t");
            readParquetMatchesNative(compiler, context, "SELECT count(), max(pad) FROM all_types_pi " + w + "g = #u09tv",
                    "all_types_pi", "all_types_native", "count\tmax\n2500\t");
            readParquetMatchesNative(compiler, context, "SELECT count(), max(pad) FROM all_types_pi " + w + "sym = 'sym_17'",
                    "all_types_pi", "all_types_native", "count\tmax\n500\t");
            readParquetMatchesNative(compiler, context, "SELECT count(), max(pad) FROM all_types_pi " + w + "s >= 'str_08000' AND s <= 'str_08100'",
                    "all_types_pi", "all_types_native", "count\tmax\n101\t");
            final PlanAnalysis strEv = readParquetMatchesNative(compiler, context,
                    "SELECT count(), max(pad) FROM all_types_pi " + w + "s = 'str_08050'",
                    "all_types_pi", "all_types_native", "count\tmax\n1\t");
            final long strPages = strEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
            Assert.assertTrue("STRING equality pruning must drop decompressed pages [pruned="
                            + strPages + ", full=" + fullPages + ']',
                    strPages * 3 < fullPages);
            readEvidence(compiler, context, "SELECT count() FROM all_types_pi " + w + "flag = true", "count\n5000\n");

            // FLOAT / DOUBLE special values: NaN, -0.0, +/-Infinity
            readEvidence(compiler, context, "SELECT count() FROM all_types_pi " + w + "d = 0.0", "count\n1\n");
            readEvidence(compiler, context, "SELECT count() FROM all_types_pi " + w + "f = 0.0::FLOAT", "count\n1\n");
            readEvidence(compiler, context, "SELECT count() FROM all_types_pi " + w + "d > 4990.0", "count\n20\n");
            readEvidence(compiler, context, "SELECT count() FROM all_types_pi " + w + "d < 0.0", "count\n0\n");
            readEvidence(compiler, context, "SELECT count() FROM all_types_pi " + w + "f > 4990.0::FLOAT", "count\n20\n");
            readEvidence(compiler, context, "SELECT count() FROM all_types_pi " + w + "f < 0.0::FLOAT", "count\n0\n");
            readEvidence(compiler, context, "SELECT count() FROM all_types_pi " + w + "d IS NULL", "count\n3\n");
            readEvidence(compiler, context, "SELECT count() FROM all_types_pi " + w + "f IS NULL", "count\n3\n");

            // ARRAY != NULL / = NULL on [[]], [[NULL]] (Finding #10: must NOT prune pages where leaf null_count == num_values!).
            engine.execute("""
                    CREATE TABLE all_types_arr_pi (
                        ts TIMESTAMP,
                        arr1 DOUBLE[],
                        arr2 DOUBLE[][]
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
            engine.execute("""
                    INSERT INTO all_types_arr_pi
                    SELECT ('2024-09-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                        CASE WHEN x <= 2_000 THEN NULL::DOUBLE[]
                             WHEN x <= 4_000 THEN ARRAY[]::DOUBLE[]
                             WHEN x <= 6_000 THEN ARRAY[NULL::DOUBLE]
                             ELSE ARRAY[x * 1.0]
                        END,
                        CASE WHEN x <= 2_000 THEN NULL::DOUBLE[][]
                             WHEN x <= 4_000 THEN ARRAY[ARRAY[]::DOUBLE[]]
                             WHEN x <= 6_000 THEN ARRAY[ARRAY[NULL::DOUBLE]]
                             ELSE ARRAY[ARRAY[x * 1.0]]
                        END
                    FROM long_sequence(8_000)""", context);
            engine.execute("INSERT INTO all_types_arr_pi VALUES ('2024-09-02T00:00:00.000000Z', NULL, NULL)", context);
            engine.execute("ALTER TABLE all_types_arr_pi CONVERT PARTITION TO PARQUET LIST '2024-09-01'", context);
            readEvidence(compiler, context, "SELECT count() FROM all_types_arr_pi WHERE ts IN '2024-09-01' AND arr1 != NULL::DOUBLE[]", "count\n6000\n");
            readEvidence(compiler, context, "SELECT count() FROM all_types_arr_pi WHERE ts IN '2024-09-01' AND arr1 = NULL::DOUBLE[]", "count\n2000\n");
            readEvidence(compiler, context, "SELECT count() FROM all_types_arr_pi WHERE ts IN '2024-09-01' AND arr2 != NULL::DOUBLE[][]", "count\n6000\n");
            readEvidence(compiler, context, "SELECT count() FROM all_types_arr_pi WHERE ts IN '2024-09-01' AND arr2 = NULL::DOUBLE[][]", "count\n2000\n");
            readEvidence(compiler, context, "SELECT count() FROM all_types_arr_pi WHERE ts IN '2024-09-01' AND NOT (arr2 = NULL::DOUBLE[][])", "count\n6000\n");
        });
    }

    @Test
    public void testSchemaEvolutionAddColumnAndAlterColumnType() throws Exception {
        runParallel((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE evo_pi (
                        ts TIMESTAMP,
                        k LONG,
                        wide_i INT,
                        v VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
            // Insert first 6_000 rows BEFORE adding col_before -> colTop = 6_000 inside Parquet partition!
            engine.execute("""
                    INSERT INTO evo_pi
                    SELECT ('2024-09-10'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                        x,
                        x::INT,
                        rpad('e_' || x, 128, 'e')
                    FROM long_sequence(6_000)""", context);
            engine.execute("ALTER TABLE evo_pi ADD COLUMN col_before LONG", context);
            engine.execute("""
                    INSERT INTO evo_pi
                    SELECT ('2024-09-10'::TIMESTAMP + (6_000 + x) * 1_000_000L)::TIMESTAMP,
                        6_000 + x,
                        (6_000 + x)::INT,
                        rpad('e_' || (6_000 + x), 128, 'e'),
                        x * 10
                    FROM long_sequence(6_000)""", context);
            engine.execute("INSERT INTO evo_pi VALUES ('2024-09-11T00:00:00.000000Z', 0, 0, 'tail', 0)", context);
            engine.execute("ALTER TABLE evo_pi CONVERT PARTITION TO PARQUET LIST '2024-09-10'", context);
            // Add another column AFTER Parquet conversion (absent from the Parquet file completely).
            engine.execute("ALTER TABLE evo_pi ADD COLUMN col_after LONG", context);
            engine.execute("INSERT INTO evo_pi VALUES ('2024-09-11T00:01:00.000000Z', 1, 1, 'tail2', 1, 42)", context);

            setProperty(PropertyKey.CAIRO_PARQUET_PAGE_INDEX_MIN_SLICE_ROWS, 2_000);
            try {
                readEvidence(compiler, context, "SELECT count(), sum(k), sum(col_before) FROM evo_pi WHERE ts IN '2024-09-10' AND col_before IS NULL",
                        "count\tsum\tsum1\n6000\t18003000\tnull\n");
                readEvidence(compiler, context, "SELECT count(), sum(k), sum(col_before) FROM evo_pi WHERE ts IN '2024-09-10' AND col_before IS NOT NULL",
                        "count\tsum\tsum1\n6000\t54003000\t180030000\n");
                readEvidence(compiler, context, "SELECT count(), sum(col_before) FROM evo_pi WHERE ts IN '2024-09-10' AND col_before BETWEEN 20_000 AND 40_000",
                        "count\tsum\n2001\t60030000\n");
                readEvidence(compiler, context, "SELECT count(), sum(k) FROM evo_pi WHERE ts IN '2024-09-10' AND col_after IS NULL",
                        "count\tsum\n12000\t72006000\n");
                readEvidence(compiler, context, "SELECT count(), sum(k) FROM evo_pi WHERE ts IN '2024-09-10' AND col_after > 0",
                        "count\tsum\n0\tnull\n");
                readEvidence(compiler, context, "SELECT count(), sum(k), sum(col_before) FROM evo_pi WHERE ts IN '2024-09-10' AND k BETWEEN 5_000 AND 7_000",
                        "count\tsum\tsum1\n2001\t12006000\t5005000\n");

                // ALTER COLUMN TYPE on Parquet partition (Finding #8):
                // 1) Order-preserving widening INT -> LONG and VARCHAR -> STRING: projecting ONLY the altered
                //    column must still resolve via getOriginalWriterIndex() and slice across workers!
                engine.execute("ALTER TABLE evo_pi ALTER COLUMN wide_i TYPE LONG", context);
                engine.execute("ALTER TABLE evo_pi ALTER COLUMN v TYPE STRING", context);
                final PlanAnalysis alteredSliceEv = readEvidence(compiler, context,
                        "SELECT sum(wide_i), sum(length(v)) FROM evo_pi WHERE ts IN '2024-09-10'",
                        "sum\tsum1\n72006000\t1536000\n");
                final long alteredMorsels = alteredSliceEv.getMetric(PlanAnalysis.Metric.MORSELS);
                Assert.assertTrue("ALTER COLUMN TYPE column must still trigger intra-RG slicing, morsels=" + alteredMorsels,
                        alteredMorsels > 1);
                readEvidence(compiler, context,
                        "SELECT count(), sum(wide_i) FROM evo_pi WHERE ts IN '2024-09-10' AND wide_i BETWEEN 4_000 AND 8_000",
                        "count\tsum\n4001\t24006000\n");

                // 2) Non-order-preserving LONG -> VARCHAR cast must never falsely prune.
                engine.execute("ALTER TABLE evo_pi ALTER COLUMN k TYPE VARCHAR", context);
                readEvidence(compiler, context,
                        "SELECT count(), min(k), max(k) FROM evo_pi WHERE ts IN '2024-09-10' AND k >= '900' AND k <= '999'",
                        "count\tmin\tmax\n1099\t900\t999\n");
            } finally {
                setProperty(PropertyKey.CAIRO_PARQUET_PAGE_INDEX_MIN_SLICE_ROWS, ParquetMetaFileReader.DEFAULT_MIN_SLICE_ROWS);
            }
        });
    }

    @Test
    public void testBackwardScanResidualFilterWithOuterOrderByTies() throws Exception {
        runParallel((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE bwd_tie_t (
                        ts TIMESTAMP,
                        k LONG,
                        val INT,
                        wide VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
            engine.execute("""
                    INSERT INTO bwd_tie_t
                    SELECT ('2024-10-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                        x,
                        (x % 7)::INT,
                        rpad('tie_' || x, 128, 't')
                    FROM long_sequence(16_000)""", context);
            engine.execute("INSERT INTO bwd_tie_t VALUES ('2024-10-02T00:00:00.000000Z', 0, 0, 'tail')", context);
            engine.execute("ALTER TABLE bwd_tie_t CONVERT PARTITION TO PARQUET LIST '2024-10-01'", context);

            final long tieBaseTs = MicrosFormatUtils.parseTimestamp("2024-10-01T00:00:00.000000Z");
            // Single-RG backward row-id-sensitive frame keeps ascending RowIds.FRAME row offsets within the RG.
            final StringSink expectedTie1 = new StringSink();
            expectedTie1.put("ts\tk\tval\n");
            for (int v = 0; v < 7; v++) {
                for (long x = 1; x <= 16_000; x++) {
                    if (x % 17 == 0 && x % 7 == v) {
                        MicrosFormatUtils.appendDateTimeUSec(expectedTie1, tieBaseTs + x * 1_000_000L);
                        expectedTie1.put('\t').put(x).put('\t').put(v).put('\n');
                    }
                }
            }
            final StringSink expectedTie2 = new StringSink();
            expectedTie2.put("ts\tk\tval\n");
            for (int v = 0; v < 7; v++) {
                for (long x = 2_000; x <= 14_000; x++) {
                    if (x % 17 == 0 && x % 7 == v) {
                        MicrosFormatUtils.appendDateTimeUSec(expectedTie2, tieBaseTs + x * 1_000_000L);
                        expectedTie2.put('\t').put(x).put('\t').put(v).put('\n');
                    }
                }
            }
            final StringSink expectedTie3 = new StringSink();
            expectedTie3.put("ts\tk\tval\n");
            int tie3Count = 0;
            for (int v = 0; v < 7 && tie3Count < 200; v++) {
                for (long x = 1; x <= 16_000 && tie3Count < 200; x++) {
                    if (x % 7 == v) {
                        MicrosFormatUtils.appendDateTimeUSec(expectedTie3, tieBaseTs + x * 1_000_000L);
                        expectedTie3.put('\t').put(x).put('\t').put(v).put('\n');
                        tie3Count++;
                    }
                }
            }

            setProperty(PropertyKey.CAIRO_PARQUET_PAGE_INDEX_MIN_SLICE_ROWS, 1_500);
            try {
                // Residual (non-pushed) filter + ORDER BY ts DESC + outer ORDER BY val (many ties on val!).
                // Finding #7: BwdTableReaderPageFrameCursor must preserve exact RowIds.FRAME tie-break order.
                readEvidence(compiler, context,
                        "SELECT ts, k, val FROM (SELECT ts, k, val FROM bwd_tie_t WHERE ts IN '2024-10-01' AND k % 17 = 0 ORDER BY ts DESC) ORDER BY val",
                        expectedTie1);
                // Combined pushed + residual filter + outer ORDER BY with ties.
                readEvidence(compiler, context,
                        "SELECT ts, k, val FROM (SELECT ts, k, val FROM bwd_tie_t WHERE ts IN '2024-10-01' AND k BETWEEN 2_000 AND 14_000 AND k % 17 = 0 ORDER BY ts DESC) ORDER BY val",
                        expectedTie2);
                // No filter at all + ORDER BY ts DESC + outer ORDER BY val.
                readEvidence(compiler, context,
                        "SELECT ts, k, val FROM (SELECT ts, k, val FROM bwd_tie_t WHERE ts IN '2024-10-01' ORDER BY ts DESC) ORDER BY val LIMIT 200",
                        expectedTie3);
            } finally {
                setProperty(PropertyKey.CAIRO_PARQUET_PAGE_INDEX_MIN_SLICE_ROWS, ParquetMetaFileReader.DEFAULT_MIN_SLICE_ROWS);
            }
        });
    }

    @Test
    public void testMidRowGroupTimestampIntervalCutWithIntraRgSlicing() throws Exception {
        runParallel((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE mid_cut_t (
                        ts TIMESTAMP,
                        k LONG,
                        sym SYMBOL,
                        wide VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
            engine.execute("""
                    INSERT INTO mid_cut_t
                    SELECT ('2024-11-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                        x,
                        's' || (x % 12),
                        rpad('mid_' || x, 160, 'm')
                    FROM long_sequence(20_000)""", context);
            engine.execute("INSERT INTO mid_cut_t VALUES ('2024-11-02T00:00:00.000000Z', 0, 's0', 'tail')", context);
            engine.execute("ALTER TABLE mid_cut_t CONVERT PARTITION TO PARQUET LIST '2024-11-01'", context);

            final long midBaseTs = MicrosFormatUtils.parseTimestamp("2024-11-01T00:00:00.000000Z");
            final StringSink expectedMidFwd = new StringSink();
            expectedMidFwd.put("ts\tk\tsym\tleft\n");
            for (long x = 3_000; x <= 16_800; x++) {
                MicrosFormatUtils.appendDateTimeUSec(expectedMidFwd, midBaseTs + x * 1_000_000L);
                expectedMidFwd.put('\t').put(x).put("\ts").put(x % 12).put('\t').put(rpad("mid_" + x, 20, 'm')).put('\n');
            }
            final StringSink expectedMidBwd = new StringSink();
            expectedMidBwd.put("ts\tk\tsym\tleft\n");
            for (long x = 16_800; x >= 3_000; x--) {
                MicrosFormatUtils.appendDateTimeUSec(expectedMidBwd, midBaseTs + x * 1_000_000L);
                expectedMidBwd.put('\t').put(x).put("\ts").put(x % 12).put('\t').put(rpad("mid_" + x, 20, 'm')).put('\n');
            }
            final Map<String, long[]> midSymAgg = new TreeMap<>();
            for (long x = 3_000; x <= 16_800; x++) {
                final long[] acc = midSymAgg.computeIfAbsent("s" + (x % 12), k -> new long[2]);
                acc[0]++;
                acc[1] += x;
            }
            final StringSink expectedMidGroup = new StringSink();
            expectedMidGroup.put("sym\tcount\tsum\n");
            for (Map.Entry<String, long[]> e : midSymAgg.entrySet()) {
                expectedMidGroup.put(e.getKey()).put('\t').put(e.getValue()[0]).put('\t').put(e.getValue()[1]).put('\n');
            }
            final StringSink expectedMidLim25 = new StringSink();
            expectedMidLim25.put("ts\tk\tleft\n");
            for (long x = 3_000; x <= 3_024; x++) {
                MicrosFormatUtils.appendDateTimeUSec(expectedMidLim25, midBaseTs + x * 1_000_000L);
                expectedMidLim25.put('\t').put(x).put('\t').put(rpad("mid_" + x, 20, 'm')).put('\n');
            }
            final StringSink expectedMidLimNeg25 = new StringSink();
            expectedMidLimNeg25.put("ts\tk\tleft\n");
            for (long x = 16_776; x <= 16_800; x++) {
                MicrosFormatUtils.appendDateTimeUSec(expectedMidLimNeg25, midBaseTs + x * 1_000_000L);
                expectedMidLimNeg25.put('\t').put(x).put('\t').put(rpad("mid_" + x, 20, 'm')).put('\n');
            }
            final StringSink expectedMidDescLimNeg25 = new StringSink();
            expectedMidDescLimNeg25.put("ts\tk\tleft\n");
            for (long x = 3_024; x >= 3_000; x--) {
                MicrosFormatUtils.appendDateTimeUSec(expectedMidDescLimNeg25, midBaseTs + x * 1_000_000L);
                expectedMidDescLimNeg25.put('\t').put(x).put('\t').put(rpad("mid_" + x, 20, 'm')).put('\n');
            }

            setProperty(PropertyKey.CAIRO_PARQUET_PAGE_INDEX_MIN_SLICE_ROWS, 1_500);
            try {
                // Interval cuts BOTH ends strictly inside the single row group (rows ~3_000..16_800).
                final String interval = "WHERE ts BETWEEN '2024-11-01T00:50:00.000000Z' AND '2024-11-01T04:40:00.000000Z'";
                final PlanAnalysis fwdEv = readEvidence(compiler, context,
                        "SELECT sum(k), count(), sum(length(wide)) FROM mid_cut_t " + interval,
                        "sum\tcount\tsum1\n136629900\t13801\t2208160\n");
                final long fwdMorsels = fwdEv.getMetric(PlanAnalysis.Metric.MORSELS);
                Assert.assertTrue("mid-RG timestamp cut with slicing must emit > 1 morsel, got " + fwdMorsels,
                        fwdMorsels > 1);
                readEvidence(compiler, context, "SELECT ts, k, sym, left(wide, 20) FROM mid_cut_t " + interval, expectedMidFwd);
                readEvidence(compiler, context, "SELECT ts, k, sym, left(wide, 20) FROM mid_cut_t " + interval + " ORDER BY ts DESC", expectedMidBwd);
                readEvidence(compiler, context, "SELECT sym, count(), sum(k) FROM mid_cut_t " + interval + " GROUP BY sym ORDER BY sym", expectedMidGroup);
                readEvidence(compiler, context, "SELECT ts, k, left(wide, 20) FROM mid_cut_t " + interval + " LIMIT 25", expectedMidLim25);
                readEvidence(compiler, context, "SELECT ts, k, left(wide, 20) FROM mid_cut_t " + interval + " LIMIT -25", expectedMidLimNeg25);
                readEvidence(compiler, context, "SELECT ts, k, left(wide, 20) FROM mid_cut_t " + interval + " ORDER BY ts DESC LIMIT -25", expectedMidDescLimNeg25);
            } finally {
                setProperty(PropertyKey.CAIRO_PARQUET_PAGE_INDEX_MIN_SLICE_ROWS, ParquetMetaFileReader.DEFAULT_MIN_SLICE_ROWS);
            }
        });
    }

    @Test
    public void testMultiRowGroupSmallFirstRgActivatesPageIndexOnSecondRg() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 10_000);
        try {
            runParallel((engine, compiler, context) -> {
                final String twoRgDdl = """
                        CREATE TABLE %s (
                            ts TIMESTAMP,
                            k LONG,
                            payload VARCHAR
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""";
                engine.execute(String.format(twoRgDdl, "two_rg_pi"), context);
                // RG 0 (rows 1..10_000): tiny constant payload -> projected RG 0 compressed bytes << 128 KiB
                // (so RG 0 skips PageIndexTask in explicit IO, leaving pageIndexPtr == 0).
                // RG 1 (rows 10_001..20_000): wide high-entropy payload -> projected RG 1 compressed bytes >> 128 KiB
                // (so RG 1 loads PageIndex and attaches pageIndexPtr != 0; Finding #6 ensures
                // ParquetPartitionDecoder.isSamePageFrameBinding() picks up the new pageIndexPtr!).
                engine.execute("""
                        INSERT INTO two_rg_pi
                        SELECT ('2024-12-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                            x,
                            CASE WHEN x <= 10_000 THEN 'a'
                                 ELSE rnd_str(128, 128, 0)
                            END
                        FROM long_sequence(20_000)""", context);
                engine.execute("INSERT INTO two_rg_pi VALUES ('2024-12-02T00:00:00.000000Z', 0, 'tail')", context);
                // Native twin on BATCH provides exact rnd_str payloads while exact row counts / keys are asserted independently.
                engine.execute(String.format(twoRgDdl, "two_rg_native"), context);
                engine.execute("INSERT INTO two_rg_native SELECT * FROM two_rg_pi", context);
                engine.execute("ALTER TABLE two_rg_pi CONVERT PARTITION TO PARQUET LIST '2024-12-01'", context);

                // Use 1 worker so the SAME worker visits RG 0 first (pageIndexPtr == 0) and then RG 1 (pageIndexPtr != 0),
                // directly exercising ParquetPartitionDecoder.isSamePageFrameBinding()!
                try (SqlExecutionContextImpl singleWorkerCtx = new SqlExecutionContextImpl(engine, 1)
                        .with(context.getSecurityContext(), null, null, -1, null)) {
                    final String fullRg1Sql = "SELECT k, payload FROM two_rg_pi WHERE ts IN '2024-12-01' AND k > 10_000";
                    final String expectedFullRg1 = batchRows(compiler, singleWorkerCtx, fullRg1Sql.replace("two_rg_pi", "two_rg_native"));
                    Assert.assertEquals(10_001, expectedFullRg1.split("\n", -1).length - 1);
                    Assert.assertTrue(expectedFullRg1.startsWith("k\tpayload\n10001\t"));
                    final PlanAnalysis fullRg1Ev = readEvidence(compiler, singleWorkerCtx, fullRg1Sql, expectedFullRg1);
                    final long fullRg1Pages = fullRg1Ev.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
                    final long fullRg1Read = fullRg1Ev.getMetric(PlanAnalysis.Metric.READ_BYTES);
                    Assert.assertTrue("expected multi-page RG 1, got " + fullRg1Pages,
                            fullRg1Pages >= 20);

                    // Touch RG 0 (k = 500) AND narrow slice of RG 1 (k BETWEEN 15_000 AND 15_050) in one query!
                    final String twoRgSql = "SELECT k, payload FROM two_rg_pi WHERE ts IN '2024-12-01' AND k >= 1 AND k <= 20_000 AND (k = 500 OR (k >= 15_000 AND k <= 15_050))";
                    final String expectedTwoRg = batchRows(compiler, singleWorkerCtx, twoRgSql.replace("two_rg_pi", "two_rg_native"));
                    Assert.assertEquals(53, expectedTwoRg.split("\n", -1).length - 1);
                    Assert.assertTrue(expectedTwoRg.startsWith("k\tpayload\n500\ta\n15000\t"));
                    final PlanAnalysis twoRgEv = readEvidence(compiler, singleWorkerCtx, twoRgSql, expectedTwoRg);
                    // Even with RG 0 touched, RG 1 must be pruned/sought cleanly once pageIndexPtr attaches.
                    final String rg1PrunedSql = "SELECT k, payload FROM two_rg_pi WHERE ts IN '2024-12-01' AND k BETWEEN 15_000 AND 15_050";
                    final String expectedRg1Pruned = batchRows(compiler, singleWorkerCtx, rg1PrunedSql.replace("two_rg_pi", "two_rg_native"));
                    Assert.assertEquals(52, expectedRg1Pruned.split("\n", -1).length - 1);
                    Assert.assertTrue(expectedRg1Pruned.startsWith("k\tpayload\n15000\t"));
                    final PlanAnalysis rg1PrunedEv = readEvidence(compiler, singleWorkerCtx, rg1PrunedSql, expectedRg1Pruned);
                    final long rg1PrunedPages = rg1PrunedEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
                    final long rg1PrunedRead = rg1PrunedEv.getMetric(PlanAnalysis.Metric.READ_BYTES);
                    final long twoRgRead = twoRgEv.getMetric(PlanAnalysis.Metric.READ_BYTES);
                    Assert.assertTrue("RG 1 must activate Page Index pruning [pruned="
                                    + rg1PrunedPages + ", full=" + fullRg1Pages + ']',
                            rg1PrunedPages * 4 < fullRg1Pages);
                    if ("io".equals(readMode)) {
                        Assert.assertTrue("RG 1 explicit IO must drop readBytes sharply [pruned="
                                        + rg1PrunedRead + ", full=" + fullRg1Read + ']',
                                rg1PrunedRead * 4 < fullRg1Read);
                        Assert.assertTrue("RG 0 + narrow RG 1 must read far less than full RG 1 [twoRg="
                                        + twoRgRead + ", fullRg1=" + fullRg1Read + ']',
                                twoRgRead < fullRg1Read);
                    }
                }
            });
        } finally {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100_000);
        }
    }

    @Test
    public void testExplicitIoPageIndexOsErrorAndConcurrentRewindHandOffStress() throws Exception {
        if (!"io".equals(readMode)) {
            return;
        }
        final Set<Long> parquetFds = ConcurrentHashMap.newKeySet();
        final AtomicBoolean failNextRead = new AtomicBoolean();
        final AtomicBoolean holdNextRead = new AtomicBoolean();
        final AtomicInteger heldCount = new AtomicInteger();
        final CountDownLatch[] enteredRef = new CountDownLatch[1];
        final CountDownLatch[] releaseRef = new CountDownLatch[1];
        final FilesFacade faultFf = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                parquetFds.remove(fd);
                return super.close(fd);
            }

            @Override
            public int errno() {
                return failNextRead.get() ? 5 : super.errno();
            }

            @Override
            public long openRO(LPSZ name) {
                return track(super.openRO(name), name);
            }

            @Override
            public long openRODirect(LPSZ name) {
                return track(super.openRODirect(name), name);
            }

            @Override
            public long openRONoCache(LPSZ name) {
                return track(super.openRONoCache(name), name);
            }

            @Override
            public long read(long fd, long buf, long len, long offset) {
                if (parquetFds.contains(fd)) {
                    if (failNextRead.compareAndSet(true, false)) {
                        return -1;
                    }
                    if (holdNextRead.compareAndSet(true, false)) {
                        heldCount.incrementAndGet();
                        enteredRef[0].countDown();
                        TestUtils.await(releaseRef[0]);
                    }
                }
                return super.read(fd, buf, len, offset);
            }

            private long track(long fd, LPSZ name) {
                if (fd >= 0 && Utf8s.endsWithAscii(name, PARQUET_PARTITION_NAME)) {
                    parquetFds.add(fd);
                }
                return fd;
            }
        };

        assertMemoryLeak(faultFf, () -> TestUtils.execute(newPool(), (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE fault_pi (
                        ts TIMESTAMP,
                        k LONG,
                        payload VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
            engine.execute("""
                    INSERT INTO fault_pi
                    SELECT ('2024-12-10'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                        x,
                        rpad('flt_' || x, 160, 'f')
                    FROM long_sequence(20_000)""", context);
            engine.execute("INSERT INTO fault_pi VALUES ('2024-12-11T00:00:00.000000Z', 0, 'tail')", context);
            engine.execute("ALTER TABLE fault_pi CONVERT PARTITION TO PARQUET LIST '2024-12-10'", context);

            final String sql = "SELECT k, payload FROM fault_pi WHERE ts IN '2024-12-10' AND k BETWEEN 10_000 AND 10_050";
            final StringSink expectedFault = new StringSink();
            expectedFault.put("k\tpayload\n");
            for (long x = 10_000; x <= 10_050; x++) {
                expectedFault.put(x).put('\t').put(rpad("flt_" + x, 160, 'f')).put('\n');
            }

            // Part A: Real OS I/O error (-1) inside PageIndexTask MUST propagate as CairoException (never swallowed).
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            failNextRead.set(true);
            try {
                TestUtils.printSql(compiler, context, sql, new StringSink());
                Assert.fail("expected CairoException on real OS read error inside PageIndexTask");
            } catch (CairoException e) {
                TestUtils.assertContains(e.getFlyweightMessage(), "could not read parquet file");
            } finally {
                failNextRead.set(false);
                context.setQueryEngine(previousEngine);
            }
            // Healthy retry after OS error succeeds cleanly.
            readEvidence(compiler, context, sql, expectedFault);

            // Part B: Concurrent hand-off + rewind/reuse stress with an UnretainedTracker that closes
            // immediately when the cursor closes (verifying untrackMemory + release/complete synchronization
            // across both io and direct_io with zero UAF/race/leak).
            final AtomicInteger handOffs = new AtomicInteger();
            final AtomicInteger settled = new AtomicInteger();
            final CountDownLatch[] settledLatchRef = new CountDownLatch[1];
            engine.getFileReadPool().setTaskReleaseObserver(new FileTask.ReleaseObserver() {
                @Override
                public void onHandOff(FileTask task) {
                    handOffs.incrementAndGet();
                }

                @Override
                public void onSettled(FileTask task) {
                    settled.incrementAndGet();
                    final CountDownLatch l = settledLatchRef[0];
                    if (l != null) {
                        l.countDown();
                    }
                }
            });
            final TaskWait.Sink previous = TaskWait.enter(wait -> {
            });
            try {
                for (int iter = 0; iter < 6; iter++) {
                    engine.releaseInactive();
                    enteredRef[0] = new CountDownLatch(1);
                    releaseRef[0] = new CountDownLatch(1);
                    settledLatchRef[0] = new CountDownLatch(1);
                    final int beforeHandOff = handOffs.get();
                    try (UnretainedTestTracker tracker = new UnretainedTestTracker(0)) {
                        try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 4)
                                .with(context.getSecurityContext(), null, null, -1, null)) {
                            ctx.setQueryEngine(QueryEngine.BATCH);
                            ctx.setMemoryTracker(tracker);
                            try (RecordCursorFactory factory = compiler.compile(sql, ctx).getRecordCursorFactory()) {
                                holdNextRead.set(true);
                                try (RecordCursor cursor = factory.getCursor(ctx)) {
                                    final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                                    Assert.assertEquals(ResultBatch.Status.PENDING, batch.poll());
                                    Assert.assertTrue("iter " + iter + ": PageIndexTask read did not enter",
                                            enteredRef[0].await(30, TimeUnit.SECONDS));
                                    if ((iter & 1) == 1) {
                                        // Exercise cursor.toTop() (rewind -> IoRowGroups.reset -> PageIndexTask.release(false))
                                        // while PageIndexTask is actively running on a worker thread!
                                        cursor.toTop();
                                    }
                                }
                                Assert.assertEquals("iter " + iter + ": tracker must be credited immediately at hand-off",
                                        0, tracker.getUsed());
                                Assert.assertEquals("iter " + iter + ": expected hand-off",
                                        beforeHandOff + 1, handOffs.get());
                            }
                        }
                    }
                    // UnretainedTestTracker is now DESTROYED before releasing the blocked worker!
                    // Worker must finish and free its buffers without touching the closed tracker.
                    releaseRef[0].countDown();
                    Assert.assertTrue("iter " + iter + ": handed-off PageIndexTask did not settle",
                            settledLatchRef[0].await(30, TimeUnit.SECONDS));
                }
                Assert.assertEquals("every hand-off must settle exactly once", handOffs.get(), settled.get());
            } finally {
                if (releaseRef[0] != null) {
                    releaseRef[0].countDown();
                }
                holdNextRead.set(false);
                TaskWait.enter(previous);
                engine.getFileReadPool().setTaskReleaseObserver(null);
            }
            readEvidence(compiler, context, sql, expectedFault);
        }, configuration, LOG));
    }

    @Test
    public void testExplicitIoPageIndexMemoryTrackerOomAndSlicedLateMaterialization() throws Exception {
        if (!"io".equals(readMode)) {
            return;
        }
        runParallel((engine, compiler, context) -> {
            // Part A: Per-query MemoryTracker OOM during explicit-IO PageIndexTask.
            // Many wide columns make the coalesced page-index tail (~400-800 KiB) exceed a tight per-query
            // tracker limit while querying only (ts, k, c0) (~180 KiB >= 128 KiB MIN_IO_PAGE_INDEX_RG_BYTES)
            // still fits inside the tight limit once PageIndexTask falls back on OOM.
            final StringBuilder create = new StringBuilder("CREATE TABLE oom_pi (ts TIMESTAMP, k LONG, c0 VARCHAR");
            final StringBuilder insert = new StringBuilder(
                    "INSERT INTO oom_pi SELECT ('2024-12-20'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP, x, rnd_str(8, 8, 0)");
            final StringBuilder tail = new StringBuilder("INSERT INTO oom_pi VALUES ('2024-12-21T00:00:00.000000Z', 0, 't'");
            for (int c = 1; c <= 5; c++) {
                create.append(", c").append(c).append(" VARCHAR");
                insert.append(", rpad('col").append(c).append("_' || x, 128, 'a')");
                tail.append(", 't'");
            }
            create.append(") TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            insert.append(" FROM long_sequence(32_000)");
            tail.append(')');
            engine.execute(create.toString(), context);
            engine.execute(insert.toString(), context);
            engine.execute(tail.toString(), context);
            engine.execute("ALTER TABLE oom_pi CONVERT PARTITION TO PARQUET LIST '2024-12-20'", context);

            final String oomSql = "SELECT count(), sum(k), max(length(c0)) FROM oom_pi WHERE ts IN '2024-12-20' AND k BETWEEN 18_000 AND 18_100";
            final String expectedOom = "count\tsum\tmax\n101\t1823050\t8\n";

            // Force fresh ParquetFile open so ensurePageIndex runs under the tight MemoryTracker!
            // Choose limit = tailBytes - 32 KiB so PageIndexTask's tail buffer exceeds the limit
            // while ChunkWindow for (k, c0) fits cleanly.
            final Path oomParquet = findParquetFile(engine, "oom_pi");
            engine.releaseInactive();
            final byte[] oomFileBytes = Files.readAllBytes(oomParquet);
            final List<ChunkIndexMeta> oomMetas = parseRg0IndexMetas(oomFileBytes);
            long minIndexOff = Long.MAX_VALUE;
            for (ChunkIndexMeta cm : oomMetas) {
                if (cm.columnIndexOffset > 0 && cm.columnIndexOffset < minIndexOff) {
                    minIndexOff = cm.columnIndexOffset;
                }
                if (cm.offsetIndexOffset > 0 && cm.offsetIndexOffset < minIndexOff) {
                    minIndexOff = cm.offsetIndexOffset;
                }
            }
            final long tailBytes = oomFileBytes.length - 8L - minIndexOff;
            Assert.assertTrue("expected coalesced tail in (450 KiB, 1 MiB], got " + tailBytes,
                    tailBytes > (450L << 10) && tailBytes <= (1L << 20));
            final long tightLimit = tailBytes - (32L << 10);

            final PlanAnalysis oomEv = PlanAnalysis.forMetrics();
            try (UnretainedTestTracker tightTracker = new UnretainedTestTracker(tightLimit)) {
                try (SqlExecutionContextImpl oomCtx = new SqlExecutionContextImpl(engine, 1)
                        .with(context.getSecurityContext(), null, null, -1, null)) {
                    oomCtx.setQueryEngine(QueryEngine.BATCH);
                    oomCtx.setMemoryTracker(tightTracker);
                    try (
                            BatchMetrics ignored = BatchMetrics.open(oomEv);
                            RecordCursorFactory factory = compiler.compile(oomSql, oomCtx).getRecordCursorFactory();
                            RecordCursor cursor = factory.getCursor(oomCtx)
                    ) {
                        TestUtils.assertCursor(expectedOom, cursor, factory.getMetadata(), true, new StringSink());
                    }
                    Assert.assertEquals("tight tracker must have 0 bytes retained after OOM fallback",
                            0, tightTracker.getUsed());
                }
            }
            // Subsequent unconstrained query MUST still be able to load Page Index (OOM must not poison ParquetFile!)
            // and prune pages sharply compared to the OOM fallback run.
            final PlanAnalysis prunedAfterOomEv = readEvidence(compiler, context, oomSql, expectedOom);
            final long prunedAfterOomPages = prunedAfterOomEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
            final long oomFallbackPages = oomEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
            Assert.assertTrue("unconstrained query after PageIndexTask OOM must still prune pages [pruned="
                            + prunedAfterOomPages + ", oomFallback=" + oomFallbackPages + ']',
                    prunedAfterOomPages * 3 < oomFallbackPages);

            // Part B: Explicit-IO late materialization read-byte assertion on a SLICED + PAGE-PRUNED RG (Finding #9).
            engine.execute("""
                    CREATE TABLE sliced_late_pi (
                        ts TIMESTAMP,
                        k LONG,
                        tag LONG,
                        p1 VARCHAR,
                        p2 VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
            engine.execute("""
                    INSERT INTO sliced_late_pi
                    SELECT ('2024-12-25'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                        x,
                        CASE WHEN x = 5_000 OR x = 15_000 THEN 777L WHEN x % 2 = 0 THEN 0L ELSE 1_000L END,
                        rpad('lp1_' || x, 160, 'a'),
                        rpad('lp2_' || x, 160, 'b')
                    FROM long_sequence(20_000)""", context);
            engine.execute("INSERT INTO sliced_late_pi VALUES ('2024-12-26T00:00:00.000000Z', 0, 0, 't', 't')", context);
            engine.execute("ALTER TABLE sliced_late_pi CONVERT PARTITION TO PARQUET LIST '2024-12-25'", context);

            final StringSink expectedFullLate = new StringSink();
            expectedFullLate.put("k\ttag\tp1\tp2\n");
            for (long x = 1; x <= 20_000; x++) {
                final long tag = (x == 5_000 || x == 15_000) ? 777L : ((x % 2 == 0) ? 0L : 1_000L);
                expectedFullLate.put(x).put('\t').put(tag).put('\t')
                        .put(rpad("lp1_" + x, 160, 'a')).put('\t').put(rpad("lp2_" + x, 160, 'b')).put('\n');
            }
            final PlanAnalysis fullLateEv = readEvidence(compiler, context,
                    "SELECT k, tag, p1, p2 FROM sliced_late_pi WHERE ts IN '2024-12-25'", expectedFullLate);

            setProperty(PropertyKey.CAIRO_PARQUET_PAGE_INDEX_MIN_SLICE_ROWS, 2_000);
            try {
                // k BETWEEN 2_000 AND 18_000 prunes outer pages and slices surviving span into multiple sub-RG morsels;
                // sparse tag = 777 triggers late materialization on each sub-RG slice (isWholeFrame() == true!).
                final String expectedSlicedSparse = "k\ttag\tp1\tp2\n"
                        + "5000\t777\t" + rpad("lp1_5000", 160, 'a') + '\t' + rpad("lp2_5000", 160, 'b') + '\n'
                        + "15000\t777\t" + rpad("lp1_15000", 160, 'a') + '\t' + rpad("lp2_15000", 160, 'b') + '\n';
                final PlanAnalysis slicedSparseEv = readEvidence(compiler, context,
                        "SELECT k, tag, p1, p2 FROM sliced_late_pi WHERE ts IN '2024-12-25' AND k BETWEEN 2_000 AND 18_000 AND tag = 777",
                        expectedSlicedSparse);
                final long slicedSparseMorsels = slicedSparseEv.getMetric(PlanAnalysis.Metric.MORSELS);
                final long slicedSparseRead = slicedSparseEv.getMetric(PlanAnalysis.Metric.READ_BYTES);
                final long fullLateRead = fullLateEv.getMetric(PlanAnalysis.Metric.READ_BYTES);
                final long slicedSparsePages = slicedSparseEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
                final long fullLatePages = fullLateEv.getMetric(PlanAnalysis.Metric.DECOMPRESSED_PAGES);
                Assert.assertTrue("expected sliced sub-RG morsels > 1, got " + slicedSparseMorsels,
                        slicedSparseMorsels > 1);
                Assert.assertTrue("sliced explicit-IO late materialization must cut readBytes sharply [sparse="
                                + slicedSparseRead + ", full=" + fullLateRead + ']',
                        slicedSparseRead * 2 < fullLateRead);
                Assert.assertTrue("sliced explicit-IO late materialization must cut decompressedPages sharply [sparse="
                                + slicedSparsePages + ", full=" + fullLatePages + ']',
                        slicedSparsePages * 2 < fullLatePages);
            } finally {
                setProperty(PropertyKey.CAIRO_PARQUET_PAGE_INDEX_MIN_SLICE_ROWS, ParquetMetaFileReader.DEFAULT_MIN_SLICE_ROWS);
            }
        });
    }

    private static final int PATCH_BAD_OFFSET = 0;
    private static final int PATCH_BAD_SIZE = 1;
    private static final int PATCH_SHIFTED_FIRST_ROW = 2;

    private static final class ChunkIndexMeta {
        long offsetIndexOffset;
        int offsetIndexLength;
        long columnIndexOffset;
        int columnIndexLength;
    }

    private static final class UnretainedTestTracker extends MemoryTracker {
        UnretainedTestTracker(long limitBytes) {
            if (limitBytes > 0) {
                Unsafe.putLongVolatile(nativeAddress() + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET, limitBytes);
            }
        }

        @Override
        public void close() {
            if (nativeAddress() != 0) {
                destroyNativeBlock();
            }
        }

        @Override
        public long getQueryId() {
            return 1;
        }

        @Override
        public MemoryTrackerWorkload getWorkload() {
            return MemoryTrackerWorkload.MAT_VIEW_REFRESH;
        }
    }

    private static final class CompactReader {
        private final byte[] buf;
        private final int end;
        private int pos;

        CompactReader(byte[] buf, int start, int end) {
            this.buf = buf;
            this.pos = start;
            this.end = end;
        }

        int pos() {
            return pos;
        }

        int readU8() {
            Assert.assertTrue(pos < end);
            return buf[pos++] & 0xFF;
        }

        long readVarint() {
            long result = 0;
            int shift = 0;
            while (true) {
                final int b = readU8();
                result |= (long) (b & 0x7F) << shift;
                if ((b & 0x80) == 0) {
                    return result;
                }
                shift += 7;
            }
        }

        long readZigZag() {
            final long u = readVarint();
            return (u >>> 1) ^ -(u & 1L);
        }

        int[] readFieldHeader(int lastFieldId) {
            final int b = readU8();
            if (b == 0) {
                return new int[]{0, 0};
            }
            final int type = b & 0x0F;
            final int delta = (b >>> 4) & 0x0F;
            final int fieldId = delta != 0 ? lastFieldId + delta : (int) readZigZag();
            return new int[]{fieldId, type};
        }

        int[] readListHeader() {
            final int b = readU8();
            int len = (b >>> 4) & 0x0F;
            final int elemType = b & 0x0F;
            if (len == 15) {
                len = (int) readVarint();
            }
            return new int[]{elemType, len};
        }

        void skipField(int type) {
            switch (type) {
                case 1, 2 -> {
                }
                case 3 -> pos += 1;
                case 4, 5, 6 -> readVarint();
                case 7 -> pos += 8;
                case 8 -> {
                    final int len = (int) readVarint();
                    pos += len;
                }
                case 9, 10 -> {
                    final int[] lh = readListHeader();
                    for (int i = 0; i < lh[1]; i++) {
                        if (lh[0] == 1 || lh[0] == 2) {
                            pos += 1;
                        } else {
                            skipField(lh[0]);
                        }
                    }
                }
                case 11 -> {
                    final int len = (int) readVarint();
                    if (len > 0) {
                        final int kv = readU8();
                        final int kt = (kv >>> 4) & 0x0F;
                        final int vt = kv & 0x0F;
                        for (int i = 0; i < len; i++) {
                            skipField(kt);
                            skipField(vt);
                        }
                    }
                }
                case 12 -> {
                    int last = 0;
                    while (true) {
                        final int[] fh = readFieldHeader(last);
                        if (fh[1] == 0) {
                            break;
                        }
                        last = fh[0];
                        skipField(fh[1]);
                    }
                }
                default -> throw new AssertionError("unexpected Thrift compact type: " + type);
            }
        }
    }

    private static void writeVarint(ByteArrayOutputStream out, long v) {
        long u = v;
        while ((u & ~0x7FL) != 0) {
            out.write((int) ((u & 0x7FL) | 0x80L));
            u >>>= 7;
        }
        out.write((int) (u & 0x7FL));
    }

    private static void writeZigZag(ByteArrayOutputStream out, long v) {
        writeVarint(out, (v << 1) ^ (v >> 63));
    }

    private static List<ChunkIndexMeta> parseRg0IndexMetas(byte[] fileBytes) {
        final int footerLen = ByteBuffer.wrap(fileBytes, fileBytes.length - 8, 4)
                .order(ByteOrder.LITTLE_ENDIAN).getInt();
        final int footerStart = fileBytes.length - 8 - footerLen;
        final CompactReader r = new CompactReader(fileBytes, footerStart, footerStart + footerLen);
        int lastId = 0;
        while (true) {
            final int[] fh = r.readFieldHeader(lastId);
            if (fh[1] == 0) {
                break;
            }
            lastId = fh[0];
            if (fh[0] == 4 && fh[1] == 9) { // row_groups
                final int[] rgList = r.readListHeader();
                Assert.assertTrue("expected at least 1 row group", rgList[1] >= 1);
                final List<ChunkIndexMeta> cols = new ArrayList<>();
                int rgLast = 0;
                while (true) {
                    final int[] rgFh = r.readFieldHeader(rgLast);
                    if (rgFh[1] == 0) {
                        break;
                    }
                    rgLast = rgFh[0];
                    if (rgFh[0] == 1 && rgFh[1] == 9) { // columns
                        final int[] colList = r.readListHeader();
                        for (int c = 0; c < colList[1]; c++) {
                            final ChunkIndexMeta meta = new ChunkIndexMeta();
                            int colLast = 0;
                            while (true) {
                                final int[] colFh = r.readFieldHeader(colLast);
                                if (colFh[1] == 0) {
                                    break;
                                }
                                colLast = colFh[0];
                                switch (colFh[0]) {
                                    case 4 -> meta.offsetIndexOffset = r.readZigZag();
                                    case 5 -> meta.offsetIndexLength = (int) r.readZigZag();
                                    case 6 -> meta.columnIndexOffset = r.readZigZag();
                                    case 7 -> meta.columnIndexLength = (int) r.readZigZag();
                                    default -> r.skipField(colFh[1]);
                                }
                            }
                            cols.add(meta);
                        }
                    } else {
                        r.skipField(rgFh[1]);
                    }
                }
                return cols;
            } else {
                r.skipField(fh[1]);
            }
        }
        throw new AssertionError("row_groups not found in Parquet footer");
    }

    private static void patchOffsetIndexInPlace(byte[] fileBytes, int oiOff, int oiLen, int mode) {
        final CompactReader r = new CompactReader(fileBytes, oiOff, oiOff + oiLen);
        final int[] fh = r.readFieldHeader(0);
        Assert.assertEquals(1, fh[0]);
        Assert.assertEquals(9, fh[1]);
        final int[] lh = r.readListHeader();
        final int count = lh[1];
        Assert.assertTrue("expected multi-page OffsetIndex (count >= 3), got " + count, count >= 3);
        final long[] offsets = new long[count];
        final int[] sizes = new int[count];
        final long[] firstRows = new long[count];
        for (int i = 0; i < count; i++) {
            int last = 0;
            while (true) {
                final int[] pf = r.readFieldHeader(last);
                if (pf[1] == 0) {
                    break;
                }
                last = pf[0];
                switch (pf[0]) {
                    case 1 -> offsets[i] = r.readZigZag();
                    case 2 -> sizes[i] = (int) r.readZigZag();
                    case 3 -> firstRows[i] = r.readZigZag();
                    default -> r.skipField(pf[1]);
                }
            }
        }
        switch (mode) {
            case PATCH_BAD_OFFSET -> {
                offsets[1] += 1;
                sizes[1] -= 1;
            }
            case PATCH_BAD_SIZE -> sizes[1] -= 4;
            case PATCH_SHIFTED_FIRST_ROW -> {
                // Decrement page 1's first_row_index (still > 0 == firstRows[0] and < firstRows[2]) so zigzag
                // length never grows past the original OffsetIndex byte length.
                Assert.assertTrue(firstRows[1] > 1);
                firstRows[1] -= 1;
            }
            default -> throw new AssertionError("unknown patch mode: " + mode);
        }
        final ByteArrayOutputStream out = new ByteArrayOutputStream(oiLen);
        out.write(0x19); // field 1 (delta=1), list
        if (count < 15) {
            out.write((count << 4) | 12); // len + struct
        } else {
            out.write(0xFC); // len=15 + struct(12)
            writeVarint(out, count);
        }
        for (int i = 0; i < count; i++) {
            out.write(0x16); // field 1 (delta=1), i64
            writeZigZag(out, offsets[i]);
            out.write(0x15); // field 2 (delta=1), i32
            writeZigZag(out, sizes[i]);
            out.write(0x16); // field 3 (delta=1), i64
            writeZigZag(out, firstRows[i]);
            out.write(0x00); // stop PageLocation
        }
        out.write(0x00); // stop OffsetIndex
        final byte[] encoded = out.toByteArray();
        Assert.assertTrue("patched OffsetIndex exceeded original length [" + encoded.length + " > " + oiLen + ']',
                encoded.length <= oiLen);
        System.arraycopy(encoded, 0, fileBytes, oiOff, encoded.length);
    }

    private static boolean stripColumnIndexNullCountsInPlace(byte[] fileBytes, int ciOff, int ciLen) {
        final CompactReader r = new CompactReader(fileBytes, ciOff, ciOff + ciLen);
        int last = 0;
        while (true) {
            final int fieldPos = r.pos();
            final int[] fh = r.readFieldHeader(last);
            if (fh[1] == 0) {
                return false;
            }
            last = fh[0];
            if (fh[0] == 5) { // null_counts (optional list<i64>)
                fileBytes[fieldPos] = 0x00; // COMPACT_STOP omits optional null_counts cleanly
                return true;
            }
            r.skipField(fh[1]);
        }
    }

    @Test
    public void testLegacyEngineUntouchedByPageIndexAndSlicing() throws Exception {
        runParallel((engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE legacy_pi (
                        ts TIMESTAMP,
                        k LONG,
                        v VARCHAR
                    ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", context);
            engine.execute("""
                    INSERT INTO legacy_pi
                    SELECT ('2024-06-01'::TIMESTAMP + x * 1_000_000L)::TIMESTAMP,
                        x,
                        rpad('leg_' || x, 128, 'z')
                    FROM long_sequence(12_000)""", context);
            engine.execute("INSERT INTO legacy_pi VALUES ('2024-06-02T00:00:00.000000Z', 0, 'tail')", context);
            engine.execute("ALTER TABLE legacy_pi CONVERT PARTITION TO PARQUET LIST '2024-06-01'", context);

            setProperty(PropertyKey.CAIRO_PARQUET_PAGE_INDEX_MIN_SLICE_ROWS, 1_000);
            try {
                context.setQueryEngine(QueryEngine.LEGACY);
                try (RecordCursorFactory factory = compiler.compile(
                        "SELECT k, v FROM legacy_pi WHERE ts IN '2024-06-01'", context).getRecordCursorFactory()) {
                    Assert.assertTrue(factory.supportsPageFrameCursor());
                    try (PageFrameCursor pfc = factory.getPageFrameCursor(context, PartitionFrameCursorFactory.ORDER_ASC)) {
                        int frameCount = 0;
                        PageFrame frame;
                        while ((frame = pfc.next()) != null) {
                            frameCount++;
                            Assert.assertEquals(0, frame.getParquetRowGroupLo());
                            Assert.assertEquals(12_000, frame.getParquetRowGroupHi());
                        }
                        Assert.assertEquals("LEGACY cursor must emit exactly 1 unsliced frame for 1-RG partition", 1, frameCount);
                    }
                }
                try (RecordCursorFactory factory = compiler.compile(
                        "SELECT k, v FROM legacy_pi WHERE ts IN '2024-06-01' ORDER BY ts DESC", context).getRecordCursorFactory()) {
                    if (factory.supportsPageFrameCursor()) {
                        try (PageFrameCursor pfc = factory.getPageFrameCursor(context, PartitionFrameCursorFactory.ORDER_DESC)) {
                            int frameCount = 0;
                            PageFrame frame;
                            while ((frame = pfc.next()) != null) {
                                frameCount++;
                                Assert.assertEquals(0, frame.getParquetRowGroupLo());
                                Assert.assertEquals(12_000, frame.getParquetRowGroupHi());
                            }
                            Assert.assertEquals("LEGACY backward cursor must emit exactly 1 unsliced frame", 1, frameCount);
                        }
                    }
                }
            } finally {
                setProperty(PropertyKey.CAIRO_PARQUET_PAGE_INDEX_MIN_SLICE_ROWS, ParquetMetaFileReader.DEFAULT_MIN_SLICE_ROWS);
            }
        });
    }

    private static Path findParquetFile(io.questdb.cairo.CairoEngine engine, String tableName) throws Exception {
        final TableToken token = engine.verifyTableName(tableName);
        final Path tableDir = Path.of(root, token.getDirName());
        try (Stream<Path> walk = Files.walk(tableDir)) {
            return walk.filter(p -> p.getFileName().toString().equals(PARQUET_PARTITION_NAME))
                    .findFirst()
                    .orElseThrow();
        }
    }

    private static TestWorkerPool newPool() {
        return new TestWorkerPool("page-index", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
    }

    private static void assertBetween(long value, long lo, long hi) {
        Assert.assertTrue(value + " is not in [" + lo + ", " + hi + ']', value >= lo && value <= hi);
    }

    private static String batchRows(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        final StringSink sink = new StringSink();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            TestUtils.printSql(compiler, context, sql, sink);
            return sink.toString();
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static String expectedLwJoin(long baseTs, LongPredicate kMatches) {
        long count = 0;
        long sumN = 0;
        String maxP = null;
        long maxTs = Long.MIN_VALUE;
        for (long x = 1; x <= 200_000; x++) {
            final long k = x - 1;
            if (!kMatches.test(k)) {
                continue;
            }
            count++;
            sumN += x % 13;
            if (x % 11 != 0) {
                final String p = rpad("p_" + x, 60, 'x');
                if (maxP == null || p.compareTo(maxP) > 0) {
                    maxP = p;
                }
            }
            final long ts = baseTs + (k / 50_000) * 86_400_000_000L + (k % 50_000) * 1_000_000L;
            if (ts > maxTs) {
                maxTs = ts;
            }
        }
        final StringSink sink = new StringSink();
        sink.put("count\tsum\tmax\tmax1\n");
        sink.put(count).put('\t');
        if (count == 0) {
            sink.put("null\t\t\n");
        } else {
            sink.put(sumN).put('\t');
            if (maxP != null) {
                sink.put(maxP);
            }
            sink.put('\t');
            MicrosFormatUtils.appendDateTimeUSec(sink, maxTs);
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String expectedLwScan(long baseTs, long nativeTs, LongPredicate kMatches, boolean desc) {
        final StringSink sink = new StringSink();
        sink.put("ts\tk\td\tp\tn\n");
        if (desc && kMatches.test(-1L)) {
            MicrosFormatUtils.appendDateTimeUSec(sink, nativeTs);
            sink.put("\t-1\t1.0\tnative\t1\n");
        }
        final long start = desc ? 200_000 : 1;
        final long end = desc ? 0 : 200_001;
        final long step = desc ? -1 : 1;
        for (long x = start; x != end; x += step) {
            final long k = x - 1;
            if (!kMatches.test(k)) {
                continue;
            }
            final long ts = baseTs + (k / 50_000) * 86_400_000_000L + (k % 50_000) * 1_000_000L;
            MicrosFormatUtils.appendDateTimeUSec(sink, ts);
            sink.put('\t').put(k).put('\t');
            if (x % 7 == 0) {
                sink.put("null");
            } else {
                sink.put(x * 0.25);
            }
            sink.put('\t');
            if (x % 11 != 0) {
                sink.put(rpad("p_" + x, 60, 'x'));
            }
            sink.put('\t').put(x % 13).put('\n');
        }
        if (!desc && kMatches.test(-1L)) {
            MicrosFormatUtils.appendDateTimeUSec(sink, nativeTs);
            sink.put("\t-1\t1.0\tnative\t1\n");
        }
        return sink.toString();
    }

    private static String lpad5(long x) {
        final String s = Long.toString(x);
        return s.length() >= 5 ? s : "00000".substring(s.length()) + s;
    }

    private static PlanAnalysis readEvidence(SqlCompiler compiler, SqlExecutionContext context, String sql, CharSequence expected) throws Exception {
        return readEvidence(compiler, context, sql, expected, 0);
    }

    /**
     * Checks the rows of {@code sql} on the batch engine against {@code expected}, and returns what the batch engine
     * counted under a query memory limit of {@code limit} bytes, or none when 0.
     */
    private static PlanAnalysis readEvidence(SqlCompiler compiler, SqlExecutionContext context, String sql, CharSequence expected, long limit) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        if (limit != 0) {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
        }
        context.setQueryEngine(QueryEngine.BATCH);
        try (
                BatchMetrics metrics = BatchMetrics.open();
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
            return metrics.metrics();
        } catch (AssertionError e) {
            throw new AssertionError(sql, e);
        } finally {
            context.setQueryEngine(previousEngine);
            if (limit != 0) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        }
    }

    private static PlanAnalysis readParquetMatchesNative(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String parquetSql,
            String parquetTable,
            String nativeTable,
            String expectedPrefix
    ) throws Exception {
        final String nativeResult = batchRows(compiler, context, parquetSql.replace(parquetTable, nativeTable));
        Assert.assertTrue("expected prefix [" + expectedPrefix + "] in [" + nativeResult + "] for " + parquetSql,
                nativeResult.startsWith(expectedPrefix));
        return readEvidence(compiler, context, parquetSql, nativeResult);
    }

    private static String rpad(String prefix, int width, char pad) {
        if (prefix.length() >= width) {
            return prefix.substring(0, width);
        }
        final StringBuilder sb = new StringBuilder(width);
        sb.append(prefix);
        while (sb.length() < width) {
            sb.append(pad);
        }
        return sb.toString();
    }

    private static void runParallel(CustomisableRunnable runnable) throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(newPool(), runnable, configuration, LOG));
    }
}
