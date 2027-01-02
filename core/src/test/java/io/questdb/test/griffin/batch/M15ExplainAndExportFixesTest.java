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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cutlass.parquet.CopyExportRequestJob;
import io.questdb.cutlass.parquet.HybridColumnMaterializer;
import io.questdb.cutlass.parquet.ParquetExportMode;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.batch.plan.BatchExplain;
import io.questdb.griffin.batch.plan.BatchJsonExplain;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalNode;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.engine.ExplainPlanFactory;
import io.questdb.griffin.engine.functions.test.TestMatchFunctionFactory;
import io.questdb.std.DirectLongList;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.ParquetTestUtils;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.File;

/**
 * Targeted regression tests for EXPLAIN / EXPLAIN ANALYZE / Parquet export fixes:
 * <ul>
 *     <li>View unwrapping in {@link ParquetExportMode#unwrapFactory} and stale-view verification in
 *     {@code SQLSerialParquetExporter}.</li>
 *     <li>{@link HybridColumnMaterializer#setUpBatch}: field ID parity after column drop/rename,
 *     {@code SYMBOL} + {@code parquetEncodingConfig} retention without {@code batchFrames},
 *     no-null bit-31 safety on {@code LEFT JOIN}/{@code UNION}, and lazy staging buffers.</li>
 *     <li>{@code SQLSerialParquetExporter.recompileSelect} preserving {@code pageFrameRead} and
 *     {@code partitionFormatChangeTolerated} flags.</li>
 *     <li>{@link BatchRecordCursorFactory#analyze}: zero post-close {@code sampleIndexes} re-execution
 *     and runtime adaptive-index outcome capture.</li>
 *     <li>{@link ExplainPlanFactory}: symmetric {@link QueryEngine#BATCH} scoping and zero-copy
 *     {@link BatchExplain#getLineLength}.</li>
 *     <li>{@link PlanAnalysis}: combining multiple runtime notes with compile-time notes cleanly under
 *     both {@code -ea} and {@code -da}.</li>
 * </ul>
 */
public class M15ExplainAndExportFixesTest extends AbstractCairoTest {
    private static String exportRoot;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        exportRoot = temp.newFolder("m15_export").getAbsolutePath();
        inputRoot = exportRoot;
        staticOverrides.setProperty(PropertyKey.CAIRO_SQL_COPY_ROOT, exportRoot);
        staticOverrides.setProperty(PropertyKey.CAIRO_SQL_COPY_EXPORT_ROOT, exportRoot);
        AbstractCairoTest.setUpStatic();
    }

    @Override
    @Before
    public void setUp() {
        super.setUp();
        inputRoot = exportRoot;
        node1.setProperty(PropertyKey.CAIRO_SQL_COPY_EXPORT_ROOT, exportRoot);
        final File dir = new File(exportRoot);
        final File[] files = dir.listFiles();
        if (files != null) {
            for (File f : files) {
                deleteRecursive(f);
            }
        }
    }

    @Test
    public void testExplainAnalyzeAdaptiveIndexRunsKeySubqueryOnceAndReportsRuntimePath() throws Exception {
        assertMemoryLeak(() -> {
            // Partition 1 (2024-01-01): 900/1000 rows have k='hot' (90% > 25% -> Frame Scan), 10/1000 have k='rare' (1% -> Index Scan).
            // Partition 2 (2024-01-02): 10/1000 rows have k='hot' (1% < 25% -> Index Scan when Partition 1 is pruned!).
            execute("CREATE TABLE idx_t (k SYMBOL INDEX, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO idx_t
                    SELECT (CASE WHEN x <= 900 THEN 'hot' WHEN x <= 910 THEN 'rare' ELSE 'other' END)::SYMBOL,
                           x::INT,
                           timestamp_sequence('2024-01-01', 1_000_000L)
                    FROM long_sequence(1_000)""");
            execute("""
                    INSERT INTO idx_t
                    SELECT (CASE WHEN x <= 10 THEN 'hot' ELSE 'other' END)::SYMBOL,
                           (1_000 + x)::INT,
                           timestamp_sequence('2024-01-02', 1_000_000L)
                    FROM long_sequence(1_000)""");
            execute("CREATE TABLE keys (s SYMBOL)");
            execute("INSERT INTO keys VALUES ('rare')");
            execute("CREATE TABLE day2 (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO day2 SELECT timestamp_sequence('2024-01-02', 100_000_000L) FROM long_sequence(5)");

            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // 1. Selective literal adaptive index ('rare', 1% < 25%) -> Index Scan.
                final String selectivePlan = printPlan("EXPLAIN ANALYZE SELECT count() FROM idx_t WHERE k = 'rare'");
                TestUtils.assertContains(selectivePlan, "Index Scan");
                Assert.assertFalse("selective adaptive index must not report Frame Scan:\n" + selectivePlan, selectivePlan.contains("Frame Scan"));

                // 2. Non-selective literal adaptive index ('hot', 90% in first partition) -> Frame Scan + selectivity (TEXT and JSON).
                final String fallbackPlan = printPlan("EXPLAIN ANALYZE SELECT count() FROM idx_t WHERE k = 'hot'");
                TestUtils.assertContains(fallbackPlan, "Frame Scan");
                TestUtils.assertContains(fallbackPlan, "selectivity:");

                final String jsonPlan = printPlan("EXPLAIN (ANALYZE, FORMAT JSON) SELECT count() FROM idx_t WHERE k = 'hot'");
                TestUtils.assertContains(jsonPlan, "\"Node Type\": \"Frame Scan\"");
                TestUtils.assertContains(jsonPlan, "\"selectivity\":");

                // 3. Key subquery IN (SELECT ...) executes ONCE (never re-executed post-close by sampleIndexes).
                final String keySubquerySql = "SELECT count() FROM idx_t WHERE k IN (SELECT s FROM keys WHERE test_match())";
                TestMatchFunctionFactory.clear();
                final String subqueryPlan = printPlan("EXPLAIN ANALYZE " + keySubquerySql);
                Assert.assertEquals("EXPLAIN ANALYZE must execute key subquery once", 1, TestMatchFunctionFactory.getOpenCounter());
                TestUtils.assertContains(subqueryPlan, "Index Scan");

                // 4. Literal adaptive key with dynamic runtime filter pruning Partition 1:
                // Plain EXPLAIN samples the unpruned table (90% 'hot' in Partition 1 -> Frame Scan),
                // whereas EXPLAIN ANALYZE captures the actual post-pruning runtime decision on Partition 2 (1% 'hot' -> Index Scan).
                final String rfJoinSql = "SELECT /*+ leading(t d) runtime_filter */ t.v, t.k, d.ts"
                        + " FROM (SELECT v, k, ts FROM idx_t WHERE k = 'hot') t"
                        + " JOIN day2 d ON t.ts = d.ts";
                final String plainPlan = printPlan("EXPLAIN " + rfJoinSql);
                TestUtils.assertContains(plainPlan, "Frame Scan");
                final String analyzedRfPlan = printPlan("EXPLAIN ANALYZE " + rfJoinSql);
                TestUtils.assertContains(analyzedRfPlan, "Index Scan");
                Assert.assertFalse("post-pruning runtime Index Scan must not be overwritten by unpruned sampleIndexes:\n" + analyzedRfPlan,
                        analyzedRfPlan.contains("Frame Scan"));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testExplainLineLengthMatchesLineAndScopesBatchQueryEngine() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE e_t (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO e_t VALUES (1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-01T01:00:00.000000Z')");

            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                // Compile EXPLAIN under BATCH, execute under LEGACY -> QueryEngine must be restored.
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory explainFactory = select("EXPLAIN SELECT * FROM e_t");
                     RecordCursorFactory jsonFactory = select("EXPLAIN (FORMAT JSON) SELECT * FROM e_t")) {
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    for (RecordCursorFactory factory : new RecordCursorFactory[]{explainFactory, jsonFactory}) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final Record record = cursor.getRecord();
                            int lineCount = 0;
                            CharSequence prevA = null;
                            String prevExpected = null;
                            while (cursor.hasNext()) {
                                final int reportedLen = record.getStrLen(0);
                                final CharSequence lineB = record.getStrB(0);
                                if (prevA != null) {
                                    // Reading getStrB on row N must not clobber getStrA held from row N-1.
                                    TestUtils.assertEquals(prevExpected, prevA);
                                }
                                final CharSequence lineA = record.getStrA(0);
                                Assert.assertEquals(lineA.length(), reportedLen);
                                TestUtils.assertEquals(lineA, lineB);
                                Assert.assertNotSame("getStrA and getStrB must return distinct flyweight instances", lineA, lineB);
                                prevA = lineA;
                                prevExpected = lineA.toString();
                                lineCount++;
                            }
                            Assert.assertTrue(lineCount > 0);
                        }
                        Assert.assertEquals(QueryEngine.LEGACY, sqlExecutionContext.getQueryEngine());
                    }
                }

                // Exception during EXPLAIN ANALYZE must still restore the prior QueryEngine.
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory failingExplain = select("EXPLAIN ANALYZE SELECT (x * 1000)::DECIMAL(2, 0) FROM e_t")) {
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    Assert.assertThrows(ImplicitCastException.class, () -> {
                        try (RecordCursor ignored = failingExplain.getCursor(sqlExecutionContext)) {
                            Assert.fail("expected cast overflow");
                        }
                    });
                    Assert.assertEquals(QueryEngine.LEGACY, sqlExecutionContext.getQueryEngine());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testBatchExportPreservesFieldIdsAfterDropAndRename() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE fd (a INT, b DOUBLE, c DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO fd VALUES (1, 2.0, 3.0, '2024-01-01T00:00:00.000000Z')");
            execute("ALTER TABLE fd DROP COLUMN a");
            execute("ALTER TABLE fd RENAME COLUMN c TO c_renamed");

            copyToParquet("COPY (SELECT c_renamed, ts FROM fd) TO 'm15_field_ids' WITH FORMAT PARQUET");
            final String path = parquetPath("m15_field_ids");
            ParquetTestUtils.assertColumnIds(path, configuration.getFilesFacade(), "2,3");
            assertQuery("SELECT c_renamed, ts FROM read_parquet('" + path + "')")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            c_renamed\tts
                            3.0\t2024-01-01T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testBatchExportPreservesSymbolAndEncodingWithoutBatchFramesAndSafeLeftJoinNulls() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sym_z (sym SYMBOL CAPACITY 131_072 NOCACHE PARQUET(default, ZSTD(3)), v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO sym_z SELECT 'sym_prefix_' || lpad(x::STRING, 55, '0'), x::INT, timestamp_sequence('2024-01-01', 1_000_000L) FROM long_sequence(50_000)");
            final FilesFacade ff = configuration.getFilesFacade();

            // ORDER BY and GROUP BY have batchFrames == null; both must retain SYMBOL and ZSTD(3) compression.
            final String[] queries = {
                    "SELECT sym, v, ts FROM sym_z ORDER BY v DESC",
                    "SELECT sym, count() c FROM sym_z GROUP BY sym",
                    "SELECT /*+ read_mode(io) */ sym, v, ts FROM sym_z"
            };
            for (int i = 0; i < queries.length; i++) {
                final String fileName = "m15_zstd_" + i;
                copyToParquet("COPY (" + queries[i] + ") TO '" + fileName + "' WITH FORMAT PARQUET COMPRESSION_CODEC UNCOMPRESSED");
                final String path = parquetPath(fileName);
                ParquetTestUtils.assertColumnTypes(path, ff, ColumnType.SYMBOL, 0);
                final long fileSize = new File(path).length();
                Assert.assertTrue(queries[i] + ": ZSTD(3) should compress sym dictionary well below 2MB, actual=" + fileSize, fileSize < 2_000_000);
            }

            // Also verify direct setUpBatch on read_mode(io) without pageFrameRead (batchFrames == null).
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory ioFactory = select("SELECT /*+ read_mode(io) */ sym, v, ts FROM sym_z");
                 RecordCursor ioCursor = ioFactory.getCursor(sqlExecutionContext);
                 HybridColumnMaterializer ioMat = new HybridColumnMaterializer()) {
                ioMat.setUpBatch(
                        (BatchRecordCursorFactory) ParquetExportMode.unwrapFactory(ioFactory),
                        ioCursor,
                        ResultBatch.of(ioCursor),
                        sqlExecutionContext.getMemoryTracker()
                );
                Assert.assertNull("read_mode(io) without pageFrameRead has no batchFrames", ioMat.getBatchFrames());
                Assert.assertEquals(ColumnType.SYMBOL, ioMat.getAdjustedMetadata().getColumnType(0));
                Assert.assertNotEquals(0, ioMat.getAdjustedMetadata().getColumnMetadata(0).getParquetEncodingConfig());
                Assert.assertNotNull(ioMat.getCursorSymbolMap(0));
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }

            // LEFT JOIN with a null-free right symbol table must keep SYMBOL AND emit NULLs safely (no bit-31 no-null hint).
            execute("CREATE TABLE lj_l (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO lj_l VALUES (1, '2024-01-01T00:00:00.000000Z'), (2, '2024-01-01T01:00:00.000000Z'), (3, '2024-01-01T02:00:00.000000Z')");
            execute("CREATE TABLE lj_r (id INT, sym SYMBOL)");
            execute("INSERT INTO lj_r VALUES (1, 'alpha'), (3, 'gamma')");

            copyToParquet("COPY (SELECT l.id, r.sym FROM lj_l l LEFT JOIN lj_r r ON l.id = r.id ORDER BY l.id) TO 'm15_left_join' WITH FORMAT PARQUET");
            final String ljPath = parquetPath("m15_left_join");
            ParquetTestUtils.assertColumnTypes(ljPath, ff, ColumnType.SYMBOL, 1);
            assertQuery("SELECT id, sym, sym IS NULL is_null FROM read_parquet('" + ljPath + "')")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tsym\tis_null
                            1\talpha\tfalse
                            2\t\ttrue
                            3\tgamma\tfalse
                            """);

            // UNION ALL mixes symbol maps -> must downgrade to STRING and preserve all rows.
            execute("CREATE TABLE lj_r2 (id INT, sym SYMBOL)");
            execute("INSERT INTO lj_r2 VALUES (4, 'delta'), (5, NULL)");
            copyToParquet("COPY (SELECT sym FROM lj_r UNION ALL SELECT sym FROM lj_r2) TO 'm15_union_all' WITH FORMAT PARQUET");
            final String unionPath = parquetPath("m15_union_all");
            ParquetTestUtils.assertColumnTypes(unionPath, ff, ColumnType.STRING, 0);
            assertQuery("SELECT sym, sym IS NULL is_null FROM read_parquet('" + unionPath + "') ORDER BY sym")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tis_null
                            \ttrue
                            alpha\tfalse
                            delta\tfalse
                            gamma\tfalse
                            """);

            // Verify StagedRows clamps out-of-dictionary symbol keys after DETACH/TRUNCATE/ATTACH
            // when exporting a deferred projection (e.g. to_str) over BATCH_COLUMNS.
            execute("CREATE TABLE ood_sym (sym SYMBOL, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO ood_sym VALUES
                        ('s0', 1, '2024-01-01T00:00:00.000000Z'),
                        ('s1', 2, '2024-01-01T01:00:00.000000Z'),
                        ('s2', 3, '2024-01-01T02:00:00.000000Z'),
                        ('s0', 4, '2024-01-03T00:00:00.000000Z')""");
            execute("ALTER TABLE ood_sym DETACH PARTITION LIST '2024-01-01'");
            final TableToken oodToken = engine.verifyTableName("ood_sym");
            final java.nio.file.Path oodTableDir = java.nio.file.Path.of(configuration.getDbRoot().toString(), oodToken.getDirName());
            final java.nio.file.Path savedPartition = java.nio.file.Path.of(exportRoot, "ood_2024-01-01");
            java.nio.file.Files.move(
                    oodTableDir.resolve("2024-01-01" + TableUtils.DETACHED_DIR_MARKER),
                    savedPartition
            );
            execute("TRUNCATE TABLE ood_sym");
            execute("INSERT INTO ood_sym VALUES ('only0', 10, '2024-01-02T00:00:00.000000Z')");
            java.nio.file.Files.move(
                    savedPartition,
                    oodTableDir.resolve("2024-01-01" + configuration.getAttachPartitionSuffix())
            );
            execute("ALTER TABLE ood_sym ATTACH PARTITION LIST '2024-01-01'");

            copyToParquet("COPY (SELECT /*+ query_engine(batch) */ sym, to_str(ts, 'yyyy') yr, x, ts FROM ood_sym WHERE x != 99) TO 'm15_ood_sym' WITH FORMAT PARQUET");
            assertQuery("SELECT sym, sym IS NULL is_null, yr, x, ts FROM read_parquet('" + parquetPath("m15_ood_sym") + "') ORDER BY ts")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            sym\tis_null\tyr\tx\tts
                            only0\tfalse\t2024\t1\t2024-01-01T00:00:00.000000Z
                            \ttrue\t2024\t2\t2024-01-01T01:00:00.000000Z
                            \ttrue\t2024\t3\t2024-01-01T02:00:00.000000Z
                            only0\tfalse\t2024\t10\t2024-01-02T00:00:00.000000Z
                            """);

            // Unfiltered dense zero-copy BATCH_COLUMNS export must also detect and clamp out-of-dictionary keys.
            copyToParquet("COPY (SELECT /*+ query_engine(batch) */ sym, x, ts FROM ood_sym) TO 'm15_ood_sym_unfiltered' WITH FORMAT PARQUET");
            final String oodUnfilteredPath = parquetPath("m15_ood_sym_unfiltered");
            ParquetTestUtils.assertColumnTypes(oodUnfilteredPath, ff, ColumnType.SYMBOL, 0);
            assertQuery("SELECT sym, sym IS NULL is_null, x, ts FROM read_parquet('" + oodUnfilteredPath + "') ORDER BY ts")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            sym\tis_null\tx\tts
                            only0\tfalse\t1\t2024-01-01T00:00:00.000000Z
                            \ttrue\t2\t2024-01-01T01:00:00.000000Z
                            \ttrue\t3\t2024-01-01T02:00:00.000000Z
                            only0\tfalse\t10\t2024-01-02T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testBatchMaterializerDefersStagingBuffersOnZeroCopyPath() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE dense_t (x LONG, sym SYMBOL, s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO dense_t SELECT x, CASE WHEN x % 7 = 0 THEN NULL ELSE 'k' || (x % 5) END::SYMBOL, 'v' || x, timestamp_sequence('2024-01-01', 1_000_000L) FROM long_sequence(1_000)");

            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT x, sym, s, ts FROM dense_t");
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext);
                 HybridColumnMaterializer materializer = new HybridColumnMaterializer();
                 DirectLongList frame = new DirectLongList(28, MemoryTag.NATIVE_PARQUET_EXPORTER)) {
                final long memBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARQUET_EXPORTER);
                materializer.setUpBatch(
                        (BatchRecordCursorFactory) ParquetExportMode.unwrapFactory(factory),
                        cursor,
                        ResultBatch.of(cursor),
                        sqlExecutionContext.getMemoryTracker()
                );
                // Zero staging MemoryCARWImpl buffers allocated during setUpBatch.
                Assert.assertEquals(memBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARQUET_EXPORTER));

                long totalRows = 0;
                int rows;
                while ((rows = materializer.buildColumnDataFromBatch(frame, 1_000)) > 0) {
                    totalRows += rows;
                    // Dense pass-through columns borrow batch memory directly without allocating staging buffers.
                    Assert.assertEquals(memBefore, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARQUET_EXPORTER));
                    materializer.releaseBatchFrames();
                }
                Assert.assertEquals(1_000L, totalRows);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testPlanAnalysisCombinesMultipleRuntimeNotesWithCompileTimeNote() throws Exception {
        assertMemoryLeak(() -> {
            final ExplainNode root = new ExplainNode("Window").note("compile-time choice");
            final QuietCloseable workerA = () -> {
            };
            final QuietCloseable workerB = () -> {
            };
            try (PhysicalNode<QuietCloseable> physical = new PhysicalNode<>() {
                @Override
                public QuietCloseable build(io.questdb.griffin.batch.ExecutionScope scope, int driver) {
                    return workerA;
                }
            }) {
                physical.showAs(root);

                final PlanAnalysis analysis = new PlanAnalysis(root);
                analysis.add(workerA, physical);
                analysis.add(workerB, physical);
                analysis.note(workerA, "computed in parallel over all rows");
                // Duplicate note is deduplicated cleanly.
                analysis.note(workerB, "computed in parallel over all rows");
                // Second distinct runtime note is preserved alongside the first.
                analysis.note(workerB, "computed one part of its input at a time");

                final ExplainNode measured = root.copyForAnalysis(analysis);
                analysis.writeTo(measured);
                Assert.assertEquals(
                        "compile-time choice; computed in parallel over all rows; computed one part of its input at a time",
                        measured.getNote()
                );

                // Rendering both text and JSON must succeed and include the combined note.
                final BatchExplain text = new BatchExplain(BatchExplain.LEVEL_TYPICAL);
                text.render(measured, new io.questdb.std.ObjList<>(0));
                final StringSink rendered = new StringSink();
                for (int i = 1, n = text.getLineCount(); i <= n; i++) {
                    final CharSequence line = text.getLine(i);
                    Assert.assertEquals(line.length(), text.getLineLength(i));
                    rendered.put(line).put('\n');
                }
                TestUtils.assertContains(rendered, "compile-time choice; computed in parallel over all rows; computed one part of its input at a time");

                final BatchJsonExplain json = new BatchJsonExplain();
                json.render(measured, new io.questdb.std.ObjList<>(0));
                Assert.assertEquals(json.getLine(1).length(), json.getLineLength(1));
                TestUtils.assertContains(json.getLine(1), "compile-time choice; computed in parallel over all rows; computed one part of its input at a time");
            }
        });
    }

    @Test
    public void testRecompileSelectPreservesPageFrameReadAndPartitionFormatTolerance() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE recomp_t (x INT, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO recomp_t VALUES
                        (1, 'a', '2024-01-01T00:00:00.000000Z'),
                        (2, 'b', '2024-01-02T00:00:00.000000Z')""");
            drainWalQueue();

            // Queue export first, then alter schema + convert partition to Parquet to trigger recompileSelect().
            queueCopy("COPY (SELECT * FROM recomp_t) TO 'm15_recomp' WITH FORMAT PARQUET");
            execute("ALTER TABLE recomp_t ADD COLUMN extra INT");
            execute("INSERT INTO recomp_t VALUES (3, 'c', '2024-01-03T00:00:00.000000Z', 99)");
            execute("ALTER TABLE recomp_t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
            drainWalQueue();

            final boolean wasPageFrameRead = sqlExecutionContext.isPageFrameRead();
            final boolean wasFormatTolerated = sqlExecutionContext.isPartitionFormatChangeTolerated();
            try (CopyExportRequestJob job = new CopyExportRequestJob(engine)) {
                Assert.assertTrue(job.run());
            }
            Assert.assertEquals(wasPageFrameRead, sqlExecutionContext.isPageFrameRead());
            Assert.assertEquals(wasFormatTolerated, sqlExecutionContext.isPartitionFormatChangeTolerated());

            final String path = parquetPath("m15_recomp");
            ParquetTestUtils.assertColumnTypes(path, configuration.getFilesFacade(), ColumnType.SYMBOL, 1);
            assertQuery("SELECT x, sym, ts, extra FROM read_parquet('" + path + "')")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            x\tsym\tts\textra
                            1\ta\t2024-01-01T00:00:00.000000Z\tnull
                            2\tb\t2024-01-02T00:00:00.000000Z\tnull
                            3\tc\t2024-01-03T00:00:00.000000Z\t99
                            """);
        });
    }

    @Test
    public void testViewParquetExportUsesZeroCopyModeAndDetectsStaleViewOnCopy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE vt (sym SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO vt VALUES
                        ('a', 1, '2024-01-01T00:00:00.000000Z'),
                        ('b', 2, '2024-01-01T12:00:00.000000Z'),
                        ('c', 3, '2024-01-02T00:00:00.000000Z')""");
            execute("CREATE VIEW v_scan AS (SELECT sym, v, ts FROM vt)");
            execute("CREATE VIEW v_comp AS (SELECT sym, v * 10 AS v10, ts FROM vt)");
            drainWalAndViewQueues();

            final boolean isBatch = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH;
            try (RecordCursorFactory scanFactory = select("SELECT * FROM v_scan");
                 RecordCursorFactory compFactory = select("SELECT * FROM v_comp")) {
                Assert.assertEquals(
                        isBatch ? ParquetExportMode.BATCH_COLUMNS : ParquetExportMode.DIRECT_PAGE_FRAME,
                        ParquetExportMode.determineExportMode(scanFactory, false, sqlExecutionContext)
                );
                Assert.assertEquals(
                        isBatch ? ParquetExportMode.BATCH_COLUMNS : ParquetExportMode.PAGE_FRAME_BACKED,
                        ParquetExportMode.determineExportMode(compFactory, false, sqlExecutionContext)
                );
            }

            // Fresh export of both views.
            copyToParquet("COPY (SELECT * FROM v_scan) TO 'm15_v_scan' WITH FORMAT PARQUET");
            copyToParquet("COPY (SELECT * FROM v_comp) TO 'm15_v_comp' WITH FORMAT PARQUET");
            assertQuery("SELECT sym, v, ts FROM read_parquet('" + parquetPath("m15_v_scan") + "')")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            sym\tv\tts
                            a\t1\t2024-01-01T00:00:00.000000Z
                            b\t2\t2024-01-01T12:00:00.000000Z
                            c\t3\t2024-01-02T00:00:00.000000Z
                            """);
            assertQuery("SELECT sym, v10, ts FROM read_parquet('" + parquetPath("m15_v_comp") + "')")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            sym\tv10\tts
                            a\t10\t2024-01-01T00:00:00.000000Z
                            b\t20\t2024-01-01T12:00:00.000000Z
                            c\t30\t2024-01-02T00:00:00.000000Z
                            """);

            // Queue COPY over v_comp, then redefine v_comp before CopyExportRequestJob runs.
            // SQLSerialParquetExporter must verify views before opening the unwrapped factory,
            // catching TableReferenceOutOfDateException and exporting the new view definition.
            queueCopy("COPY (SELECT * FROM v_comp) TO 'm15_v_comp_stale' WITH FORMAT PARQUET");
            execute("ALTER VIEW v_comp AS (SELECT sym, v * 100 AS v100, ts FROM vt WHERE v >= 2)");
            drainWalAndViewQueues();
            try (CopyExportRequestJob job = new CopyExportRequestJob(engine)) {
                Assert.assertTrue(job.run());
            }
            assertQuery("SELECT sym, v100, ts FROM read_parquet('" + parquetPath("m15_v_comp_stale") + "')")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            sym\tv100\tts
                            b\t200\t2024-01-01T12:00:00.000000Z
                            c\t300\t2024-01-02T00:00:00.000000Z
                            """);
        });
    }

    private static void copyToParquet(String sql) throws SqlException {
        queueCopy(sql);
        try (CopyExportRequestJob job = new CopyExportRequestJob(engine)) {
            Assert.assertTrue("expected export job to pick up task", job.run());
        }
    }

    private static void queueCopy(String sql) throws SqlException {
        try (RecordCursorFactory factory = select(sql);
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            Assert.assertTrue("expected COPY to return export id", cursor.hasNext());
        }
    }

    private static void deleteRecursive(File file) {
        if (file.isDirectory()) {
            final File[] children = file.listFiles();
            if (children != null) {
                for (File child : children) {
                    deleteRecursive(child);
                }
            }
        }
        //noinspection ResultOfMethodCallIgnored
        file.delete();
    }

    private static String parquetPath(String name) {
        try (Path path = new Path()) {
            return path.of(exportRoot).concat(name).put(".parquet").toString();
        }
    }

    private static String printPlan(String sql) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursorFactory factory = select(sql);
             RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
        return sink.toString();
    }
}
