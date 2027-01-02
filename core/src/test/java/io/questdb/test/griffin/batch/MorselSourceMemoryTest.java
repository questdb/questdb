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
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * What the batch engine's scan of mapped frames builds to address the frames it reads, whatever read mode the suite
 * runs with: the frame memory pools and Parquet decoders of its drivers, and the frames, and bytes, of frame addresses
 * each driver holds, and the columns of decoded frames its storages convert. A driver keeps the addresses of
 * the frame of the morsel it reads, four per column, and builds no pool: a storage that decodes a Parquet frame builds a
 * decoder of its own, which it keeps for the executions after it, and converts each column of a decode once.
 */
public class MorselSourceMemoryTest extends AbstractCairoTest {
    // the bytes of the addresses of a column of a claimed frame: its page and aux addresses and sizes
    private static final int FRAME_COLUMN_BYTES = 4 * Long.BYTES;

    @Override
    @Before
    public void setUp() {
        super.setUp();
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
    }

    @Test
    public void testNativeFramesOfOneDriver() throws Exception {
        assertMemoryLeak(() -> {
            // frames of 100 rows: the one partition is 100 frames, each a morsel of its own
            sqlExecutionContext.changePageFrameSizes(10, 100);
            execute("CREATE TABLE t AS (SELECT x a, 2 * x b, x::VARCHAR v, timestamp_sequence(0, 1_000_000) ts "
                    + "FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final PlanAnalysis evidence = evidence(compiler, sqlExecutionContext, "SELECT sum(a) sa, sum(b) sb, max(v) mv FROM t",
                        "sa\tsb\tmv\n" + sumOfSequence(10_000) + "\t" + 2 * sumOfSequence(10_000) + "\t9999\n");
                // the source reads native frames without a pool, from the addresses of the frame it claimed last
                Assert.assertEquals(0, evidence.getMetric(PlanAnalysis.Metric.FRAME_POOLS));
                Assert.assertEquals(0, evidence.getMetric(PlanAnalysis.Metric.FRAME_DECODERS));
                Assert.assertEquals(1, evidence.getMetric(PlanAnalysis.Metric.STORED_FRAMES));
                Assert.assertEquals(3 * FRAME_COLUMN_BYTES, evidence.getMetric(PlanAnalysis.Metric.STORED_FRAME_BYTES));
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testNativeFramesOfParallelDrivers() throws Exception {
        final int workers = 4;
        // the thread of the query runs one beside them
        final int drivers = workers + 1;
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("morsel-source-memory", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, compiler, context) -> {
                    engine.getBatchTestHooks().setSmallDataShared(true);
                    // frames of 20 rows: the one partition is 1_000 frames, each a morsel that one driver claims
                    context.changePageFrameSizes(10, 20);
                    engine.execute("CREATE TABLE t AS (SELECT x a, x::VARCHAR v, timestamp_sequence(0, 1_000_000) ts "
                            + "FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
                    final PlanAnalysis evidence = evidence(compiler, context, "SELECT sum(a) sa, max(v) mv FROM t",
                            "sa\tmv\n" + sumOfSequence(20_000) + "\t9999\n");
                    Assert.assertEquals(drivers, evidence.getMetric(PlanAnalysis.Metric.DRIVERS));
                    Assert.assertEquals(0, evidence.getMetric(PlanAnalysis.Metric.FRAME_POOLS));
                    Assert.assertEquals(0, evidence.getMetric(PlanAnalysis.Metric.FRAME_DECODERS));
                    // each driver holds the frame it claimed last, if it claimed any
                    final long storedFrames = evidence.getMetric(PlanAnalysis.Metric.STORED_FRAMES);
                    Assert.assertTrue("frames " + storedFrames, storedFrames >= 1 && storedFrames <= drivers);
                    // each driver opens with the addresses of a frame of two columns
                    Assert.assertEquals(drivers * 2 * FRAME_COLUMN_BYTES, evidence.getMetric(PlanAnalysis.Metric.STORED_FRAME_BYTES));
                },
                configuration,
                LOG
        ));
    }

    @Test
    public void testParquetFramesOfOneDriver() throws Exception {
        // row groups of 1_000 rows: the Parquet day is 10 frames, the native day after it one
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p AS (SELECT x a, x::VARCHAR v, timestamp_sequence(0, 1_000_000) ts "
                    + "FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO p (a, ts) VALUES (0, '1970-01-02')");
            execute("ALTER TABLE p CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
            final String sql = "SELECT sum(a) sa, max(v) mv FROM p";
            final String expected = "sa\tmv\n" + sumOfSequence(10_000) + "\t9999\n";
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                PlanAnalysis evidence = evidence(compiler, sqlExecutionContext, sql, expected);
                // the aggregate lets go of each batch before the next decode, so the storage the source opens with
                // decodes every window, through the one decoder it builds
                Assert.assertEquals(0, evidence.getMetric(PlanAnalysis.Metric.FRAME_POOLS));
                Assert.assertEquals(1, evidence.getMetric(PlanAnalysis.Metric.FRAME_DECODERS));
                Assert.assertEquals(1, evidence.getMetric(PlanAnalysis.Metric.STORED_FRAMES));
                Assert.assertEquals(2 * FRAME_COLUMN_BYTES, evidence.getMetric(PlanAnalysis.Metric.STORED_FRAME_BYTES));

                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 64L << 20);
                evidence = evidence(compiler, sqlExecutionContext, sql, expected);
                // under a memory limit the windows measure their pages through a resolver of the source, not a pool
                Assert.assertEquals(0, evidence.getMetric(PlanAnalysis.Metric.FRAME_POOLS));
                Assert.assertEquals(1, evidence.getMetric(PlanAnalysis.Metric.FRAME_DECODERS));
                Assert.assertEquals(1, evidence.getMetric(PlanAnalysis.Metric.STORED_FRAMES));
                Assert.assertEquals(2 * FRAME_COLUMN_BYTES, evidence.getMetric(PlanAnalysis.Metric.STORED_FRAME_BYTES));
            }
        });
    }

    @Test
    public void testPredicateColumnsConvertOnce() throws Exception {
        // row groups of 1_024 rows: the Parquet day is one frame, where the keys alternate, and the native day after it
        // has neither key
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 1_024);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE p AS (
                        SELECT x, (x % 100)::VARCHAR v, x::INT i, CASE WHEN x % 2 = 0 THEN 'a' ELSE 'b' END::SYMBOL s,
                            timestamp_sequence(0, 60_000_000) ts
                        FROM long_sequence(1_000)
                    ), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("INSERT INTO p (x, s, ts) VALUES (0, 'z', '1970-01-02')");
            execute("ALTER TABLE p CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
            // the Parquet file keeps v a VARCHAR and i an INT
            execute("ALTER TABLE p ALTER COLUMN v TYPE INT");
            execute("ALTER TABLE p ALTER COLUMN i TYPE VARCHAR");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final PlanAnalysis evidence = evidence(compiler, sqlExecutionContext,
                        "SELECT s, x, v, i FROM p WHERE s IN ('a', 'b') AND v >= 0 LATEST ON ts PARTITION BY s ORDER BY s",
                        "s\tx\tv\ti\na\t1000\t0\t1000\nb\t999\t99\t999\n");
                // the candidate predicate converts v of the frame, and the latest rows the i the decode of the rows adds
                // beside it: v keeps its conversion
                Assert.assertEquals(2, evidence.getMetric(PlanAnalysis.Metric.CONVERTED_COLUMNS));
            }
        });
    }

    @Test
    public void testWideNativeFramesOfOneDriver() throws Exception {
        final int columns = 100;
        final int rows = 20_000;
        assertMemoryLeak(() -> {
            // frames of 20 rows: the one partition is 1_000 frames of 100 columns
            sqlExecutionContext.changePageFrameSizes(10, 20);
            final StringSink ddl = new StringSink();
            final StringSink sql = new StringSink();
            final StringSink expected = new StringSink();
            ddl.put("CREATE TABLE w AS (SELECT ");
            sql.put("SELECT ");
            for (int i = 0; i < columns; i++) {
                ddl.put("x + ").put(i).put(" c").put(i).put(", ");
                sql.put(i > 0 ? ", " : "").put("sum(c").put(i).put(") s").put(i);
                expected.put(i > 0 ? "\t" : "").put('s').put(i);
            }
            ddl.put("timestamp_sequence(0, 1_000_000) ts FROM long_sequence(").put(rows).put(")) TIMESTAMP(ts) PARTITION BY DAY");
            sql.put(" FROM w");
            expected.put('\n');
            for (int i = 0; i < columns; i++) {
                expected.put(i > 0 ? "\t" : "").put(sumOfSequence(rows) + (long) rows * i);
            }
            expected.put('\n');
            execute(ddl);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final PlanAnalysis evidence = evidence(compiler, sqlExecutionContext, sql.toString(), expected.toString());
                Assert.assertEquals(0, evidence.getMetric(PlanAnalysis.Metric.FRAME_POOLS));
                Assert.assertEquals(0, evidence.getMetric(PlanAnalysis.Metric.FRAME_DECODERS));
                Assert.assertEquals(1, evidence.getMetric(PlanAnalysis.Metric.STORED_FRAMES));
                // the addresses of one frame of 100 columns, however many frames the driver claims
                Assert.assertEquals(columns * FRAME_COLUMN_BYTES, evidence.getMetric(PlanAnalysis.Metric.STORED_FRAME_BYTES));
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    /**
     * Runs {@code sql} twice through one factory and returns what the first execution's scans built and held. The second
     * builds no pool or decoder, as the storages of its drivers keep those of the first, and holds the addresses and
     * converts the columns the first did.
     */
    private static PlanAnalysis evidence(SqlCompiler compiler, SqlExecutionContext context, String sql, String expected) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            PlanAnalysis first = null;
            PlanAnalysis evidence = null;
            for (int execution = 0; execution < 2; execution++) {
                try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                    final StringSink sink = new StringSink();
                    CursorPrinter.println(factory.getMetadata(), sink);
                    while (cursor.hasNext()) {
                        CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
                    }
                    TestUtils.assertEquals(sql, expected, sink);
                    evidence = metrics.metrics();
                }
                if (first == null) {
                    first = evidence;
                }
            }
            // the frames parallel drivers hold depend on how the frames fall to them
            Assert.assertEquals(0, evidence.getMetric(PlanAnalysis.Metric.FRAME_POOLS));
            Assert.assertEquals(0, evidence.getMetric(PlanAnalysis.Metric.FRAME_DECODERS));
            Assert.assertEquals(first.getMetric(PlanAnalysis.Metric.STORED_FRAME_BYTES),
                    evidence.getMetric(PlanAnalysis.Metric.STORED_FRAME_BYTES));
            Assert.assertEquals(first.getMetric(PlanAnalysis.Metric.CONVERTED_COLUMNS),
                    evidence.getMetric(PlanAnalysis.Metric.CONVERTED_COLUMNS));
            return first;
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static long sumOfSequence(long n) {
        return n * (n + 1) / 2;
    }
}
