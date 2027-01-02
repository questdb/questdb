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
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.PlanAnalysis.Metric;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.LongList;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * Neighbouring filters, projections and probes, which the Rust engine takes a batch through in one call. Each query runs
 * so and stage by stage, in the drivers of 4 workers and on the thread of the query.
 */
public class NativeRunTest extends AbstractCairoTest {

    @Override
    public void setUp() {
        super.setUp();
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "mmap");
    }

    @Test
    public void testCancelledRunReturnsItsRowsAfterwards() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) context).with(breaker);
            final String sql = "SELECT p.id + b.v s FROM p JOIN b ON p.k = b.k WHERE p.id % 3 <> 0";
            final List<String> expectedLines = new ArrayList<>();
            for (int id = 1; id <= 4_500; id++) {
                if (id % 3 == 0 || id % 50 == 0) {
                    continue;
                }
                final int k = id % 40;
                final int firstV = k == 0 ? 50 : k;
                for (int v = firstV; v <= 150; v += 50) {
                    expectedLines.add(Integer.toString(id + v));
                }
            }
            final String expected = sortedRows("s", expectedLines);
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int i = 0; i < 2; i++) {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(cursor.hasNext());
                        breaker.cancel();
                        final CairoException e = Assert.assertThrows(CairoException.class, () -> {
                            while (cursor.hasNext()) {
                                Assert.assertNotNull(cursor.getRecord());
                            }
                        });
                        Assert.assertTrue(e.getFlyweightMessage().toString(), e.isInterruption());
                    }
                    breaker.reset();
                    TestUtils.assertEquals(expected, rows(factory, context));
                }
            }
        });
    }

    @Test
    public void testCompiledFilterStartsTheRunWhereItReadsTheRowsInPlace() throws Exception {
        // a backward scan, an interval that cuts a frame, a column top and a decoded row group end up on the program of the
        // filter or on its compiled code, batch by batch
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("ALTER TABLE p ADD COLUMN late DOUBLE", context);
            engine.execute("INSERT INTO p SELECT x + 20_000, (x % 40)::INT, 'b', 'new', 'new', x * 0.5, x % 2 = 0, timestamp_sequence('1970-01-01T05:30', 1_000_000), x / 7.0 "
                    + "FROM long_sequence(3_000)", context);
            for (String format : new String[]{"native", "parquet"}) {
                if ("parquet".equals(format)) {
                    engine.execute("ALTER TABLE p CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-01T03'", context);
                }
                for (String filter : new String[]{"id > 700", "late > 100", "d < 5_000 AND k <> 3", "s = 'b'", "t IS NOT NULL", "u IS NULL AND id > 9", "is_even"}) {
                    assertRuns("SELECT id * 2 i, s, t, u, late FROM p WHERE " + filter, compiler, context);
                    assertRuns("SELECT id + 1 i, t FROM p WHERE " + filter + " AND ts > '1970-01-01T01:10:11'", compiler, context);
                    assertRuns("SELECT p.id, b.v + p.id w FROM p JOIN b ON p.k = b.k WHERE p." + filter.replace(" k ", " p.k ").replace("AND id", "AND p.id"), compiler, context);
                }
                assertRows("SELECT id + 1 i FROM p WHERE id > 700 ORDER BY ts DESC LIMIT 900", compiler, context);
                // The 900 latest rows in p are original rows id=3_601..4_500 (ts >= 16:00:00Z, well after the O3 insert at 05:30Z).
                final List<String> expectedTop900 = new ArrayList<>(900);
                for (int id = 3_601; id <= 4_500; id++) {
                    expectedTop900.add(Integer.toString(id + 1));
                }
                TestUtils.assertEquals(
                        format + " top 900",
                        sortedRows("i", expectedTop900),
                        rows("SELECT id + 1 i FROM p WHERE id > 700 ORDER BY ts DESC LIMIT 900", compiler, context)
                );
            }
        });
    }

    @Test
    public void testErrorsOfRowsThatAStepDropsDoNotShow() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            // the quotient fails for one row of p, which the filter below it, the join or the LIMIT leaves out
            engine.execute("CREATE TABLE q AS (SELECT x id, (x % 40)::INT k, CASE WHEN x = 1_500 THEN 0 ELSE 1 END::DECIMAL(4, 0) z, timestamp_sequence(0, 24_000_000) ts "
                    + "FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String failing = "SELECT id + 1 i, 10::DECIMAL(4, 0) / z r FROM q WHERE id > 100";
            assertRuns(failing + " AND id <> 1_500", compiler, context);
            final List<String> expectedFiltered = new ArrayList<>(2_899);
            for (int id = 101; id <= 3_000; id++) {
                if (id != 1_500) {
                    expectedFiltered.add((id + 1) + "\t10");
                }
            }
            TestUtils.assertEquals(sortedRows("i\tr", expectedFiltered), rows(failing + " AND id <> 1_500", compiler, context));
            assertRuns("SELECT q.id, 10::DECIMAL(4, 0) / q.z r, b.v FROM q JOIN b ON q.k = b.k WHERE q.k <> 20", compiler, context);
            for (boolean isDeclined : new boolean[]{false, true}) {
                engine.getBatchTestHooks().setStageRunsDeclined(isDeclined);
                for (String sql : new String[]{failing, "SELECT q.id, 10::DECIMAL(4, 0) / q.z r, b.v FROM q JOIN b ON q.k = b.k"}) {
                    for (String hinted : new String[]{sql, serial(sql)}) {
                        final CairoException e = Assert.assertThrows(hinted, CairoException.class, () -> rows(hinted, compiler, context));
                        TestUtils.assertContains(e.getFlyweightMessage(), "Division by zero");
                    }
                }
                // the rows before the failing one go out first
                TestUtils.assertEquals("i\tr\n102\t10", rows(serial(failing) + " LIMIT 1", compiler, context));
            }
            engine.getBatchTestHooks().setStageRunsDeclined(false);
        });
    }

    @Test
    public void testFilterThatChoosesTheRowsToReadRunsApart() throws Exception {
        // a source that reads the columns of the filter first, or tests them on dictionaries, hands its batches to the
        // filter; the stages behind it still run together
        for (String mode : new String[]{"io", "mmap"}) {
            setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
            assertOnWorkers((engine, compiler, context) -> {
                if ("mmap".equals(mode)) {
                    engine.execute("ALTER TABLE p CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                }
                for (String filter : new String[]{"id % 700 = 0", "id > 9", "s = 'b'", "s <> 'b' AND id > 9", "t LIKE '%77%'"}) {
                    assertRuns("SELECT p.id * 2 i, p.s, p.u, b.t || p.t x FROM p LEFT JOIN b ON p.k = b.k WHERE p." + filter.replace("AND ", "AND p."), compiler, context);
                    assertRows("SELECT id * 2 i, s, u, t || 'x' x FROM p WHERE " + filter, compiler, context);
                    assertRows("SELECT id * 2 i, u FROM p WHERE " + filter + " LIMIT 3", compiler, context);
                }
                assertRows("SELECT p.id * 2 i, b.t FROM p LEFT JOIN b ON p.k = b.k WHERE p.id < 0", compiler, context);
            });
        }
    }

    @Test
    public void testLongBatches() throws Exception {
        // a scan hands on ranges of up to 65,536 rows: a filter goes over one in a single call until it has rows enough, and a
        // stage that no run starts with takes it apart
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE big AS (SELECT x id, CASE WHEN x % 11 = 0 THEN NULL ELSE x * 1.5 END d, (x % 1_000)::INT m, rnd_symbol('a', 'b', NULL) s, "
                    + "CASE WHEN x % 7 = 0 THEN NULL ELSE 't' || x % 5_000 END::VARCHAR t, x::STRING u, timestamp_sequence(0, 1_000_000) ts "
                    + "FROM long_sequence(150_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("ALTER TABLE big ADD COLUMN late LONG", context);
            engine.execute("INSERT INTO big SELECT x + 150_000, x * 1.5, (x % 1_000)::INT, 'c', 't' || x, 'late', timestamp_sequence(150_000_000_000, 1_000_000), x "
                    + "FROM long_sequence(9_000)", context);
            // few rows, none, those of one place, most and all of them, by a compiled filter and by a program
            for (String filter : new String[]{"m = 7", "id < 0", "id > 149_990", "id BETWEEN 70_000 AND 70_010", "m <> 7", "d > 0", "late > 8_000", "s = 'c'", "u IS NOT NULL",
                    "t = 't77'", "t LIKE '%99'", "sqrt(d) < 12", "m = 7 AND length(t) = 5"}) {
                final String q1 = "SELECT id FROM big WHERE " + filter;
                final String q2 = "SELECT id + 1 i, t, u, late FROM big WHERE " + filter + " AND ts > '1970-01-01T01:10:11'";
                // Native mmap two-phase late materialization splits filter from projection on large tables when
                // unreferenced varlen columns are projected or a conjunct splits on a varlen column. Verify both
                // late-materialization correctness and fused NativeRun execution with late materialization off.
                if ("m = 7 AND length(t) = 5".equals(filter)) {
                    assertRows(q1, compiler, context);
                } else {
                    assertRuns(q1, compiler, context);
                }
                assertRows(q2, compiler, context);
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_MATERIALIZATION_ENABLED, "false");
                try {
                    if ("m = 7 AND length(t) = 5".equals(filter)) {
                        assertRuns(q1, compiler, context);
                    }
                    assertRuns(q2, compiler, context);
                } finally {
                    setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_LATE_MATERIALIZATION_ENABLED, "true");
                }
                assertRows("SELECT id, s, d FROM big WHERE " + filter + " ORDER BY ts DESC LIMIT 3_000", compiler, context);
                assertRows("SELECT count() c, sum(id) i, max(t) t FROM big WHERE " + filter, compiler, context);
                assertRows("SELECT p.id, big.id FROM big JOIN p ON big.id = p.id WHERE " + filter.replaceAll("\\b(id|d|m|s|t|u|late)\\b", "big.$1"), compiler, context);
            }
            // stages that read no long batch come first
            assertRows("SELECT id, id + m i, t || 'x' x FROM big", compiler, context);
            assertRows("SELECT id FROM (big LIMIT 3_000, 72_000) WHERE m = 7", compiler, context);
            assertRows("SELECT DISTINCT m, s FROM big", compiler, context);
            // 159 of the 159,000 rows pass: the filter hands them on in a batch for each morsel, of 16,384 rows, at most
            final PlanAnalysis evidence = readEvidence("SELECT /*+ parallel(1) */ id FROM big WHERE m = 7", compiler, context);
            Assert.assertTrue(evidence.getMetric(Metric.NATIVE_RUN_BATCHES) + " batches", evidence.getMetric(Metric.NATIVE_RUN_BATCHES) <= 12);
            Assert.assertTrue(evidence.getMetric(Metric.NATIVE_RUN_OUTPUTS) + " outputs", evidence.getMetric(Metric.NATIVE_RUN_OUTPUTS) <= evidence.getMetric(Metric.NATIVE_RUN_BATCHES));
            for (String mode : new String[]{"io", "mmap"}) {
                setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, mode);
                if ("mmap".equals(mode)) {
                    engine.execute("ALTER TABLE big CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-02'", context);
                }
                assertRows("SELECT id, t, late FROM big WHERE m = 7", compiler, context);
                assertRows("SELECT id, u FROM big WHERE t LIKE '%99' OR late = 5", compiler, context);
            }
            engine.execute("DROP TABLE big", context);
        });
    }

    @Test
    public void testLongBatchesMidBatchDemandFlip() throws Exception {
        // Exercises both mid-batch readsLongBatches() flip directions on a > 2048-row batch:
        // 1) true -> false: consumer starts with demand = 10 (< 2048) so BatchFilter keeps the long batch
        //    unsliced and pauses at row >= 2048, then switches to ensureRows() (demand = Long.MAX_VALUE),
        //    matching HTTP /exec?limit=0,10&count=true and PGWire portal fetches.
        // 2) false -> true: LIMIT 3_000 drops demand from 3000 (>= 2048) to < 2048 mid-batch.
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute(
                    "CREATE TABLE sym_flip AS ("
                            + "SELECT x id, (CASE WHEN x % 300 = 0 THEN 'hit' ELSE 'miss' END)::SYMBOL s "
                            + "FROM long_sequence(10_000))",
                    context
            );
            final LongList expectedAll = new LongList();
            for (long x = 300; x <= 10_000; x += 300) {
                expectedAll.add(x);
            }
            final String sql = "SELECT /*+ parallel(1) */ id FROM sym_flip WHERE s = 'hit'";
            for (boolean declined : new boolean[]{false, true}) {
                engine.getBatchTestHooks().setStageRunsDeclined(declined);
                try {
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (
                            RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                            RecordCursor cursor = factory.getCursor(context)
                    ) {
                        final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                        final LongList actual = new LongList();
                        // Pull 10 rows first (row 3000 >= 2048 inside the 10_000-row batch) with demand < 2048.
                        while (actual.size() < 10 && result.ensureRows(10 - actual.size())) {
                            while (result.remaining() > 0 && actual.size() < 10) {
                                actual.add(result.nextRow().getLong(0));
                            }
                        }
                        Assert.assertEquals("declined=" + declined, 10, actual.size());
                        // Switch to unbounded demand (Long.MAX_VALUE), flipping readsLongBatches() true -> false mid-batch.
                        while (result.remaining() > 0) {
                            actual.add(result.nextRow().getLong(0));
                        }
                        while (result.ensureRows()) {
                            while (result.remaining() > 0) {
                                actual.add(result.nextRow().getLong(0));
                            }
                        }
                        Assert.assertEquals("declined=" + declined, expectedAll, actual);
                    }
                } finally {
                    engine.getBatchTestHooks().setStageRunsDeclined(false);
                }
            }
            engine.execute("DROP TABLE sym_flip", context);
        });
    }

    @Test
    public void testLongBatchesUnderALimit() throws Exception {
        // the filter hands on what it has once the LIMIT has enough: it stops ahead of the row that fails
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE q AS (SELECT x id, x % 100 m, CASE WHEN x = 40_000 THEN 0 ELSE 1 END::DECIMAL(4, 0) z FROM long_sequence(60_000))", context);
            final String sql = "SELECT /*+ parallel(1) */ id FROM q WHERE m = 7 AND 10::DECIMAL(4, 0) / z = 10";
            final String expected = "id\n107\n207\n307\n407\n7";
            TestUtils.assertEquals(expected, rows(sql + " LIMIT 5", compiler, context));
            engine.execute("UPDATE q SET m = 7 WHERE id = 40_000", context);
            TestUtils.assertEquals(expected, rows(sql + " LIMIT 5", compiler, context));
            // so it does in a branch, whose pipeline passes on what the LIMIT above the UNION ALL needs
            final String branches = "(" + sql + ") UNION ALL (" + sql + ")";
            TestUtils.assertEquals(expected, rows("SELECT * FROM (" + branches + ") LIMIT 5", compiler, context));
            final CairoException e = Assert.assertThrows(CairoException.class, () -> rows(sql, compiler, context));
            TestUtils.assertContains(e.getFlyweightMessage(), "Division by zero");
            engine.execute("DROP TABLE q", context);
        });
    }

    @Test
    public void testLongBatchesWithoutStages() throws Exception {
        // drivers without stages hand the ranges of a scan to a sink that takes them, each morsel in a batch
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE big AS (SELECT x id, (x % 1_000)::INT m, CASE WHEN x % 7 = 0 THEN NULL ELSE 't' || x % 5_000 END::VARCHAR t, timestamp_sequence(0, 1_000_000) ts "
                    + "FROM long_sequence(150_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            TestUtils.assertEquals("s\tm\tt\n11250075000\t999\t128572", rows("SELECT sum(id) s, max(m) m, count(t) t FROM big", compiler, context));
            for (String sql : new String[]{
                    "SELECT sum(id) s, max(m) m, count(t) t FROM big",
                    "SELECT m, sum(id) s, max(t) t FROM big GROUP BY m",
                    "SELECT t, count() c FROM (SELECT t FROM big UNION ALL SELECT t FROM big) GROUP BY t",
                    "SELECT m, id, t FROM big LATEST ON ts PARTITION BY m",
                    "SELECT /*+ leading(p big) */ p.id, big.t FROM p JOIN big ON p.id = big.id"
            }) {
                assertRows(sql, compiler, context);
                final PlanAnalysis evidence = readEvidence(sql, compiler, context);
                Assert.assertTrue(sql, evidence.getMetric(Metric.SINK_BATCHES) > 0);
                Assert.assertTrue(sql + ", " + evidence.getMetric(Metric.SINK_BATCHES) + " batches, " + evidence.getMetric(Metric.MORSELS) + " morsels",
                        evidence.getMetric(Metric.SINK_BATCHES) <= evidence.getMetric(Metric.MORSELS));
            }
            engine.execute("DROP TABLE big", context);
        });
    }

    @Test
    public void testMemoryLimitEndsTheRun() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            // each row finds 100 others: the limit has room for the build, which names their texts on their pages, and none
            // for the texts of the few rows that tell a run how wide they are
            engine.execute("CREATE TABLE w AS (SELECT (x % 4)::INT k, rnd_varchar(40_000, 40_000, 0) t FROM long_sequence(400))", context);
            final String sql = "SELECT p.id + 1 i, w.t || p.t t FROM p JOIN w ON p.k = w.k WHERE p.id < 4";
            final String expected = rowsBaseline(sql, compiler, context);
            assertJoinedWideRows(expected, 100, 40_000);
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L << 20);
                try {
                    final CairoException e = Assert.assertThrows(CairoException.class, () -> rows(factory, context));
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
                TestUtils.assertEquals(expected, rows(factory, context));
            }
        });
    }

    @Test
    public void testProbeBeforeARunFillsItsBatchesUnderALimit() throws Exception {
        // the function counts its calls in this mode alone. Java evaluates it, so the first join is a stage of its own; the
        // second one and the projection run together, and tell how many batches they get
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE one AS (SELECT 5 k, 1_000::TIMESTAMP ts FROM long_sequence(1))", context);
            engine.execute("CREATE TABLE many AS (SELECT 5 k, x v, (x % 100 = 0)::INT n FROM long_sequence(200_000))", context);
            engine.execute("CREATE TABLE names AS (SELECT (x - 1)::INT n, x * 10 w FROM long_sequence(2))", context);
            final List<String> expectedLines = new ArrayList<>(2_000);
            for (int x = 100; x <= 200_000; x += 100) {
                expectedLines.add(Integer.toString(x + 20));
            }
            final String expected = sortedRows("s", expectedLines);
            Assert.assertEquals(2_001, expected.lines().count());
            for (String probe : new String[]{"one o", "(SELECT k, ts FROM one ORDER BY k) o"}) {
                final String sql = "SELECT /*+ parallel(1) leading(o m l) */ m.v + l.w s FROM " + probe
                        + " LEFT JOIN many m ON o.k = m.k AND test_timestamp_counter(o.ts + m.n) > o.ts LEFT JOIN names l ON m.n = l.n";
                for (String limit : new String[]{"", " LIMIT 100_000"}) {
                    TestUtils.assertEquals(expected, rows(sql + limit, compiler, context));
                    // 2,000 pairs pass, some 20 of each batch of them
                    final long batches = readEvidence(sql + limit, compiler, context).getMetric(Metric.NATIVE_RUN_BATCHES);
                    Assert.assertTrue(probe + limit + ": " + batches, batches > 0 && batches <= 4);
                }
            }
            for (String table : new String[]{"one", "many", "names"}) {
                engine.execute("DROP TABLE " + table, context);
            }
        });
    }

    @Test
    public void testProbeBehindFilterInRunStopsEarlyUnderALimit() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            engine.execute("CREATE TABLE probe_a AS (SELECT x id, 5::INT k FROM long_sequence(3_000))", context);
            engine.execute("CREATE TABLE mid_c AS (SELECT 2_500::LONG id FROM long_sequence(1))", context);
            engine.execute("CREATE TABLE build_b AS (SELECT 5::INT k, x v FROM long_sequence(200_000))", context);
            try {
                // batch 1 of probe_a produces 0 rows from mid_c, starting a NativeRun on batch 2 that combines
                // JoinProbe(mid_c) + LEFT JoinProbe(build_b with kernel residual); LIMIT 1 must reach the last
                // step of the run via enoughRows(next) so the LEFT probe stops after one chunk (~17 KiB written)
                // instead of filling a 1,536-row batch (~41 KiB written)
                final String sql = "SELECT /*+ parallel(1) leading(a c b) */ a.id, rpad((b.v % 50)::VARCHAR, 256, 'x') p "
                        + "FROM (SELECT id, k FROM probe_a ORDER BY id) a "
                        + "JOIN mid_c c ON a.id = c.id LEFT JOIN build_b b ON a.k = b.k AND (a.id + b.v) % 50 = 1 LIMIT 1";
                TestUtils.assertEquals("id\tp\n2500\t1" + "x".repeat(255), rows(sql, compiler, context));
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128L << 20);
                final PlanAnalysis evidence;
                try {
                    evidence = readEvidence(sql, compiler, context);
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
                Assert.assertTrue("expected native run batches, got " + evidence.getMetric(Metric.NATIVE_RUN_BATCHES), evidence.getMetric(Metric.NATIVE_RUN_BATCHES) > 0);
                final long written = evidence.getMetric(Metric.SIZED_BATCH_BYTES);
                Assert.assertTrue("NativeRun wrote too many bytes under LIMIT 1: " + written, written > 0 && written <= 24 * 1024);
            } finally {
                engine.execute("DROP TABLE probe_a", context);
                engine.execute("DROP TABLE mid_c", context);
                engine.execute("DROP TABLE build_b", context);
            }
        });
    }

    @Test
    public void testRunsFitTheirBatchesToTheMemoryLimit() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            // each row finds 500 others: the texts of a whole batch of pairs take 10 MB
            engine.execute("CREATE TABLE w AS (SELECT (x % 4)::INT k, rnd_varchar(2_000, 2_000, 0) t FROM long_sequence(2_000))", context);
            final String sql = "SELECT p.id + 1 i, w.t || p.t t FROM p JOIN w ON p.k = w.k WHERE p.id < 30";
            final String expected = rowsBaseline(sql, compiler, context);
            assertJoinedWideRows(expected, 500, 2_000);
            context.setQueryEngine(QueryEngine.BATCH);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L << 20);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int i = 0; i < 3; i++) {
                    TestUtils.assertEquals(expected, rows(factory, context));
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testRunsOfEveryJoin() throws Exception {
        // the rows of the build that found no partner enter the chain behind the probe, whose view the runs write as well
        assertOnWorkers((engine, compiler, context) -> {
            for (String join : new String[]{"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"}) {
                for (String on : new String[]{"p.k = b.k", "p.k = b.k AND b.v > p.id", "p.s = b.s AND p.id % 7 = 0", "p.id = b.v AND p.t = b.t"}) {
                    final String joined = " FROM p " + join + " b ON " + on;
                    assertRuns("SELECT p.id + b.v s, p.s || 'x' x, b.s, b.t || p.u y, p.is_even" + joined, compiler, context);
                    // the last condition keeps pairs of equal ids: without a row in the build, an inner join reads no batch
                    assertRuns("SELECT p.id + b.v s, p.t, b.t bt" + joined + " WHERE p.id > b.v + 100 OR b.t IS NULL OR p.id % 3 = 0", compiler, context);
                    assertRuns("SELECT p.id + c.v s, b.t, c.s" + joined + " LEFT JOIN b c ON b.v = c.v", compiler, context);
                    assertRows("SELECT count(*) c, sum(p.id * 2 + b.v) s" + joined, compiler, context);
                }
            }
            for (String on : new String[]{"p.id < b.v AND p.id < 40", "p.t > b.t AND b.v < 9"}) {
                assertRuns("SELECT p.id + b.v s, b.s, p.t FROM p LEFT JOIN b ON " + on, compiler, context);
            }
            assertRuns("SELECT p.id + b.v s, b.s, p.t FROM p CROSS JOIN b WHERE p.id < 40 AND b.v < 60", compiler, context);
        });
    }

    @Test
    public void testRunsUnderEveryConsumer() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            final String joined = "(SELECT p.id + b.v s, p.s, b.t, p.ts, b.v FROM p JOIN b ON p.k = b.k WHERE p.id % 5 <> 0)";
            for (String sql : new String[]{
                    "SELECT s, count(*) c, sum(v) v FROM " + joined + " GROUP BY s",
                    "SELECT s, t, count(*) c FROM " + joined + " GROUP BY s, t",
                    "SELECT DISTINCT s, t FROM " + joined,
                    "SELECT s, v, row_number() OVER (PARTITION BY s ORDER BY s, v, ts) r FROM " + joined,
                    "SELECT * FROM " + joined + " UNION ALL SELECT id * 2, s, t, ts, id + 1 FROM p WHERE id % 2 = 0",
                    "SELECT s, t FROM " + joined + " EXCEPT SELECT id * 2, t FROM p WHERE id % 2 = 0",
                    "SELECT x.s, y.v FROM " + joined + " x JOIN " + joined + " y ON x.s = y.s AND x.v = y.v AND x.ts = y.ts",
                    "SELECT x.s, b.v FROM (SELECT id + 1 s, k + 0 k FROM p WHERE id > 5) x JOIN (SELECT v * 2 v, k + 0 k FROM b WHERE v > 5) b ON x.k = b.k",
            }) {
                assertRuns(sql, compiler, context);
            }
            for (String sql : new String[]{
                    "SELECT * FROM " + joined + " ORDER BY s, v, ts",
                    "SELECT s, v, ts FROM " + joined + " ORDER BY s, v, ts LIMIT 17",
                    "SELECT id + 1 i, ts FROM p WHERE id > 40 ORDER BY ts LIMIT 5, 2_900",
                    "SELECT id + 1 i, ts FROM p WHERE id > 40 ORDER BY ts LIMIT -700",
            }) {
                assertRows(sql, compiler, context);
            }
        });
    }

    @Test
    public void testSymbolsCompareByTheirKeys() throws Exception {
        // the drivers and the steps of a run look the values up in the dictionaries of the columns they read: a value that a
        // dictionary lacks and NULL among them
        assertOnWorkers((engine, compiler, context) -> {
            for (String condition : new String[]{"# = 'b'", "# <> 'b'", "# = 'zz'", "'zz' <> #", "# = NULL", "# <> NULL", "# IN ('a', 'zz')", "# NOT IN ('zz')",
                    "# NOT IN ('a', NULL)", "# IN (NULL, 'c')", "# IN ('b', 'c', 'd')", "# = 'a' OR # = 'c'", "# = 'b' AND # <> 'a'"}) {
                final String s = condition.replace("#", "s");
                final String ps = condition.replace("#", "p.s");
                final String bs = condition.replace("#", "b.s");
                // Top-level "s = 'zz'" hits BatchFilter's all-missing-symbols fast-empty short circuit (0 rows without NativeRun).
                if ("# = 'zz'".equals(condition)) {
                    assertRows("SELECT id + 1 i, s FROM p WHERE " + s, compiler, context);
                } else {
                    assertRuns("SELECT id + 1 i, s FROM p WHERE " + s, compiler, context);
                }
                assertRuns("SELECT id + 1 i, CASE WHEN " + s + " THEN id WHEN s IN ('b', 'zz') THEN 2 ELSE 3 END c FROM p WHERE id % 3 <> 0", compiler, context);
                assertRuns("SELECT p.id + b.v i, p.s, b.s t FROM p JOIN b ON p.k = b.k WHERE " + ps + " OR " + bs, compiler, context);
                assertRows("SELECT p.id, b.v FROM p LEFT JOIN b ON p.k = b.k AND " + bs + " AND " + ps, compiler, context);
                assertRows("SELECT k, sum(CASE WHEN " + s + " THEN id END) x, count(*) FILTER (WHERE " + s + ") y FROM p GROUP BY k", compiler, context);
                assertRows("SELECT i + 1 i, s FROM (SELECT id i, s FROM p UNION ALL SELECT v, s FROM b) WHERE " + s, compiler, context);
                assertRows("SELECT s, count(*) c FROM p GROUP BY s HAVING " + s, compiler, context);
            }
        });
    }

    @Test
    public void testSymbolsOfARunKeepTheirTexts() throws Exception {
        // those of a table, computed ones whose texts grow with the batches, of the build, and of an input whose tables differ
        assertOnWorkers((engine, compiler, context) -> {
            for (String sql : new String[]{
                    "SELECT id + 1 i, s, s || 'x' x FROM p WHERE s <> 'a'",
                    "SELECT id + 1 i, ('k' || id)::SYMBOL x, s FROM p WHERE id % 3 = 0",
                    "SELECT x, length(x) n, s FROM (SELECT ('k' || id)::SYMBOL x, s FROM p WHERE id % 3 = 0) WHERE length(x) > 2",
                    "SELECT p.s, b.s bs, p.id + b.v v FROM p JOIN b ON p.s = b.s AND p.id = b.v",
                    "SELECT q.x, b.s, q.i + b.v v FROM (SELECT ('k' || k)::SYMBOL x, id + 0 i, k + 0 k FROM p WHERE id > 7) q LEFT JOIN b ON q.k = b.k",
                    "SELECT i + 1 i, s FROM (SELECT id i, s FROM p UNION ALL SELECT v, s FROM b) WHERE s IS NOT NULL",
                    "SELECT x, count(*) c FROM (SELECT ('k' || k)::SYMBOL x, id + 1 i FROM p WHERE id > 7) GROUP BY x",
            }) {
                assertRuns(sql, compiler, context);
            }
        });
    }

    @Test
    public void testTheSamePlanRunsAgain() throws Exception {
        // the runs of an execution leave nothing to the next one, whose data and bind values differ
        assertOnWorkers((engine, compiler, context) -> {
            final String sql = "SELECT p.id * 2 i, p.s, b.t FROM p JOIN b ON p.k = b.k WHERE p.id > $1";
            context.getBindVariableService().clear();
            context.getBindVariableService().setLong(0, 0);
            context.setQueryEngine(QueryEngine.BATCH);
            final int[] bKeyCounts = new int[40];
            for (int v = 1; v <= 150; v++) {
                final int k = v % 50;
                if (k < 40) {
                    bKeyCounts[k]++;
                }
            }
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (long bound : new long[]{100, 2_990, 5_000, 0}) {
                    context.getBindVariableService().setLong(0, bound);
                    final String expected = rowsBaseline(sql.replace("$1", Long.toString(bound)), compiler, context);
                    long expectedCount = 0;
                    for (int id = (int) Math.max(1, bound + 1); id <= 4_500; id++) {
                        if (id % 50 != 0) {
                            expectedCount += bKeyCounts[id % 40];
                        }
                    }
                    Assert.assertEquals("bound=" + bound, expectedCount, expected.lines().skip(1).count());
                    context.setQueryEngine(QueryEngine.BATCH);
                    TestUtils.assertEquals(expected, rows(factory, context));
                    // a cursor that closes in the middle of its rows
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        for (int i = 0; i < 10 && cursor.hasNext(); i++) {
                            Assert.assertNotNull(cursor.getRecord());
                        }
                    }
                    engine.execute("INSERT INTO b SELECT x + " + bound + ", (x % 40)::INT, 'n' || x, 'text of ' || x FROM long_sequence(50)", context);
                    for (int x = 1; x <= 50; x++) {
                        bKeyCounts[x % 40]++;
                    }
                }
            }
        });
    }

    private static void assertOnWorkers(RunTest test) throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(
                new TestWorkerPool("native-run", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST),
                (engine, compiler, context) -> {
                    engine.getBatchTestHooks().setSmallDataShared(true);
                    // 20 hours, each a batch: so some driver reads more than one, and a run begins with the second
                    engine.execute("CREATE TABLE p AS (SELECT x id, (CASE WHEN x % 50 = 0 THEN NULL ELSE x % 40 END)::INT k, rnd_symbol('a', 'b', 'c', NULL) s, "
                            + "CASE WHEN x % 11 = 0 THEN NULL ELSE 'text of ' || x END::VARCHAR t, CASE WHEN x % 13 = 0 THEN NULL ELSE 'string ' || x END::STRING u, "
                            + "x * 1.5 d, x % 2 = 0 is_even, timestamp_sequence(0, 16_000_000) ts FROM long_sequence(4_500)) TIMESTAMP(ts) PARTITION BY HOUR", context);
                    engine.execute("CREATE TABLE b AS (SELECT x v, (x % 50)::INT k, rnd_symbol('b', 'c', 'd', NULL) s, 'text of ' || x t FROM long_sequence(150))", context);
                    test.run(engine, compiler, context);
                    engine.execute("DROP TABLE p", context);
                    engine.execute("DROP TABLE b", context);
                },
                configuration,
                LOG
        ));
    }

    private static void assertJoinedWideRows(String result, int perKeyCount, int randomLen) {
        final String[] lines = result.split("\n");
        Assert.assertEquals("i\tt", lines[0]);
        Assert.assertEquals(1 + 3 * perKeyCount, lines.length);
        final int[] idCounts = new int[5];
        for (int idx = 1; idx < lines.length; idx++) {
            final int tab = lines[idx].indexOf('\t');
            final int i = Integer.parseInt(lines[idx].substring(0, tab));
            final String t = lines[idx].substring(tab + 1);
            Assert.assertTrue("unexpected i=" + i, i >= 2 && i <= 4);
            idCounts[i]++;
            final String suffix = "text of " + (i - 1);
            // rnd_varchar(N, N, 0) generates N Unicode code points, which may exceed N UTF-16 chars.
            Assert.assertEquals(randomLen + suffix.length(), t.codePointCount(0, t.length()));
            Assert.assertTrue(t.endsWith(suffix));
        }
        for (int i = 2; i <= 4; i++) {
            Assert.assertEquals("count for i=" + i, perKeyCount, idCounts[i]);
        }
    }

    /**
     * Expects the same rows from {@code sql} across all 4 execution modes (serial/parallel x stage-by-stage/runs),
     * using single-thread stage-by-stage execution as the baseline.
     */
    private static void assertRows(String sql, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final String serialSql = serial(sql);
        final String expected = rowsBaseline(serialSql, compiler, context);
        for (String hinted : new String[]{sql, serialSql}) {
            for (boolean isDeclined : new boolean[]{false, true}) {
                if (isDeclined && hinted.equals(serialSql)) {
                    continue;
                }
                context.getCairoEngine().getBatchTestHooks().setStageRunsDeclined(isDeclined);
                try {
                    TestUtils.assertEquals(hinted + ", declined: " + isDeclined, expected, rows(hinted, compiler, context));
                } finally {
                    context.getCairoEngine().getBatchTestHooks().setStageRunsDeclined(false);
                }
            }
        }
    }

    @Test
    public void testRunBeginsWithTheSecondOrTheFirstLongBatch() throws Exception {
        assertOnWorkers((engine, compiler, context) -> {
            // a day is a batch: its rows, the days, and the batches that go through both stages in one call; a driver reads
            // the small ones as well
            engine.getBatchTestHooks().setSmallDataShared(true);
            for (int[] table : new int[][]{{100, 1, 0}, {2_048, 1, 0}, {2_049, 1, 1}, {100, 4, 3}, {2_049, 3, 3}}) {
                final long total = (long) table[0] * table[1];
                engine.execute("CREATE TABLE days AS (SELECT x id, ((x - 1) / " + table[0] + " * 86_400_000_000 + x)::TIMESTAMP ts FROM long_sequence("
                        + total + ")) TIMESTAMP(ts) PARTITION BY DAY", context);
                final String sql = "SELECT /*+ parallel(1) */ id * 3 x, ts FROM days WHERE id % 5 <> 2";
                final List<String> expectedLines = new ArrayList<>();
                final StringSink lineSink = new StringSink();
                for (long id = 1; id <= total; id++) {
                    if (id % 5 != 2) {
                        lineSink.clear();
                        lineSink.put(id * 3).put('\t');
                        MicrosTimestampDriver.INSTANCE.append(lineSink, (id - 1) / table[0] * 86_400_000_000L + id);
                        expectedLines.add(lineSink.toString());
                    }
                }
                TestUtils.assertEquals(sortedRows("x\tts", expectedLines), rows(sql, compiler, context));
                assertRows(sql, compiler, context);
                Assert.assertEquals(table[0] + " rows, " + table[1] + " days", table[2], readEvidence(sql, compiler, context).getMetric(Metric.NATIVE_RUN_BATCHES));
                engine.execute("DROP TABLE days", context);
            }
        });
    }

    /**
     * As {@link #assertRows}, and expects that some batches go through neighbouring stages in one call.
     */
    private static void assertRuns(String sql, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        assertRows(sql, compiler, context);
        final String serial = serial(sql);
        Assert.assertTrue(sql, readEvidence(sql, compiler, context).getMetric(Metric.NATIVE_RUN_BATCHES) > 0);
        Assert.assertTrue(serial, readEvidence(serial, compiler, context).getMetric(Metric.NATIVE_RUN_BATCHES) > 0);
    }

    private static PlanAnalysis readEvidence(String sql, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
             BatchMetrics metrics = BatchMetrics.open();
             RecordCursor cursor = factory.getCursor(context)) {
            while (cursor.hasNext()) {
                Assert.assertNotNull(cursor.getRecord());
            }
            return metrics.metrics();
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * The rows of {@code sql} under their header, sorted by their text, run on BATCH.
     */
    private static String rows(String sql, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            return rows(factory, context);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    private static String rows(RecordCursorFactory factory, SqlExecutionContext context) throws Exception {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
        }
        final String[] lines = sink.toString().split("\n", 2);
        return lines[0] + "\n" + lines[1].lines().sorted().collect(Collectors.joining("\n"));
    }

    /**
     * Single-thread stage-by-stage baseline execution on BATCH (with NativeRun disabled).
     */
    private static String rowsBaseline(String sql, SqlCompiler compiler, SqlExecutionContext context) throws Exception {
        context.getCairoEngine().getBatchTestHooks().setStageRunsDeclined(true);
        try {
            return rows(serial(sql), compiler, context);
        } finally {
            context.getCairoEngine().getBatchTestHooks().setStageRunsDeclined(false);
        }
    }

    private static String serial(String sql) {
        return sql.contains("parallel(1)") ? sql : sql.replaceFirst("SELECT ", "SELECT /*+ parallel(1) */ ");
    }

    private static String sortedRows(String header, List<String> rows) {
        return header + "\n" + rows.stream().sorted().collect(Collectors.joining("\n"));
    }

    @FunctionalInterface
    private interface RunTest {
        void run(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context) throws Exception;
    }
}
