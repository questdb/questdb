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
package io.questdb.test.griffin;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.groupby.SampleByInterpolateRecordCursorFactory;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.CountingSqlExecutionCircuitBreaker;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicLong;


public class SampleByInterpolateRewindTest extends AbstractCairoTest {
    private static final String EXPECTED = """
            ts\tk\tv
            2024-01-01T00:00:00.000000Z\ta\t1
            2024-01-01T00:00:00.000000Z\tlate-key\t2
            2024-01-01T01:00:00.000000Z\ta\t3
            2024-01-01T01:00:00.000000Z\tlate-key\t6
            2024-01-01T02:00:00.000000Z\ta\t5
            2024-01-01T02:00:00.000000Z\tlate-key\t10
            2024-01-01T03:00:00.000000Z\ta\t7
            2024-01-01T03:00:00.000000Z\tlate-key\t14
            """;
    private static final String SQL = "SELECT ts, k, sum(v) v FROM prices "
            + "SAMPLE BY 1h FILL(LINEAR) ALIGN TO CALENDAR TIME ZONE 'UTC'";

    @Override
    @Before
    public void setUp() {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_ENABLED, "false");
        super.setUp();
    }

    @Test
    public void testCrossJoinLimitedLinearRhs() throws Exception {
        assertMemoryLeak(() -> {
            createPrices("SYMBOL", "'late-key'");
            assertQuery("SELECT m.x, s.k, s.v FROM long_sequence(4) m CROSS JOIN (" + SQL + " LIMIT 1) s")
                    .noLeakCheck().noRandomAccess()
                    .withPlanContaining("Cross Join", "Limit", "Sample By", "Stream Group By")
                    .withPlanNotContaining("Materialize", "Sort")
                    .withBatchPlanContaining("Cross Join", "Limit", "Fill", "Sample By")
                    .withBatchPlanNotContaining("Sort")
                    .returns("""
                            x\tk\tv
                            1\ta\t1
                            2\ta\t1
                            3\ta\t1
                            4\ta\t1
                            """);
        });
    }

    @Test
    public void testGridCellsFollowKeyArrival() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE wide AS (
                        SELECT CASE WHEN x <= 65 THEN 0 ELSE (x - 65) * 3_600_000_000 END::TIMESTAMP ts, (x % 65)::SYMBOL k, x v
                        FROM long_sequence(130)
                    ) TIMESTAMP(ts)""");
            final String sql = "SELECT ts, k, sum(v) s FROM wide SAMPLE BY 1h FILL(LINEAR) ALIGN TO CALENDAR";
            try (RecordCursorFactory factory = select(sql)) {
                assertRowCount(factory, 66 * 65);
                if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                    // Grid cell tracking is specific to LEGACY SampleByInterpolateRecordCursorFactory.
                    Assert.assertEquals(66 * 65, interpolation(factory).getGridCellCount());
                }
                execute("INSERT INTO wide VALUES (66 * 3_600_000_000, 'late', 1)");
                assertRowCount(factory, 67 * 66);
                if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                    // Grid cell tracking is specific to LEGACY SampleByInterpolateRecordCursorFactory.
                    Assert.assertEquals(66 * 65 + 66, interpolation(factory).getGridCellCount());
                }
            }
        });
    }

    @Test
    public void testGapExpansionCancellationThenReuse() throws Exception {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1 << 20);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE gaps (v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO gaps VALUES (1, '2025-01-01'), (2, '2025-01-01T00:10')");
            final String sql = "SELECT ts, avg(v) v FROM gaps SAMPLE BY 1T FILL(LINEAR) ALIGN TO FIRST OBSERVATION";
            final AtomicLong checks = new AtomicLong();
            try (
                    NetworkSqlExecutionCircuitBreaker network = new NetworkSqlExecutionCircuitBreaker(engine,
                            new DefaultSqlExecutionCircuitBreakerConfiguration() {
                                @Override
                                public int getCircuitBreakerThrottle() {
                                    return 0;
                                }
                            });
                    SqlExecutionContextImpl cancellable = new SqlExecutionContextImpl(engine, 1)
                            .with(sqlExecutionContext.getSecurityContext(), null, null, -1, new CountingSqlExecutionCircuitBreaker(network) {
                                @Override
                                public void statefulThrowExceptionIfTripped() {
                                    super.statefulThrowExceptionIfTripped();
                                    // The two rows take far fewer checks than the 600k buckets of the gap.
                                    if (checks.incrementAndGet() == 100) {
                                        network.cancel();
                                    }
                                }
                            });
                    RecordCursorFactory factory = select(sql)
            ) {
                try (MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(
                        sqlExecutionContext.getSecurityContext(), 42, MemoryTrackerWorkload.QUERY)) {
                    cancellable.setMemoryTracker(tracker);
                    try (RecordCursor cursor = factory.getCursor(cancellable)) {
                        if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                            // BATCH copies non-thread-safe circuit breakers in CursorContext and streams Fill in batches; cancel the underlying network breaker mid-stream.
                            long pulled = 0;
                            while (cursor.hasNext()) {
                                if (++pulled == 1_000) {
                                    network.cancel();
                                }
                            }
                        } else {
                            cursor.hasNext();
                        }
                        Assert.fail("expected cancellation during the gap expansion");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.getFlyweightMessage().toString(), e.isCancellation());
                        if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                            // SampleByInterpolateRecordCursorFactory is a LEGACY-only factory; BATCH compiles to BatchRecordCursorFactory.
                            Assert.assertFalse(interpolation(factory).isBuilt());
                        }
                    } finally {
                        network.clear();
                    }
                    Assert.assertEquals(0, tracker.getUsed());
                } finally {
                    cancellable.setMemoryTracker(null);
                }

                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                try (MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(
                        sqlExecutionContext.getSecurityContext(), 43, MemoryTrackerWorkload.QUERY)) {
                    cancellable.setMemoryTracker(tracker);
                    try (RecordCursor cursor = factory.getCursor(cancellable)) {
                        final Record record = cursor.getRecord();
                        long bucket = 0;
                        while (cursor.hasNext()) {
                            Assert.assertEquals(1_735_689_600_000_000L + bucket * 1_000, record.getTimestamp(0));
                            Assert.assertEquals(1 + bucket / 600_000.0, record.getDouble(1), 1e-12);
                            bucket++;
                        }
                        Assert.assertEquals(600_001, bucket);
                    }
                    Assert.assertEquals(0, tracker.getUsed());
                } finally {
                    cancellable.setMemoryTracker(null);
                }
            }
        });
    }

    @Test
    public void testLateGapCancellationThenReuse() throws Exception {
        assertMemoryLeak(() -> {
            createPrices("VARCHAR", "'late-key'");
            assertQuery(SQL).noLeakCheck()
                    .withBatchPlanContaining("Fill", "Sample By", "fill: [LINEAR]")
                    .assertsPlanContaining("Stream Group By");
            try (
                    NetworkSqlExecutionCircuitBreaker breaker = new NetworkSqlExecutionCircuitBreaker(engine,
                            new DefaultSqlExecutionCircuitBreakerConfiguration() {
                                @Override
                                public int getCircuitBreakerThrottle() {
                                    return 0;
                                }
                            });
                    SqlExecutionContextImpl cancellable = new SqlExecutionContextImpl(engine, 1)
                            .with(sqlExecutionContext.getSecurityContext(), null, null, -1, breaker);
                    RecordCursorFactory factory = select(SQL);
                    MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(
                            sqlExecutionContext.getSecurityContext(), 42, MemoryTrackerWorkload.MAT_VIEW_REFRESH)
            ) {
                cancellable.setMemoryTracker(tracker);
                try {
                    for (int iteration = 0; iteration < 2; iteration++) {
                        try (RecordCursor cursor = factory.getCursor(cancellable)) {
                            breaker.cancel();
                            try {
                                cursor.hasNext();
                                Assert.fail("expected cancellation before the first build");
                            } catch (CairoException e) {
                                Assert.assertTrue(e.getFlyweightMessage().toString(), e.isCancellation());
                                Assert.assertTrue(e.isInterruption());
                                if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                                    // isBuilt() is specific to LEGACY SampleByInterpolateRecordCursorFactory.
                                    Assert.assertFalse(interpolation(factory).isBuilt());
                                }
                            }
                        } finally {
                            breaker.clear();
                        }
                        Assert.assertEquals(0, tracker.getUsed());
                        try (RecordCursor cursor = factory.getCursor(cancellable)) {
                            for (int pass = 0; pass < 2; pass++) {
                                final StringSink result = new StringSink();
                                CursorPrinter.println(cursor, factory.getMetadata(), result);
                                TestUtils.assertEquals(EXPECTED, result);
                                if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                                    // Grid cell and build state are specific to LEGACY SampleByInterpolateRecordCursorFactory.
                                    Assert.assertEquals(6, interpolation(factory).getGridCellCount());
                                    Assert.assertTrue(interpolation(factory).isBuilt());
                                }
                                cursor.toTop();
                            }
                        }
                        Assert.assertEquals(0, tracker.getUsed());
                    }
                } finally {
                    cancellable.setMemoryTracker(null);
                }
            }
            assertQuery(SQL).noLeakCheck().timestamp("ts").expectSize().returns(EXPECTED);
        });
    }

    @Test
    public void testLateGapFactoryReuseAfterGrowth() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 256);
        assertMemoryLeak(() -> {
            final String lateKey = "long-key-".repeat(64);
            execute("CREATE TABLE prices (ts TIMESTAMP, k VARCHAR, v LONG) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO prices VALUES
                    (0, 'a', 1), (32_000, 'a', 1), (32_000, '%s', 2), (33_000, '%s', 2)
                    """.formatted(lateKey, lateKey));
            bindVariableService.setLong("max", 2);
            final String sql = "SELECT ts, k, sum(v) v FROM prices WHERE v <= :max "
                    + "SAMPLE BY 1T FILL(LINEAR) ALIGN TO CALENDAR TIME ZONE 'UTC'";
            assertQuery(sql).noLeakCheck()
                    .withBatchPlanContaining("Fill", "Sample By", "fill: [LINEAR]")
                    .assertsPlanContaining("Stream Group By");
            try (RecordCursorFactory factory = select(sql)) {
                for (int iteration = 0; iteration < 5; iteration++) {
                    final int max = switch (iteration) {
                        case 1 -> 1;
                        case 2 -> 0;
                        default -> 2;
                    };
                    if (iteration == 4) {
                        execute("INSERT INTO prices VALUES (34_000, '" + lateKey + "', 2)");
                    }
                    bindVariableService.setLong("max", max);
                    final int expectedCount = max == 0 ? 0 : max == 1 ? 33 : iteration == 4 ? 70 : 68;
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        cursor.toTop();
                        for (int pass = 0; pass < 2; pass++) {
                            int count = 0;
                            boolean hasFirstKey = false;
                            while (cursor.hasNext()) {
                                Assert.assertEquals((count / (max == 2 ? 2 : 1)) * 1000L, cursor.getRecord().getTimestamp(0));
                                final String key = cursor.getRecord().getVarcharA(1).toString();
                                Assert.assertTrue(key.equals("a") || key.equals(lateKey));
                                final boolean isFirstKey = key.equals("a");
                                if (max == 2 && count % 2 == 1) {
                                    Assert.assertNotEquals(hasFirstKey, isFirstKey);
                                }
                                hasFirstKey = isFirstKey;
                                Assert.assertEquals(isFirstKey ? 1 : 2, cursor.getRecord().getLong(2));
                                count++;
                            }
                            Assert.assertEquals(expectedCount, count);
                            if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                                // BATCH streams Fill without materializing a known cursor size or LEGACY interpolation grid.
                                Assert.assertEquals(-1, cursor.size());
                            } else {
                                Assert.assertEquals(expectedCount, cursor.size());
                                if (max == 2) {
                                    Assert.assertEquals(iteration == 4 ? 38 : 36, interpolation(factory).getGridCellCount());
                                }
                            }
                            cursor.toTop();
                        }
                        Assert.assertEquals(expectedCount > 0, cursor.hasNext()); // Close a partially read result before reuse.
                    }
                }
            }
            assertQuery("SELECT count() n FROM (" + sql + ")").noLeakCheck().noRandomAccess().expectSize().returns("n\n70\n");
        });
    }

    @Test
    public void testLateGapInactiveParquet() throws Exception {
        assertMemoryLeak(() -> {
            createPrices("VARCHAR", "'late-key'");
            execute("INSERT INTO prices VALUES ('2024-01-02', 'active-partition', 100)");
            execute("ALTER TABLE prices CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'");
            try (TableReader reader = getReader("prices")) {
                Assert.assertTrue(reader.getTxFile().isPartitionParquet(0));
                Assert.assertFalse(reader.getTxFile().isPartitionParquet(1));
            }
            final String sql = SQL.replace("FROM prices", "FROM prices WHERE ts < '2024-01-02'");
            assertQuery(sql).noLeakCheck().timestamp("ts").expectSize()
                    .withPlanContaining("Sample By", "Stream Group By")
                    .withPlanNotContaining("Sort", "Materialize")
                    .withBatchPlanContaining("Fill", "Sample By", "Interval Scan")
                    .withBatchPlanNotContaining("Sort")
                    .returns(EXPECTED);
        });
    }

    @Test
    public void testLateGapRewindPreservesCursorContracts() throws Exception {
        assertMemoryLeak(() -> {
            for (int type = 0; type < 2; type++) {
                createPrices(type == 0 ? "SYMBOL" : "VARCHAR", type == 0 ? "'late-key'" : "null");
                assertQuery(SQL).noLeakCheck().timestamp("ts").expectSize()
                        .withPlanContaining("Sample By", "Stream Group By")
                        .withPlanNotContaining("Sort", "Materialize")
                        .withBatchPlanContaining("Fill", "Sample By", "Table Scan")
                        .withBatchPlanNotContaining("Sort")
                        .returns(type == 0 ? EXPECTED : EXPECTED.replace("late-key", ""));
                try (RecordCursorFactory factory = select(SQL);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final boolean isBatch = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH;
                    // BATCH streams Fill with size() == -1 and no random access, whereas LEGACY materializes the grid.
                    Assert.assertEquals(!isBatch, factory.recordCursorSupportsRandomAccess());
                    cursor.toTop(); // Before the first build.
                    for (int consumed : new int[]{0, 1, 3, 8}) {
                        cursor.toTop();
                        for (int i = 0; i < consumed; i++) {
                            Assert.assertTrue(cursor.hasNext());
                        }
                        final RecordCursor.Counter counter = new RecordCursor.Counter();
                        cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), counter);
                        Assert.assertEquals(8 - consumed, counter.get());
                        Assert.assertFalse(cursor.hasNext());
                        Assert.assertEquals(isBatch ? -1 : 8, cursor.size());
                        cursor.toTop();
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(1, cursor.getRecord().getLong(2));
                    }
                    // A rewind replays the built map: it neither rebuilds nor moves the heap.
                    if (isBatch) {
                        // BATCH streams rewind without LEGACY's preComputedStateSize or random-access row IDs.
                        for (int i = 0; i < 10; i++) {
                            cursor.toTop();
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(1, cursor.getRecord().getLong(2));
                        }
                    } else {
                        final long firstRowId = cursor.getRecord().getRowId();
                        for (int i = 0; i < 10; i++) {
                            cursor.toTop();
                            Assert.assertEquals(1, cursor.preComputedStateSize());
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(firstRowId, cursor.getRecord().getRowId());
                        }
                    }
                }
                execute("DROP TABLE prices");
            }
        });
    }

    @Test
    public void testLateKeyErrorThenReuse() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 1024);
        setProperty(PropertyKey.CAIRO_SQL_MAP_MAX_RESIZES, 0);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE prices (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts)");
            execute("INSERT INTO prices SELECT (x * 1_000)::TIMESTAMP, 'k' || x, x FROM long_sequence(1_000)");
            bindVariableService.setLong("max", 1_000);
            final String sql = "SELECT ts, k, sum(v) v FROM prices WHERE v <= :max "
                    + "SAMPLE BY 1T FILL(LINEAR) ALIGN TO CALENDAR TIME ZONE 'UTC'";
            assertQuery(sql).noLeakCheck()
                    .withBatchPlanContaining("Fill", "Sample By", "fill: [LINEAR]")
                    .assertsPlanContaining("Stream Group By");
            if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                // LEGACY uses cairo.sql.map.max.resizes=0 on SampleByInterpolateRecordCursorFactory; BATCH enforces cairo.query.memory.limit.bytes instead.
                try (RecordCursorFactory factory = select(sql);
                     MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(
                             sqlExecutionContext.getSecurityContext(), 42, MemoryTrackerWorkload.MAT_VIEW_REFRESH)) {
                    sqlExecutionContext.setMemoryTracker(tracker);
                    try {
                        for (int iteration = 0; iteration < 2; iteration++) {
                            bindVariableService.setLong("max", 1_000);
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                try {
                                    cursor.hasNext();
                                    Assert.fail("expected grid resize limit");
                                } catch (CairoException e) {
                                    TestUtils.assertContains(e.getFlyweightMessage(), "limit of 0 resizes exceeded in FILL(LINEAR)");
                                    Assert.assertTrue(interpolation(factory).getGridCellCount() > 1);
                                    Assert.assertFalse(interpolation(factory).isBuilt());
                                }
                            }
                            Assert.assertEquals(0, tracker.getUsed());
                            bindVariableService.setLong("max", 1);
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(1, cursor.getRecord().getLong(2));
                                Assert.assertFalse(cursor.hasNext());
                            }
                            Assert.assertEquals(0, tracker.getUsed());
                        }
                    } finally {
                        sqlExecutionContext.setMemoryTracker(null);
                    }
                }
            }
            bindVariableService.setLong("max", 1_000);
            assertBatchMemoryLimit(sql, 64 * 1024L);
            bindVariableService.setLong("max", 1);
            assertQuery(sql).noLeakCheck().timestamp("ts").expectSize()
                    .returns("ts\tk\tv\n1970-01-01T00:00:00.001000Z\tk1\t1\n");
        });
    }

    @Test
    public void testLateKeyGridFitsMemoryLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 3 << 20);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE late (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO late
                    SELECT CASE WHEN x <= 64 THEN 0 ELSE 1_999_000_000 END::TIMESTAMP, 'k' || ((x - 1) % 64),
                           (x - 1) % 64 + CASE WHEN x <= 64 THEN 0 ELSE 1_999 END
                    FROM long_sequence(128)
                    """);
            execute("INSERT INTO late VALUES (1_000_000, 'late', 1_001), (1_999_000_000, 'late', 2_999)");
            final String sql = "SELECT count() n, sum(v) s FROM (SELECT ts, k, avg(v) v FROM late "
                    + "SAMPLE BY 1s FILL(LINEAR) ALIGN TO CALENDAR)";
            try (RecordCursorFactory factory = select(sql);
                 MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(
                         sqlExecutionContext.getSecurityContext(), 42, MemoryTrackerWorkload.QUERY)) {
                sqlExecutionContext.setMemoryTracker(tracker);
                try {
                    for (int pass = 0; pass < 2; pass++) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            final StringSink result = new StringSink();
                            CursorPrinter.println(cursor, factory.getMetadata(), result);
                            TestUtils.assertEquals("n\ts\n130000\t1.35967E8\n", result);
                        }
                        Assert.assertEquals(0, tracker.getUsed());
                    }
                } finally {
                    sqlExecutionContext.setMemoryTracker(null);
                }
            }
        });
    }

    @Test
    public void testWideGapCancellationBeforeMemoryLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4 << 20);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE wide_gap (ts TIMESTAMP, k SYMBOL, v DOUBLE) TIMESTAMP(ts)");
            execute("INSERT INTO wide_gap SELECT 0::TIMESTAMP, 'k' || x, x FROM long_sequence(64)");
            execute("INSERT INTO wide_gap VALUES ('1970-01-02', 'k1', 1)");
            final String sql = "SELECT ts, k, avg(v) v FROM wide_gap SAMPLE BY 1T FILL(LINEAR) ALIGN TO FIRST OBSERVATION";
            final AtomicLong checks = new AtomicLong();
            try (
                    NetworkSqlExecutionCircuitBreaker network = new NetworkSqlExecutionCircuitBreaker(engine,
                            new DefaultSqlExecutionCircuitBreakerConfiguration() {
                                @Override
                                public int getCircuitBreakerThrottle() {
                                    return 10_000;
                                }
                            });
                    SqlExecutionContextImpl cancellable = new SqlExecutionContextImpl(engine, 1)
                            .with(sqlExecutionContext.getSecurityContext(), null, null, -1, new CountingSqlExecutionCircuitBreaker(network) {
                                @Override
                                public void statefulThrowExceptionIfTripped() {
                                    super.statefulThrowExceptionIfTripped();
                                    // The 65 rows take far fewer checks than the 86.4M buckets of the gap.
                                    if (checks.incrementAndGet() == 1_000) {
                                        network.cancel();
                                    }
                                }
                            });
                    RecordCursorFactory factory = select(sql);
                    MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(
                            sqlExecutionContext.getSecurityContext(), 42, MemoryTrackerWorkload.QUERY)
            ) {
                cancellable.setMemoryTracker(tracker);
                try (RecordCursor cursor = factory.getCursor(cancellable)) {
                    if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                        // BATCH copies non-thread-safe circuit breakers in CursorContext and streams Fill in batches; cancel the underlying network breaker mid-stream.
                        long pulled = 0;
                        while (cursor.hasNext()) {
                            if (++pulled == 5_000) {
                                network.cancel();
                            }
                        }
                    } else {
                        cursor.hasNext();
                    }
                    Assert.fail("expected cancellation during the gap expansion");
                } catch (CairoException e) {
                    Assert.assertTrue(e.getFlyweightMessage().toString(), e.isCancellation());
                    if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                        // isBuilt() is specific to LEGACY SampleByInterpolateRecordCursorFactory.
                        Assert.assertFalse(interpolation(factory).isBuilt());
                    }
                } finally {
                    network.clear();
                    cancellable.setMemoryTracker(null);
                }
                Assert.assertEquals(0, tracker.getUsed());
            }
        });
    }

    @Test
    public void testReuseWithNarrowerRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE prices (ts TIMESTAMP, k SYMBOL, v LONG) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO prices VALUES
                    ('2024-01-01T00:00', 'a', 10), ('2024-01-01T00:00', 'b', 100),
                    ('2024-01-01T01:00', 'a', 20), ('2024-01-01T01:00', 'b', 100),
                    ('2024-01-01T02:00', 'a', 30), ('2024-01-01T02:00', 'b', 100)
                    """);
            final String sql = "SELECT ts, k, sum(v) v FROM prices WHERE v <= :max "
                    + "SAMPLE BY 1h FILL(LINEAR) ALIGN TO CALENDAR TIME ZONE 'UTC' ORDER BY ts, k";
            bindVariableService.setLong("max", 100);
            try (RecordCursorFactory factory = select(sql)) {
                for (long max : new long[]{50, 100, 50}) {
                    bindVariableService.setLong("max", max);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final StringSink result = new StringSink();
                        CursorPrinter.println(cursor, factory.getMetadata(), result);
                        TestUtils.assertEquals(max == 100 ? """
                                ts\tk\tv
                                2024-01-01T00:00:00.000000Z\ta\t10
                                2024-01-01T00:00:00.000000Z\tb\t100
                                2024-01-01T01:00:00.000000Z\ta\t20
                                2024-01-01T01:00:00.000000Z\tb\t100
                                2024-01-01T02:00:00.000000Z\ta\t30
                                2024-01-01T02:00:00.000000Z\tb\t100
                                """ : """
                                ts\tk\tv
                                2024-01-01T00:00:00.000000Z\ta\t10
                                2024-01-01T01:00:00.000000Z\ta\t20
                                2024-01-01T02:00:00.000000Z\ta\t30
                                """, result);
                        if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                            // Grid cell count is specific to LEGACY SampleByInterpolateRecordCursorFactory.
                            Assert.assertEquals(max == 100 ? 6 : 3, interpolation(factory).getGridCellCount());
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testTemporalJoinsKeepInterpolatedRhsRandomAccess() throws Exception {
        assertMemoryLeak(() -> {
            createPrices("VARCHAR", "'late-key'");
            execute("CREATE TABLE ticks (ts TIMESTAMP, k VARCHAR) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO ticks VALUES
                    ('2024-01-01', 'a'), ('2024-01-01T01:00', 'late-key'),
                    ('2024-01-01T02:30', 'a'), ('2024-01-01T03:00', 'late-key')
                    """);
            try (RecordCursorFactory rhs = select(SQL)) {
                // BATCH streams Fill with no random access, whereas LEGACY materializes the interpolated grid.
                Assert.assertEquals(
                        sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH,
                        rhs.recordCursorSupportsRandomAccess()
                );
            }
            for (int join = 0; join < 2; join++) {
                final boolean isAsOf = join == 0;
                assertQuery("SELECT t.ts, t.k, s.v FROM ticks t " + (isAsOf ? "ASOF" : "LT")
                        + " JOIN (" + SQL + ") s ON (k)")
                        .noLeakCheck().timestamp("ts").noRandomAccess().expectSize()
                        .withPlanContaining(isAsOf ? "AsOf Join Light" : "Lt Join Light", "Stream Group By")
                        .withPlanNotContaining("Materialize")
                        .withBatchPlanContaining(isAsOf ? "Asof Join Sweep" : "Lt Join Sweep", "Fill", "Sample By")
                        .returns(isAsOf ? """
                                ts\tk\tv
                                2024-01-01T00:00:00.000000Z\ta\t1
                                2024-01-01T01:00:00.000000Z\tlate-key\t6
                                2024-01-01T02:30:00.000000Z\ta\t5
                                2024-01-01T03:00:00.000000Z\tlate-key\t14
                                """ : """
                                ts\tk\tv
                                2024-01-01T00:00:00.000000Z\ta\tnull
                                2024-01-01T01:00:00.000000Z\tlate-key\t2
                                2024-01-01T02:30:00.000000Z\ta\t5
                                2024-01-01T03:00:00.000000Z\tlate-key\t10
                                """);
            }
        });
    }

    private static void assertRowCount(RecordCursorFactory factory, long expected) throws Exception {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            long count = 0;
            while (cursor.hasNext()) {
                count++;
            }
            Assert.assertEquals(expected, count);
        }
    }

    private static void createPrices(String type, String lateKey) throws Exception {
        execute("CREATE TABLE prices (ts TIMESTAMP, k " + type + ", v LONG) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO prices VALUES
                ('2024-01-01', 'a', 1), ('2024-01-01T01:00', 'a', 3),
                ('2024-01-01T02:00', %s, 10), ('2024-01-01T03:00', %s, 14)
                """.formatted(lateKey, lateKey));
    }

    private static SampleByInterpolateRecordCursorFactory interpolation(RecordCursorFactory factory) {
        while (!(factory instanceof SampleByInterpolateRecordCursorFactory)) {
            factory = factory.getBaseFactory();
            Assert.assertNotNull("missing interpolation factory", factory);
        }
        return (SampleByInterpolateRecordCursorFactory) factory;
    }
}
