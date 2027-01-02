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

package io.questdb.test.griffin.engine.orderby;

import io.questdb.PropertyKey;
import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.EntityColumnFilter;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.orderby.EncodedSortRecordCursorFactory;
import io.questdb.std.BytecodeAssembler;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.TestTableReaderRecordCursor;
import io.questdb.test.tools.LimitedMemoryTracker;
import org.junit.Assert;
import org.junit.Test;

public class EncodedSortRecordCursorReuseTest extends AbstractCairoTest {

    @Test
    public void testChainResetOnReuse() throws Exception {
        // EncodedSortRecordCursor.of() runs only after construction or a close() (it asserts
        // baseCursor == null), so reuse goes through close() -> of(), as the factory drives it.
        // This exercises that cycle 5x under a tight 4 KiB / 1-page value budget: each run must
        // start from a clean recordChain, else a carried-forward varAppendOffset overflows the
        // single page. Per row (key LONG, payload LONG, ts TIMESTAMP): 8B header + 24B = 32B;
        // 100 rows = 3_200B fit one 4_096B page, but two runs' worth (6_400B) would not.
        setProperty(PropertyKey.CAIRO_SQL_SORT_VALUE_PAGE_SIZE, 4096);
        setProperty(PropertyKey.CAIRO_SQL_SORT_VALUE_MAX_BYTES, 4096);

        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (key LONG, payload LONG, ts TIMESTAMP) " +
                    "TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t " +
                    "SELECT cast(100 - x AS LONG), x, " +
                    "       timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000) " +
                    "FROM long_sequence(100)");

            final BytecodeAssembler asm = new BytecodeAssembler();
            final EntityColumnFilter ecf = new EntityColumnFilter();
            final ListColumnFilter sortFilter = new ListColumnFilter();
            sortFilter.add(1);  // sort ascending by column index 0 (key); ListColumnFilter encodes as columnIndex+1

            try (TableReader reader = newOffPoolReader(configuration, "t")) {
                ecf.of(reader.getMetadata().getColumnCount());
                final RecordSink sink = RecordSinkFactory.getInstance(
                        configuration, asm, reader.getMetadata(), ecf);

                try (
                        TestTableReaderRecordCursor base = new TestTableReaderRecordCursor().of(reader);
                        EncodedSortRecordCursorFactory factory = new EncodedSortRecordCursorFactory(
                                configuration,
                                reader.getMetadata(),
                                new SingleCursorFactory(reader.getMetadata(), base),
                                sink,
                                sortFilter,
                                configuration.getSqlSortValueMaxBytes()
                        )
                ) {
                    for (int i = 0; i < 5; i++) {
                        try (RecordCursor sortCursor = factory.getCursor(sqlExecutionContext)) {
                            Record record = sortCursor.getRecord();
                            long lastKey = Long.MIN_VALUE;
                            int rows = 0;
                            while (sortCursor.hasNext()) {
                                long key = record.getLong(0);
                                Assert.assertTrue(
                                        "iteration " + i + " row " + rows + " key must be ascending",
                                        key > lastKey);
                                lastKey = key;
                                rows++;
                            }
                            Assert.assertEquals("iteration " + i + " row count", 100, rows);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testGroupingSetsSizeEstimateMatchesAllSets() throws Exception {
        // Exercises legacy grouping-sets RecordCursor.sizeEstimate() across serial and parallel group-by factories.
        withQueryEngine(QueryEngine.LEGACY, () -> assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (" +
                    "SELECT timestamp_sequence('2024-01-01', 600_000_000L) ts, " +
                    "(x % 3)::SYMBOL sym, x v FROM long_sequence(100)" +
                    ") TIMESTAMP(ts) PARTITION BY DAY");
            final String query = "SELECT timestamp_floor('1h', ts) ts, sym, sum(v) s FROM t GROUP BY timestamp_floor('1h', ts), ROLLUP(sym)";
            for (boolean parallel : new boolean[]{false, true}) {
                sqlExecutionContext.setParallelGroupByEnabled(parallel);
                try (RecordCursorFactory factory = select(query);
                     RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    // Grouping sets factories project directly without an outer VirtualRecordCursorFactory, so getCursor()
                    // stays lazy before build for both serial and parallel execution.
                    Assert.assertEquals("parallel=" + parallel + " before build must not scan", -1, cursor.sizeEstimate());
                    if (parallel) {
                        // toTop() builds the async maps; sizeEstimate() must report the sum of all grouping sets, not just set 0.
                        cursor.toTop();
                    }
                    final long preIterEstimate = cursor.sizeEstimate();
                    long rows = 0;
                    while (cursor.hasNext()) {
                        rows++;
                    }
                    Assert.assertTrue(rows > 0);
                    if (parallel) {
                        Assert.assertEquals("parallel=true after toTop sizeEstimate must cover all sets", rows, preIterEstimate);
                    }
                    Assert.assertEquals("parallel=" + parallel + " after build sizeEstimate", rows, cursor.sizeEstimate());
                    Assert.assertEquals("parallel=" + parallel + " after build size", rows, cursor.size());
                    cursor.toTop();
                    Assert.assertEquals("parallel=" + parallel + " after toTop sizeEstimate", rows, cursor.sizeEstimate());
                }
            }
        }));
    }

    @Test
    public void testPresizeFallsBackOnUpperBoundOomAndUnderreportedSize() throws Exception {
        // 100 rows * (8B header + 24B row) = 3_200B fits in one 4_096B RecordChain page, so after
        // row 0 every increase in tracker.getUsed() comes from entryMem reallocations (16B/entry).
        final long valuePageSize = 4096;
        final long entrySize = 16;
        setProperty(PropertyKey.CAIRO_SQL_SORT_VALUE_PAGE_SIZE, (int) valuePageSize);

        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (key LONG, payload LONG, ts TIMESTAMP) " +
                    "TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t " +
                    "SELECT cast(100 - x AS LONG), x, " +
                    "       timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000) " +
                    "FROM long_sequence(100)");

            final BytecodeAssembler asm = new BytecodeAssembler();
            final EntityColumnFilter ecf = new EntityColumnFilter();
            final ListColumnFilter sortFilter = new ListColumnFilter();
            sortFilter.add(1);

            try (TableReader reader = newOffPoolReader(configuration, "t")) {
                ecf.of(reader.getMetadata().getColumnCount());
                final RecordSink sink = RecordSinkFactory.getInstance(
                        configuration, asm, reader.getMetadata(), ecf);
                final long limitBytes = 64 * 1024;

                // 1. Cheap cursor under-reporting size()=10 presizes 10 entries (160B) and doubles
                //    4 times (160 -> 320 -> 640 -> 1_280 -> 2_560B) to hold 100 rows.
                try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(limitBytes)) {
                    final SqlExecutionContextImpl boundedCtx = new SqlExecutionContextImpl(engine, 1);
                    boundedCtx.with(sqlExecutionContext.getSecurityContext(), null, null, -1, null);
                    boundedCtx.setMemoryTracker(tracker);

                    try (
                            ObservingCursor base = new ObservingCursor(tracker, true, 10, -1, -1);
                            EncodedSortRecordCursorFactory factory = new EncodedSortRecordCursorFactory(
                                    configuration,
                                    reader.getMetadata(),
                                    new SingleCursorFactory(reader.getMetadata(), base.of(reader)),
                                    sink,
                                    sortFilter,
                                    configuration.getSqlSortValueMaxBytes()
                            )
                    ) {
                        try (RecordCursor sortCursor = factory.getCursor(boundedCtx)) {
                            assertSortedRows(sortCursor, 100);
                            Assert.assertEquals(10 * entrySize, base.usedAfterPresize);
                            Assert.assertEquals(4, base.entryGrowthsAfterRow0);
                            Assert.assertEquals(160 * entrySize + valuePageSize, tracker.getUsed());
                        }
                        Assert.assertEquals(0, tracker.getUsed());
                    }
                }

                // 2. Non-cheap cursor whose sizeUpperBound()=500 fits under the 64 KiB limit
                //    presizes 500 entries (8_000B), skips sizeEstimate(), and performs zero reallocs.
                try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(limitBytes)) {
                    final SqlExecutionContextImpl boundedCtx = new SqlExecutionContextImpl(engine, 1);
                    boundedCtx.with(sqlExecutionContext.getSecurityContext(), null, null, -1, null);
                    boundedCtx.setMemoryTracker(tracker);

                    try (
                            ObservingCursor base = new ObservingCursor(tracker, false, -1, 80, 500);
                            EncodedSortRecordCursorFactory factory = new EncodedSortRecordCursorFactory(
                                    configuration,
                                    reader.getMetadata(),
                                    new SingleCursorFactory(reader.getMetadata(), base.of(reader)),
                                    sink,
                                    sortFilter,
                                    configuration.getSqlSortValueMaxBytes()
                            )
                    ) {
                        try (RecordCursor sortCursor = factory.getCursor(boundedCtx)) {
                            assertSortedRows(sortCursor, 100);
                            Assert.assertEquals(500 * entrySize, base.usedAfterPresize);
                            Assert.assertEquals(0, base.sizeEstimateCalls);
                            Assert.assertEquals(0, base.entryGrowthsAfterRow0);
                            Assert.assertEquals(500 * entrySize + valuePageSize, tracker.getUsed());
                        }
                        Assert.assertEquals(0, tracker.getUsed());
                    }
                }

                // 3. Non-cheap cursor whose sizeUpperBound()=10_000 (160_000B > 64 KiB) OOMs falls
                //    back to sizeEstimate()=80 (1_280B), then doubles once (1_280 -> 2_560B) at row 81.
                try (LimitedMemoryTracker tracker = new LimitedMemoryTracker(limitBytes)) {
                    final SqlExecutionContextImpl boundedCtx = new SqlExecutionContextImpl(engine, 1);
                    boundedCtx.with(sqlExecutionContext.getSecurityContext(), null, null, -1, null);
                    boundedCtx.setMemoryTracker(tracker);

                    try (
                            ObservingCursor base = new ObservingCursor(tracker, false, -1, 80, 10_000);
                            EncodedSortRecordCursorFactory factory = new EncodedSortRecordCursorFactory(
                                    configuration,
                                    reader.getMetadata(),
                                    new SingleCursorFactory(reader.getMetadata(), base.of(reader)),
                                    sink,
                                    sortFilter,
                                    configuration.getSqlSortValueMaxBytes()
                            )
                    ) {
                        try (RecordCursor sortCursor = factory.getCursor(boundedCtx)) {
                            assertSortedRows(sortCursor, 100);
                            Assert.assertEquals(1, base.sizeEstimateCalls);
                            Assert.assertEquals(80 * entrySize, base.usedAfterPresize);
                            Assert.assertEquals(1, base.entryGrowthsAfterRow0);
                            Assert.assertEquals(160 * entrySize + valuePageSize, tracker.getUsed());
                        }
                        Assert.assertEquals(0, tracker.getUsed());
                    }
                }
            }
        });
    }

    private static void assertSortedRows(RecordCursor sortCursor, int expectedRows) {
        final Record record = sortCursor.getRecord();
        long lastKey = Long.MIN_VALUE;
        int rows = 0;
        while (sortCursor.hasNext()) {
            final long key = record.getLong(0);
            Assert.assertTrue(key > lastKey);
            lastKey = key;
            rows++;
        }
        Assert.assertEquals(expectedRows, rows);
    }

    private static final class ObservingCursor extends TestTableReaderRecordCursor {
        private final boolean isCheap;
        private final long reportedEstimate;
        private final long reportedSize;
        private final long reportedUpperBound;
        private final LimitedMemoryTracker tracker;
        private int entryGrowthsAfterRow0;
        private int hasNextCalls;
        private long prevUsed;
        private int sizeEstimateCalls;
        private long usedAfterPresize = -1;

        ObservingCursor(
                LimitedMemoryTracker tracker,
                boolean isCheap,
                long reportedSize,
                long reportedEstimate,
                long reportedUpperBound
        ) {
            this.tracker = tracker;
            this.isCheap = isCheap;
            this.reportedSize = reportedSize;
            this.reportedEstimate = reportedEstimate;
            this.reportedUpperBound = reportedUpperBound;
        }

        @Override
        public boolean hasNext() {
            final long used = tracker.getUsed();
            if (hasNextCalls == 0) {
                usedAfterPresize = used;
            } else if (hasNextCalls == 1) {
                prevUsed = used;
            } else if (used != prevUsed) {
                entryGrowthsAfterRow0++;
                prevUsed = used;
            }
            hasNextCalls++;
            return super.hasNext();
        }

        @Override
        public boolean isSizeCheap() {
            return isCheap;
        }

        @Override
        public long size() {
            return reportedSize;
        }

        @Override
        public long sizeEstimate() {
            sizeEstimateCalls++;
            return reportedEstimate;
        }

        @Override
        public long sizeUpperBound() {
            return reportedUpperBound;
        }
    }

    private static final class SingleCursorFactory extends AbstractRecordCursorFactory {
        private final RecordCursor cursor;

        SingleCursorFactory(RecordMetadata metadata, RecordCursor cursor) {
            super(metadata);
            this.cursor = cursor;
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) {
            cursor.toTop();
            return cursor;
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return true;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.type("test");
        }
    }
}
