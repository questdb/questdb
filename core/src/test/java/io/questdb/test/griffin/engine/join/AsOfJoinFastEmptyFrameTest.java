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

package io.questdb.test.griffin.engine.join;

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.TimeFrame;
import io.questdb.cairo.sql.TimeFrameCursor;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.BooleanFunction;
import io.questdb.griffin.engine.join.AbstractAsOfJoinFastRecordCursor;
import io.questdb.griffin.engine.join.FilteredAsOfJoinNoKeyFastRecordCursorFactory;
import io.questdb.std.Numbers;
import io.questdb.std.Rows;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.CountingSqlExecutionCircuitBreaker;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

public class AsOfJoinFastEmptyFrameTest extends AbstractCairoTest {

    @Test
    public void testAllEmptyFramesReturnNoMatch() {
        List<FrameData> frames = List.of(
                emptyFrame(100, 200),
                emptyFrame(100, 200),
                emptyFrame(200, 300)
        );
        try (
                TestAsOfCursor cursor = new TestAsOfCursor(ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_MICRO);
                MockMasterCursor master = new MockMasterCursor(new long[]{150, 250});
                MockTimeFrameCursor slave = new MockTimeFrameCursor(frames)
        ) {
            cursor.of(master, slave, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
            Assert.assertTrue(cursor.hasNext());
            Assert.assertEquals(Numbers.LONG_NULL, cursor.getRecord().getTimestamp(1));
            Assert.assertTrue(cursor.hasNext());
            Assert.assertEquals(Numbers.LONG_NULL, cursor.getRecord().getTimestamp(1));
            Assert.assertFalse(cursor.hasNext());
        }
    }

    @Test
    public void testCircuitBreakerCancelsDuringFrameScan() {
        List<FrameData> frames = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            frames.add(emptyFrame(100, 200));
        }
        frames.add(frame(new long[]{150}, 100, 200));

        AtomicBoolean cancelled = new AtomicBoolean(false);
        SqlExecutionCircuitBreaker cb = new CountingSqlExecutionCircuitBreaker(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER) {
            @Override
            public void statefulThrowExceptionIfTripped() {
                if (cancelled.get()) {
                    throw CairoException.queryCancelled();
                }
            }

            @Override
            public void statefulThrowExceptionIfTrippedTimeThrottled() {
                if (cancelled.get()) {
                    throw CairoException.queryCancelled();
                }
            }
        };

        try (
                TestAsOfCursor cursor = new TestAsOfCursor(ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_MICRO);
                MockMasterCursor master = new MockMasterCursor(new long[]{150});
                MockTimeFrameCursor slave = new MockTimeFrameCursor(frames, () -> cancelled.set(true))
        ) {
            cursor.of(master, slave, cb);
            try {
                cursor.hasNext();
                Assert.fail("Expected cancellation exception");
            } catch (CairoException e) {
                Assert.assertTrue(e.isCancellation());
            }
            // Cancelled on first open, so the scan must stop well before opening all 11 frames.
            Assert.assertEquals(1, slave.openCalls);
        }
    }

    @Test
    public void testEmptyLeadingFrameFallsBackToPreviousPartitionAndKeepsSeekOnMiss() {
        // Partition 0: [100, 200) has row 120.
        // Partition 1: [200, 300) has empty frame 1 and frame 2 starting at 260 (> master 250).
        // First master row (50) misses before partition 0; second master row (250) must still use
        // seekEstimate and fall back across empty frame 1 to partition 0's row 120.
        List<FrameData> frames = List.of(
                frame(new long[]{120}, 100, 200),
                emptyFrame(200, 300),
                frame(new long[]{260, 270}, 200, 300)
        );
        try (
                TestAsOfCursor cursor = new TestAsOfCursor(ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_MICRO);
                MockMasterCursor master = new MockMasterCursor(new long[]{50, 250, 265});
                MockTimeFrameCursor slave = new MockTimeFrameCursor(frames)
        ) {
            cursor.of(master, slave, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);

            Assert.assertTrue(cursor.hasNext());
            Assert.assertEquals(Numbers.LONG_NULL, cursor.getRecord().getTimestamp(1));
            Assert.assertEquals(1, slave.seekCalls);

            Assert.assertTrue(cursor.hasNext());
            Assert.assertEquals(120, cursor.getRecord().getTimestamp(1));
            // Second lookup still used seekEstimate because slaveFrameIndex remained -1 after the miss.
            Assert.assertEquals(2, slave.seekCalls);

            Assert.assertTrue(cursor.hasNext());
            Assert.assertEquals(260, cursor.getRecord().getTimestamp(1));
            Assert.assertFalse(cursor.hasNext());
        }
    }

    @Test
    public void testEmptyLeadingFrameInTargetPartitionDoesNotLoop() {
        // Frame 0 decodes to 0 rows, frame 1 has surviving rows, both share partition [100, 200).
        List<FrameData> frames = List.of(
                emptyFrame(100, 200),
                frame(new long[]{110, 150}, 100, 200)
        );
        try (
                TestAsOfCursor cursor = new TestAsOfCursor(ColumnType.TIMESTAMP_MICRO, ColumnType.TIMESTAMP_MICRO);
                MockMasterCursor master = new MockMasterCursor(new long[]{120, 160});
                MockTimeFrameCursor slave = new MockTimeFrameCursor(frames)
        ) {
            cursor.of(master, slave, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);

            Assert.assertTrue(cursor.hasNext());
            Assert.assertEquals(110, cursor.getRecord().getTimestamp(1));
            Assert.assertEquals(1, slave.seekCalls);

            Assert.assertTrue(cursor.hasNext());
            Assert.assertEquals(150, cursor.getRecord().getTimestamp(1));
            Assert.assertEquals(1, slave.seekCalls);

            Assert.assertFalse(cursor.hasNext());
        }
    }

    @Test
    public void testFilteredSearchReusesGapAcrossEmptyFrame() throws Exception {
        // The first master row records the gap from row 100 to row 250, across empty frame 1; the second
        // master row and the second pass find row 100 through that gap.
        assertFilteredAsOf(
                List.of(
                        frame(new long[]{100}, 100, 200),
                        emptyFrame(200, 300),
                        frame(new long[]{250, 255}, 200, 300)
                ),
                new long[]{252, 260},
                Numbers.LONG_NULL,
                new long[]{100, 100}
        );
    }

    @Test
    public void testFilteredSearchSkipsEmptyFramesToEarlierMatch() throws Exception {
        // The filter rejects row 250, the row the unfiltered search finds, so the search moves back past
        // empty frames 1 and 2 to row 100.
        assertFilteredAsOf(
                List.of(
                        frame(new long[]{100}, 100, 200),
                        emptyFrame(200, 300),
                        emptyFrame(200, 300),
                        frame(new long[]{250}, 200, 300)
                ),
                new long[]{260},
                Numbers.LONG_NULL,
                new long[]{100}
        );
    }

    @Test
    public void testFilteredSearchStopsAtToleranceAfterEmptyFrame() throws Exception {
        // Past empty frame 1 the search reaches row 100, which lies before 260 - 100.
        assertFilteredAsOf(
                List.of(
                        frame(new long[]{100}, 100, 200),
                        emptyFrame(200, 300),
                        frame(new long[]{250}, 200, 300)
                ),
                new long[]{260},
                100,
                new long[]{Numbers.LONG_NULL}
        );
    }

    @Test
    public void testMaxValueMasterNanosWithUnboundedMicrosSlaveDoesNotLoop() {
        // PARTITION BY NONE / lead frames use estimateHi = Long.MAX_VALUE.
        // With master nanos = Long.MAX_VALUE and slave micros (scale = 1000),
        // masterTimestamp < scaleTimestamp(estimateHi, 1000) is false (Long.MAX_VALUE < Long.MAX_VALUE).
        List<FrameData> frames = List.of(
                frame(new long[]{10, 20}, 0, Long.MAX_VALUE)
        );
        try (
                TestAsOfCursor cursor = new TestAsOfCursor(ColumnType.TIMESTAMP_NANO, ColumnType.TIMESTAMP_MICRO);
                MockMasterCursor master = new MockMasterCursor(new long[]{Long.MAX_VALUE});
                MockTimeFrameCursor slave = new MockTimeFrameCursor(frames)
        ) {
            cursor.of(master, slave, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);

            Assert.assertTrue(cursor.hasNext());
            Assert.assertEquals(20, cursor.getRecord().getTimestamp(1));
            Assert.assertEquals(1, slave.seekCalls);
            Assert.assertFalse(cursor.hasNext());
        }
    }

    private static FrameData emptyFrame(long estimateLo, long estimateHi) {
        return new FrameData(new long[0], estimateLo, estimateHi, estimateLo, estimateHi);
    }

    private static FrameData frame(long[] timestamps, long estimateLo, long estimateHi) {
        return new FrameData(timestamps, estimateLo, estimateHi, timestamps[0], timestamps[timestamps.length - 1] + 1);
    }

    private static GenericRecordMetadata timestampMetadata(String... names) {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        for (String name : names) {
            metadata.add(new TableColumnMetadata(name, ColumnType.TIMESTAMP));
        }
        metadata.setTimestampIndex(0);
        return metadata;
    }

    // Joins the master timestamps to the slave rows before 200, and checks the slave timestamp of each row
    // in two passes over the cursor.
    private void assertFilteredAsOf(
            List<FrameData> frames,
            long[] masterTimestamps,
            long toleranceInterval,
            long[] expectedSlaveTimestamps
    ) throws Exception {
        assertMemoryLeak(() -> {
            try (
                    FilteredAsOfJoinNoKeyFastRecordCursorFactory factory = new FilteredAsOfJoinNoKeyFastRecordCursorFactory(
                            configuration,
                            timestampMetadata("ts", "ts1"),
                            new MockMasterFactory(masterTimestamps),
                            new MockSlaveFactory(frames),
                            new TimestampBeforeFilter(200),
                            1,
                            TestAsOfCursor.NULL_RECORD,
                            null,
                            0,
                            toleranceInterval
                    );
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                for (int pass = 0; pass < 2; pass++) {
                    for (long expected : expectedSlaveTimestamps) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(expected, cursor.getRecord().getTimestamp(1));
                    }
                    Assert.assertFalse(cursor.hasNext());
                    cursor.toTop();
                }
            }
        });
    }

    private record FrameData(long[] timestamps, long estimateLo, long estimateHi, long actualLo, long actualHi) {
    }

    private static final class MockMasterCursor implements RecordCursor {
        private final long[] timestamps;
        private int index = -1;
        private final Record record = new Record() {
            @Override
            public long getTimestamp(int col) {
                return timestamps[index];
            }
        };

        MockMasterCursor(long[] timestamps) {
            this.timestamps = timestamps;
        }

        @Override
        public void close() {
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public Record getRecordB() {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean hasNext() {
            return ++index < timestamps.length;
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public void recordAt(Record record, long atRowId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long size() {
            return timestamps.length;
        }

        @Override
        public void toTop() {
            index = -1;
        }
    }

    private static final class MockMasterFactory extends AbstractRecordCursorFactory {
        private final MockMasterCursor cursor;

        MockMasterFactory(long[] timestamps) {
            super(timestampMetadata("ts"));
            this.cursor = new MockMasterCursor(timestamps);
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) {
            cursor.toTop();
            return cursor;
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.type("mock master");
        }
    }

    private static final class MockSlaveFactory extends AbstractRecordCursorFactory {
        private final List<FrameData> frames;

        MockSlaveFactory(List<FrameData> frames) {
            super(timestampMetadata("ts1"));
            this.frames = frames;
        }

        @Override
        public TimeFrameCursor getTimeFrameCursor(SqlExecutionContext executionContext) {
            return new MockTimeFrameCursor(frames);
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return true;
        }

        @Override
        public boolean supportsTimeFrameCursor() {
            return true;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.type("mock slave");
        }
    }

    private static final class MockSlaveRecord implements Record {
        private final List<FrameData> frames;
        private int frameIndex = -1;
        private int rowIndex = -1;

        MockSlaveRecord(List<FrameData> frames) {
            this.frames = frames;
        }

        @Override
        public long getRowId() {
            return Rows.toRowID(frameIndex, rowIndex);
        }

        @Override
        public long getTimestamp(int col) {
            return frames.get(frameIndex).timestamps[rowIndex];
        }

        void position(int frameIndex, int rowIndex) {
            this.frameIndex = frameIndex;
            this.rowIndex = rowIndex;
        }
    }

    private static final class MockTimeFrameCursor implements TimeFrameCursor {
        private final List<FrameData> frames;
        private final Runnable onOpen;
        private final MockSlaveRecord recA;
        private final MockSlaveRecord recB;
        private final TimeFrame timeFrame = new TimeFrame();
        int openCalls;
        int seekCalls;
        private int currentFrame = -1;

        MockTimeFrameCursor(List<FrameData> frames) {
            this(frames, null);
        }

        MockTimeFrameCursor(List<FrameData> frames, Runnable onOpen) {
            this.frames = frames;
            this.onOpen = onOpen;
            this.recA = new MockSlaveRecord(frames);
            this.recB = new MockSlaveRecord(frames);
            toTop();
        }

        @Override
        public void close() {
        }

        @Override
        public Record getRecord() {
            return recA;
        }

        @Override
        public Record getRecordB() {
            return recB;
        }

        @Override
        public StaticSymbolTable getSymbolTable(int columnIndex) {
            return null;
        }

        @Override
        public TimeFrame getTimeFrame() {
            return timeFrame;
        }

        @Override
        public int getTimestampIndex() {
            return 0;
        }

        @Override
        public void jumpTo(int frameIndex) {
            currentFrame = frameIndex;
            loadEstimate(frameIndex);
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return null;
        }

        @Override
        public boolean next() {
            int nextIndex = timeFrame.getFrameIndex() + 1;
            if (nextIndex < frames.size()) {
                currentFrame = nextIndex;
                loadEstimate(nextIndex);
                return true;
            }
            timeFrame.ofEstimate(frames.size(), Long.MIN_VALUE, Long.MIN_VALUE);
            currentFrame = -1;
            return false;
        }

        @Override
        public long open() {
            openCalls++;
            if (onOpen != null) {
                onOpen.run();
            }
            if (currentFrame < 0 || currentFrame >= frames.size()) {
                return 0;
            }
            FrameData data = frames.get(currentFrame);
            timeFrame.ofOpen(data.actualLo, data.actualHi, 0, data.timestamps.length);
            return data.timestamps.length;
        }

        @Override
        public boolean prev() {
            int prevIndex = timeFrame.getFrameIndex() - 1;
            if (prevIndex >= 0) {
                currentFrame = prevIndex;
                loadEstimate(prevIndex);
                return true;
            }
            timeFrame.ofEstimate(-1, Long.MIN_VALUE, Long.MIN_VALUE);
            currentFrame = -1;
            return false;
        }

        @Override
        public void recordAt(Record record, long rowId) {
            recordAt(record, Rows.toPartitionIndex(rowId), Rows.toLocalRowID(rowId));
        }

        @Override
        public void recordAt(Record record, int frameIndex, long rowIndex) {
            currentFrame = frameIndex;
            FrameData data = frames.get(frameIndex);
            timeFrame.ofEstimate(frameIndex, data.estimateLo, data.estimateHi);
            timeFrame.ofOpen(data.actualLo, data.actualHi, 0, data.timestamps.length);
            ((MockSlaveRecord) record).position(frameIndex, (int) rowIndex);
        }

        @Override
        public void recordAtRowIndex(Record record, long rowIndex) {
            ((MockSlaveRecord) record).position(currentFrame, (int) rowIndex);
        }

        @Override
        public void seekEstimate(long timestamp) {
            seekCalls++;
            int lo = 0, hi = frames.size() - 1, result = -1;
            while (lo <= hi) {
                int mid = (lo + hi) >>> 1;
                if (frames.get(mid).estimateHi <= timestamp) {
                    result = mid;
                    lo = mid + 1;
                } else {
                    hi = mid - 1;
                }
            }
            if (result >= 0) {
                currentFrame = result;
                loadEstimate(result);
            } else {
                currentFrame = -1;
                timeFrame.ofEstimate(-1, Long.MIN_VALUE, Long.MIN_VALUE);
            }
        }

        @Override
        public void toTop() {
            timeFrame.clear();
            currentFrame = -1;
        }

        private void loadEstimate(int frameIndex) {
            FrameData data = frames.get(frameIndex);
            timeFrame.ofEstimate(frameIndex, data.estimateLo, data.estimateHi);
        }
    }

    private static final class TimestampBeforeFilter extends BooleanFunction {
        private final long limit;

        TimestampBeforeFilter(long limit) {
            this.limit = limit;
        }

        @Override
        public boolean getBool(Record rec) {
            return rec.getTimestamp(0) < limit;
        }
    }

    private static final class TestAsOfCursor extends AbstractAsOfJoinFastRecordCursor {
        private static final Record NULL_RECORD = new Record() {
            @Override
            public long getTimestamp(int col) {
                return Numbers.LONG_NULL;
            }
        };

        TestAsOfCursor(int masterTimestampType, int slaveTimestampType) {
            super(1, NULL_RECORD, 0, masterTimestampType, 0, slaveTimestampType, 4);
        }

        @Override
        public boolean hasNext() {
            if (!masterCursor.hasNext()) {
                return false;
            }
            long masterTimestamp = scaleTimestamp(masterRecord.getTimestamp(masterTimestampIndex), masterTimestampScale);
            if (masterTimestamp >= lookaheadTimestamp) {
                nextSlave(masterTimestamp);
            }
            return true;
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }
    }
}
