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

package io.questdb.griffin.engine.join;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;

import static io.questdb.griffin.engine.join.AbstractAsOfJoinFastRecordCursor.nullSlaveTimestamp;
import static io.questdb.griffin.engine.join.AbstractAsOfJoinFastRecordCursor.scaleTimestamp;

public class LtJoinNoKeyRecordCursorFactory extends AbstractJoinRecordCursorFactory {
    private final LtJoinNoKeyJoinRecordCursor cursor;

    public LtJoinNoKeyRecordCursorFactory(
            RecordMetadata metadata,
            RecordCursorFactory masterFactory,
            RecordCursorFactory slaveFactory,
            int columnSplit,
            long toleranceInterval
    ) {
        super(metadata, null, masterFactory, slaveFactory);
        try {
            this.cursor = new LtJoinNoKeyJoinRecordCursor(
                    columnSplit,
                    NullRecordFactory.getInstance(slaveFactory.getMetadata()),
                    masterFactory.getMetadata().getTimestampIndex(),
                    slaveFactory.getMetadata().getTimestampIndex(),
                    masterFactory.getMetadata().getTimestampType(),
                    slaveFactory.getMetadata().getTimestampType(),
                    toleranceInterval
            );
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
        }
    }

    @Override
    public boolean followedOrderByAdvice() {
        return masterFactory.followedOrderByAdvice();
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        RecordCursor masterCursor = masterFactory.getCursor(executionContext);
        RecordCursor slaveCursor = null;
        try {
            slaveCursor = slaveFactory.getCursor(executionContext);
            slaveCursor.setParquetDecodeHint(ParquetDecodeHint.MONOTONIC);
            cursor.of(masterCursor, slaveCursor, executionContext.getCircuitBreaker());
            return cursor;
        } catch (Throwable e) {
            Misc.free(slaveCursor);
            Misc.free(masterCursor);
            throw e;
        }
    }

    @Override
    public int getScanDirection() {
        return masterFactory.getScanDirection();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Lt Join");
        sink.child(masterFactory);
        sink.child(slaveFactory);
    }

    @Override
    protected void _close() {
        final Throwable failure = closeJoinOwnersBestEffort();
        CairoException.rethrowCleanupFailure(failure);
    }

    private static class LtJoinNoKeyJoinRecordCursor extends AbstractJoinCursor {
        private final int masterTimestampIndex;
        private final long masterTimestampScale;
        private final OuterJoinRecord record;
        private final int slaveTimestampIndex;
        private final long slaveTimestampScale;
        private final long toleranceInterval;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private long latestSlaveRowID = Long.MIN_VALUE;
        private Record masterRecord;
        private long slaveATimestamp = Long.MIN_VALUE;
        private long slaveBTimestamp = Long.MIN_VALUE;
        private Record slaveRecA;  // used for internal navigation
        private Record slaveRecB; // used by OuterJoinRecord

        public LtJoinNoKeyJoinRecordCursor(
                int columnSplit,
                Record nullRecord,
                int masterTimestampIndex,
                int slaveTimestampIndex,
                int masterTimestampType,
                int slaveTimestampType,
                long toleranceInterval
        ) {
            super(columnSplit);
            this.record = new OuterJoinRecord(columnSplit, nullRecord);
            this.masterTimestampIndex = masterTimestampIndex;
            this.slaveTimestampIndex = slaveTimestampIndex;
            this.toleranceInterval = toleranceInterval;
            if (masterTimestampType == slaveTimestampType) {
                masterTimestampScale = slaveTimestampScale = 1L;
            } else {
                masterTimestampScale = ColumnType.getTimestampDriver(masterTimestampType).toNanosScale();
                slaveTimestampScale = ColumnType.getTimestampDriver(slaveTimestampType).toNanosScale();
            }
        }

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
            masterCursor.calculateSize(circuitBreaker, counter);
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        protected boolean isSlaveNullExtended() {
            return true;
        }

        @Override
        public boolean hasNext() {
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            if (masterCursor.hasNext()) {
                // great, we have a record no matter what
                final long masterTimestamp = scaleTimestamp(masterRecord.getTimestamp(masterTimestampIndex), masterTimestampScale);
                if (masterTimestamp <= slaveATimestamp) {
                    adjustForTolerance(masterTimestamp);
                    return true;
                }
                nextSlave(masterTimestamp);
                return true;
            }
            return false;
        }

        @Override
        public boolean isSizeCheap() {
            return masterCursor == null || masterCursor.isSizeCheap();
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public long size() {
            return masterCursor.size();
        }

        @Override
        public long sizeEstimate() {
            return masterCursor != null ? masterCursor.sizeEstimate() : -1;
        }

        @Override
        public long sizeUpperBound() {
            return masterCursor != null ? masterCursor.sizeUpperBound() : -1;
        }

        @Override
        public void toTop() {
            slaveATimestamp = Long.MIN_VALUE;
            slaveBTimestamp = Long.MIN_VALUE;
            latestSlaveRowID = Long.MIN_VALUE;
            record.hasSlave(false);
            masterCursor.toTop();
            slaveCursor.toTop();
        }

        private void adjustForTolerance(long masterTimestamp) {
            if (toleranceInterval == Numbers.LONG_NULL || !record.hasSlave()) {
                return;
            }
            record.hasSlave(slaveBTimestamp >= masterTimestamp - toleranceInterval);
        }

        private boolean isFirstSlaveRowLater(long masterTimestamp) {
            slaveATimestamp = scaleTimestamp(slaveRecA.getTimestamp(slaveTimestampIndex), slaveTimestampScale);
            if (slaveATimestamp == Numbers.LONG_NULL) {
                throw nullSlaveTimestamp();
            }
            latestSlaveRowID = slaveRecA.getRowId();
            return slaveATimestamp >= masterTimestamp;
        }

        private void nextSlave(long masterTimestamp) {
            while (true) {
                boolean slaveHasNext = slaveCursor.hasNext();
                if (latestSlaveRowID != Long.MIN_VALUE) {
                    record.hasSlave(true);
                    slaveCursor.recordAt(slaveRecB, latestSlaveRowID);
                } else if (slaveHasNext) {
                    if (isFirstSlaveRowLater(masterTimestamp)) {
                        break;
                    }
                    continue;
                }
                if (slaveHasNext) {
                    slaveATimestamp = scaleTimestamp(slaveRecA.getTimestamp(slaveTimestampIndex), slaveTimestampScale);
                    latestSlaveRowID = slaveRecA.getRowId();
                    if (slaveATimestamp >= masterTimestamp) {
                        break;
                    }
                } else {
                    slaveATimestamp = Long.MAX_VALUE;
                    break;
                }
            }
            if (record.hasSlave()) {
                slaveBTimestamp = scaleTimestamp(slaveRecB.getTimestamp(slaveTimestampIndex), slaveTimestampScale);
                long minSlaveTimestamp = toleranceInterval == Numbers.LONG_NULL ? Long.MIN_VALUE : masterTimestamp - toleranceInterval;
                record.hasSlave(slaveBTimestamp >= minSlaveTimestamp);
            }
            assert !record.hasSlave() || slaveBTimestamp < masterTimestamp;
        }

        private void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionCircuitBreaker circuitBreaker) {
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
            this.circuitBreaker = circuitBreaker;
            slaveATimestamp = Long.MIN_VALUE;
            slaveBTimestamp = Long.MIN_VALUE;
            latestSlaveRowID = Long.MIN_VALUE;
            masterRecord = masterCursor.getRecord();
            slaveRecA = slaveCursor.getRecord();
            slaveRecB = slaveCursor.getRecordB();
            record.of(masterRecord, slaveRecB);
            record.hasSlave(false);
        }
    }
}
