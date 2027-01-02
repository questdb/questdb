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
import io.questdb.cairo.TableToken;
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

// This exec plan is filter-less Nested Loop
public class CrossJoinRecordCursorFactory extends AbstractJoinRecordCursorFactory {
    private final CrossJoinRecordCursor cursor;

    public CrossJoinRecordCursorFactory(
            RecordMetadata metadata,
            RecordCursorFactory masterFactory,
            RecordCursorFactory slaveFactory,
            int columnSplit
    ) {
        super(metadata, null, masterFactory, slaveFactory);
        try {
            this.cursor = new CrossJoinRecordCursor(columnSplit);
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
        }
    }

    public static long reportedSize(long left, long right) {
        if (left < 0 || right < 0) {
            return -1;
        }
        return CrossJoinRecordCursor.multiplySaturating(left, right);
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
            slaveCursor.setParquetDecodeHint(ParquetDecodeHint.SCATTERED);
            cursor.of(masterCursor, slaveCursor, executionContext.getCircuitBreaker());
            return cursor;
        } catch (Throwable ex) {
            Misc.free(masterCursor);
            Misc.free(slaveCursor);
            throw ex;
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
    public boolean supportsUpdateRowId(TableToken tableToken) {
        return masterFactory.supportsUpdateRowId(tableToken);
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Cross Join");
        sink.child(masterFactory);
        sink.child(slaveFactory);
    }

    @Override
    protected void _close() {
        final Throwable failure = closeJoinOwnersBestEffort();
        CairoException.rethrowCleanupFailure(failure);
    }

    private static class CrossJoinRecordCursor extends AbstractJoinCursor {
        private final JoinRecord record;
        private final RecordCursor.Counter tmpCounter;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private boolean isMasterHasNextPending;
        private boolean isMasterSizeCalculated;
        private boolean isSlaveEmpty;
        private boolean isSlavePartialSizeCalculated;
        private boolean isSlaveReset;
        private boolean isSlaveSizeCalculated;
        private boolean masterHasNext;
        private long masterSize;
        private long slavePartialSize;
        // The slave rows the cursor returned or skipped for the current master row.
        private long slaveRowsRead;
        private long slaveSize;

        public CrossJoinRecordCursor(int columnSplit) {
            super(columnSplit);
            this.record = new JoinRecord(columnSplit);
            tmpCounter = new Counter();
        }

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, RecordCursor.Counter counter) {
            if (isKnownEmpty() || !isMasterHasNextPending && !masterHasNext) {
                return;
            }

            if (!isSlavePartialSizeCalculated) {
                slaveCursor.calculateSize(circuitBreaker, tmpCounter);
                slavePartialSize = tmpCounter.get();
                isSlavePartialSizeCalculated = true;
                tmpCounter.clear();
            }
            if (!isSlaveSizeCalculated) {
                // The slave stands at its top on a master-row boundary, and past the rows it returned for the current
                // master row otherwise, so the slave rows left give its size without a second pass over the slave.
                slaveSize = isMasterHasNextPending ? slavePartialSize : slaveRowsRead + slavePartialSize;
                isSlaveSizeCalculated = true;
            }
            if (isMasterHasNextPending && slavePartialSize == 0) {
                return;
            }
            if (!isMasterSizeCalculated) {
                masterCursor.calculateSize(circuitBreaker, tmpCounter);
                masterSize = tmpCounter.get();
                isMasterSizeCalculated = true;
                tmpCounter.clear();
            }

            if (masterSize == 0) {
                if (!isMasterHasNextPending) {
                    addSaturating(counter, slavePartialSize);
                }
            } else {
                long size = multiplySaturating(masterSize, slaveSize);
                if (!isMasterHasNextPending) {
                    size = size > Long.MAX_VALUE - slavePartialSize ? Long.MAX_VALUE : size + slavePartialSize; // slave cursor was in the middle of the data set
                }
                addSaturating(counter, size);
            }
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public boolean hasNext() {
            while (true) {
                if (isMasterHasNextPending) {
                    masterHasNext = !isSlaveEmpty && masterCursor.hasNext();
                    isMasterHasNextPending = false;
                    slaveRowsRead = 0;
                }

                if (!masterHasNext) {
                    return false;
                }

                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                if (slaveCursor.hasNext()) {
                    slaveRowsRead++;
                    return true;
                }

                slaveCursor.toTop();
                isMasterHasNextPending = true;
            }
        }

        @Override
        public boolean isKnownEmpty() {
            return isSlaveEmpty || masterCursor.isKnownEmpty();
        }

        @Override
        public boolean isSizeCheap() {
            return (masterCursor == null || masterCursor.isSizeCheap())
                    && (slaveCursor == null || slaveCursor.isSizeCheap());
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public long remainingMasterRowCount() {
            // A slave whose size costs a pass over its rows, as a hash join's does, leaves the count to the rows.
            final long slaveRowCount = isSlaveSizeCalculated ? slaveSize : slaveCursor.isSizeCheap() ? slaveCursor.size() : -1;
            final long masterRowsLeft = masterCursor.remainingMasterRowCount();
            if (isMasterHasNextPending
                    || !masterHasNext
                    || slaveRowCount < 0
                    || slaveRowCount == Long.MAX_VALUE
                    || masterRowsLeft < 0) {
                return -1;
            }
            final long slaveLeft = slaveRowCount - slaveRowsRead;
            if (slaveLeft < 0) {
                return -1;
            }
            if (masterRowsLeft == 0 || slaveRowCount == 0) {
                return slaveLeft;
            }
            if (masterRowsLeft > Long.MAX_VALUE / slaveRowCount) {
                return -1;
            }
            final long remainingFromMaster = masterRowsLeft * slaveRowCount;
            if (slaveLeft > Long.MAX_VALUE - remainingFromMaster) {
                return -1;
            }
            return slaveLeft + remainingFromMaster;
        }

        @Override
        public long size() {
            // The slave's size may cost a pass over its rows, so a master without a size or without rows leaves it unasked.
            final long sizeA = masterCursor.size();
            if (sizeA <= 0) {
                return sizeA;
            }
            final long sizeB = slaveCursor.size();
            if (sizeB < 0) {
                return -1;
            }
            return multiplySaturating(sizeA, sizeB);
        }

        @Override
        public long sizeEstimate() {
            long sizeA = masterCursor != null ? masterCursor.sizeEstimate() : -1;
            long sizeB = slaveCursor != null ? slaveCursor.sizeEstimate() : -1;
            if (sizeA < 0 || sizeB < 0) {
                return -1;
            }
            return multiplySaturating(sizeA, sizeB);
        }

        @Override
        public long sizeUpperBound() {
            final long sizeA = masterCursor != null ? masterCursor.sizeUpperBound() : -1;
            final long sizeB = slaveCursor != null ? slaveCursor.sizeUpperBound() : -1;
            if (sizeA < 0 || sizeB < 0) {
                return -1;
            }
            return multiplySaturating(sizeA, sizeB);
        }

        @Override
        public void skipRows(Counter rowCount, long maxRowsAfterSkip) {
            if (rowCount.get() == 0 || isKnownEmpty()) {
                return;
            }

            // The bulk per-master-row skip below is only valid at a master-row boundary: with a fresh
            // master row whose slave scan starts at the top. When a prior skipRows() or hasNext() has
            // already advanced us partway through the current master row's slave scan
            // (isMasterHasNextPending == false), first skip the remaining slave rows of that row. Without
            // this realignment a second skipRows() call re-skips the already-consumed master cursor and
            // silently drops the partially iterated master row's remaining rows.
            if (!isMasterHasNextPending) {
                if (!masterHasNext) {
                    return; // the cursor is already exhausted
                }
                final long rowsBeforeSkip = rowCount.get();
                slaveCursor.skipRows(rowCount, UNBOUNDED_ROW_COUNT);
                slaveRowsRead += rowsBeforeSkip - rowCount.get();
                if (rowCount.get() == 0) {
                    return; // skipped entirely within the current master row
                }
                // Drained the current master row; realign to the next master-row boundary.
                slaveCursor.toTop();
                isMasterHasNextPending = true;
            }

            if (!isSlaveSizeCalculated) {
                slaveCursor.calculateSize(this.circuitBreaker, tmpCounter);
                slaveSize = tmpCounter.get();
                isSlaveSizeCalculated = true;
                tmpCounter.clear();
            }

            if (slaveSize == 0) {
                return;
            }

            long masterToSkip = rowCount.get() / slaveSize;
            tmpCounter.set(masterToSkip);

            masterCursor.skipRows(tmpCounter, UNBOUNDED_ROW_COUNT);
            masterHasNext = masterCursor.hasNext();
            isMasterHasNextPending = false;

            long diff = (masterToSkip - tmpCounter.get()) * slaveSize;
            rowCount.dec(diff);

            if (!masterHasNext) {
                return;
            }

            if (!isSlaveReset) {
                slaveCursor.toTop();
                isSlaveReset = true;
            }
            final long rowsBeforeSkip = rowCount.get();
            slaveCursor.skipRows(rowCount, UNBOUNDED_ROW_COUNT);
            slaveRowsRead = rowsBeforeSkip - rowCount.get();
        }

        @Override
        public void toTop() {
            masterCursor.toTop();
            slaveCursor.toTop();
            isMasterHasNextPending = true;

            isSlavePartialSizeCalculated = false;
            isSlaveReset = false;
            isSlaveSizeCalculated = false;
            isMasterSizeCalculated = false;
            tmpCounter.clear();
            masterSize = 0;
            slaveSize = 0;
            slavePartialSize = 0;
        }

        private static void addSaturating(Counter counter, long delta) {
            if (counter.get() > Long.MAX_VALUE - delta) {
                counter.set(Long.MAX_VALUE);
            } else {
                counter.add(delta);
            }
        }

        private static long multiplySaturating(long a, long b) {
            if (a == 0 || b == 0) {
                return 0;
            }
            return a > Long.MAX_VALUE / b ? Long.MAX_VALUE : a * b;
        }

        void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionCircuitBreaker circuitBreaker) {
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
            record.of(masterCursor.getRecord(), slaveCursor.getRecord());
            isMasterHasNextPending = true;
            isSlaveEmpty = slaveCursor.isKnownEmpty();
            this.circuitBreaker = circuitBreaker;

            isSlavePartialSizeCalculated = false;
            isSlaveReset = false;
            isSlaveSizeCalculated = false;
            isMasterSizeCalculated = false;
            tmpCounter.clear();
            masterSize = 0;
            slaveSize = 0;
            slavePartialSize = 0;
        }
    }
}
