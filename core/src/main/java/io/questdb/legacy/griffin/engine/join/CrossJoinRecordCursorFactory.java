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

package io.questdb.legacy.griffin.engine.join;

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
import io.questdb.griffin.engine.join.JoinRecord;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

// This exec plan is filter-less Nested Loop
public class CrossJoinRecordCursorFactory extends AbstractLegacyJoinRecordCursorFactory {
    private final CrossJoinRecordCursor cursor;

    public CrossJoinRecordCursorFactory(
            RecordMetadata metadata,
            RecordCursorFactory masterFactory,
            RecordCursorFactory slaveFactory,
            int columnSplit
    ) {
        super(metadata, null, masterFactory, slaveFactory);
        this.cursor = new CrossJoinRecordCursor(columnSplit);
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
    public @Nullable RecordCursorFactory getTailWindowBase() {
        return !slaveFactory.isRewindRecomputing() && slaveFactory.isLegacyStableWithinExecution() ? masterFactory : null;
    }

    @Override
    public boolean isTailWindowBlocking() {
        return cursor.keyFilterGate.hasFilter();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    // Skips the master rows whose key the INNER hash join that reads this join's rows cannot match, see
    // SqlCodeGenerator.generateJoins().
    public void setJoinKeyFilter(JoinKeyFilter filter) {
        cursor.keyFilterGate.setFilter(filter);
    }

    @Override
    public boolean supportsUpdateRowId(TableToken tableToken) {
        return masterFactory.supportsUpdateRowId(tableToken);
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Cross Join");
        if (cursor.keyFilterGate.hasFilter()) {
            sink.attr("joinKeyCheck").val(true);
        }
        sink.child(masterFactory);
        sink.child(slaveFactory);
    }

    @Override
    protected void _close() {
        final Throwable failure = closeJoinOwnersBestEffort();
        CairoException.rethrowCleanupFailure(failure);
    }

    private static class CrossJoinRecordCursor extends AbstractJoinCursor {
        private final JoinKeyFilterGate keyFilterGate = new JoinKeyFilterGate();
        private final JoinRecord record;
        private final RecordCursor.Counter tmpCounter;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private boolean isKnownEmpty;
        private boolean isMasterHasNextPending;
        private boolean isMasterSizeCalculated;
        private boolean isSlaveEmpty;
        private boolean isSlavePartialSizeCalculated;
        private boolean isSlaveReset;
        private boolean isSlaveSizeCalculated;
        private boolean masterHasNext;
        private long masterSize;
        private long slavePartialSize;
        // the slave rows of the current master row so far, which JoinKeyFilterGate takes as the slave's row
        // count once a scan finishes
        private long slaveRowsInPass;
        private long slaveSize;

        public CrossJoinRecordCursor(int columnSplit) {
            super(columnSplit);
            this.record = new JoinRecord(columnSplit);
            tmpCounter = new Counter();
        }

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, RecordCursor.Counter counter) {
            if (isKnownEmpty || (!isMasterHasNextPending && !masterHasNext)) {
                return;
            }
            if (keyFilterGate.hasFilter()) {
                // the master rows that the filter drops do not count, so count the rows themselves
                while (hasNext()) {
                    counter.inc();
                }
                return;
            }

            if (!isSlavePartialSizeCalculated) {
                slaveCursor.calculateSize(circuitBreaker, tmpCounter);
                slavePartialSize = tmpCounter.get();
                isSlavePartialSizeCalculated = true;
                tmpCounter.clear();
            }
            if (!isMasterSizeCalculated) {
                masterCursor.calculateSize(circuitBreaker, tmpCounter);
                masterSize = tmpCounter.get();
                isMasterSizeCalculated = true;
                tmpCounter.clear();
            }

            if (masterSize == 0) {
                if (!isMasterHasNextPending) {
                    counter.add(slavePartialSize);
                }
            } else {
                if (!isSlaveSizeCalculated) {
                    if (!isSlaveReset) {
                        slaveCursor.toTop();
                        isSlaveReset = true;
                    }
                    slaveCursor.calculateSize(circuitBreaker, tmpCounter);
                    slaveSize = tmpCounter.get();
                    isSlaveSizeCalculated = true;
                }

                long size = masterSize * slaveSize;
                if (!isMasterHasNextPending) {
                    size += slavePartialSize; // slave cursor was in the middle of the data set
                }
                counter.add(size);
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
                    // no master row has a slave row to join with, so the master goes unread
                    masterHasNext = !isSlaveEmpty && nextMasterRow();
                    isMasterHasNextPending = false;
                    slaveRowsInPass = 0;
                }

                if (!masterHasNext) {
                    return false;
                }

                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                if (slaveCursor.hasNext()) {
                    slaveRowsInPass++;
                    return true;
                }

                if (keyFilterGate.isCountingSlaveRows()) {
                    keyFilterGate.setSlaveRowCount(slaveRowsInPass);
                }
                slaveCursor.toTop();
                isMasterHasNextPending = true;
            }
        }

        @Override
        public boolean isKnownEmpty() {
            return isKnownEmpty;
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
        public long size() {
            if (keyFilterGate.hasFilter()) {
                return -1;
            }
            long sizeA = masterCursor.size();
            long sizeB = slaveCursor.size();
            if (sizeA == -1 || sizeB == -1) {
                return -1;
            }
            final long result = sizeA * sizeB;
            return result < sizeA && sizeB > 0 ? Long.MAX_VALUE : result;
        }

        @Override
        public long sizeEstimate() {
            long sizeA = masterCursor != null ? masterCursor.sizeEstimate() : -1;
            long sizeB = slaveCursor != null ? slaveCursor.sizeEstimate() : -1;
            if (sizeA < 0 || sizeB < 0) {
                return -1;
            }
            final long result = sizeA * sizeB;
            return result < sizeA && sizeB > 0 ? Long.MAX_VALUE : result;
        }

        @Override
        public long sizeUpperBound() {
            final long sizeA = masterCursor != null ? masterCursor.sizeUpperBound() : -1;
            final long sizeB = slaveCursor != null ? slaveCursor.sizeUpperBound() : -1;
            if (sizeA < 0 || sizeB < 0) {
                return -1;
            }
            if (sizeA == 0 || sizeB == 0) {
                return 0;
            }
            return sizeA > Long.MAX_VALUE / sizeB ? Long.MAX_VALUE : sizeA * sizeB;
        }

        @Override
        public void skipRows(Counter rowCount, long maxRowsAfterSkip) {
            if (rowCount.get() == 0) {
                return;
            }
            if (keyFilterGate.hasFilter()) {
                // the master rows that the filter drops do not count, so skip the rows themselves
                while (rowCount.get() > 0 && hasNext()) {
                    rowCount.dec();
                }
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
                slaveCursor.skipRows(rowCount, UNBOUNDED_ROW_COUNT);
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
            slaveCursor.skipRows(rowCount, UNBOUNDED_ROW_COUNT);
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

        private boolean nextMasterRow() {
            while (masterCursor.hasNext()) {
                if (!keyFilterGate.isRowDropped(record)) {
                    return true;
                }
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            }
            return false;
        }

        void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionCircuitBreaker circuitBreaker) {
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
            record.of(masterCursor.getRecord(), slaveCursor.getRecord());
            isMasterHasNextPending = true;
            // the cursors of EmptyTableRecordCursorFactory and of a false RuntimeConstGateRecordCursorFactory know
            // that they have no rows, as do the joins that they empty, see RecordCursor.isKnownEmpty()
            isSlaveEmpty = slaveCursor.isKnownEmpty();
            isKnownEmpty = isSlaveEmpty || masterCursor.isKnownEmpty();
            // not the slave's size: a parent may still be opening its other cursors, see JoinKeyFilterGate
            keyFilterGate.of(slaveCursor);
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
