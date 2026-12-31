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

package io.questdb.cairo;

import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.PartitionFrame;
import io.questdb.cairo.sql.PartitionFrameState;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import org.jetbrains.annotations.Nullable;

public class FullFwdPartitionFrameCursor extends AbstractFullPartitionFrameCursor {

    @Override
    public void calculateSize(RecordCursor.Counter counter) {
        calculateSize(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER, counter);
    }

    @Override
    public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, RecordCursor.Counter counter) {
        final SqlExecutionCircuitBreaker cb = circuitBreaker != null
                ? circuitBreaker
                : SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
        // Metadata counts exact partitions without opening them, including size-0 partitions
        // that have no directory; only inexact windows decode their timestamps and dedup keys.
        while (partitionIndex < partitionScanHi) {
            cb.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
            counter.add(reader.getResolvedPartitionRowCount(partitionIndex, cb));
            partitionIndex++;
        }
    }

    @Override
    public long getFrameCountUpperBound() {
        return Math.max(0, partitionScanHi - partitionIndex);
    }

    @Override
    public @Nullable PartitionFrame next(long skipTarget) {
        return next(skipTarget, false);
    }

    @Override
    public @Nullable PartitionFrame next(long skipTarget, boolean isParquetRowGroupFilterActive) {
        while (partitionIndex < partitionScanHi) {
            final long hi = reader.getPartitionRowCountFromMetadata(partitionIndex);
            final boolean hasDelta = reader.getTxFile().getPartitionHasDelta(partitionIndex);
            if (hi < 1 && !hasDelta) {
                // this partition is missing, skip
                partitionIndex++;
            } else {
                frame.partitionIndex = partitionIndex;
                frame.rowLo = 0;
                frame.rowHi = hi;
                if (!hasDelta) {
                    if (hi <= skipTarget
                            && (!isParquetRowGroupFilterActive || !reader.getTxFile().isPartitionParquet(partitionIndex))) {
                        // Skip-only skeleton: drop any prior nextSlow()'s state view.
                        frame.format = PartitionFormat.NATIVE;
                        frame.parquetMetaDecoder = null;
                        frame.partitionFrameState = 0;
                        partitionIndex++;
                        return frame;
                    }
                } else if (skipTarget > 0 && !isParquetRowGroupFilterActive) {
                    final long exactRows = reader.getExactDeltaPartitionRowCount(partitionIndex);
                    if (exactRows >= 0 && exactRows <= skipTarget) {
                        if (exactRows == 0) {
                            partitionIndex++;
                            continue;
                        }
                        frame.rowHi = exactRows;
                        frame.format = PartitionFormat.NATIVE;
                        frame.parquetMetaDecoder = null;
                        frame.partitionFrameState = 0;
                        partitionIndex++;
                        return frame;
                    }
                }
                return nextSlow();
            }
        }
        return null;
    }

    @Override
    public void advancePartitionIndex() {
        partitionIndex++;
    }

    @Override
    public void advanceWholePartitionIndex(int expectedPartition, long partRows) {
        partitionIndex = expectedPartition + 1;
    }

    @Override
    public int getRemainingWholePartitionCount() {
        return Math.max(0, partitionScanHi - partitionIndex);
    }

    @Override
    public int peekNextCandidatePartitionIndex() {
        if (reader == null) {
            return -1;
        }
        final TxReader txFile = reader.getTxFile();
        int p = partitionIndex;
        while (p < partitionScanHi) {
            if (txFile.getPartitionSize(p) >= 1 || txFile.getPartitionHasDelta(p)) {
                return p;
            }
            p++;
        }
        return -1;
    }

    @Override
    public int peekNextPartitionIndex() {
        return partitionIndex < partitionScanHi ? partitionIndex : -1;
    }

    @Override
    public int peekNextWholePartitionIndex() {
        int p = partitionIndex;
        while (p < partitionScanHi) {
            if (reader.getPartitionRowCountFromMetadata(p) >= 1) {
                return p;
            }
            p++;
        }
        return -1;
    }

    @Override
    public int peekPartitionIndexAfter(int currentPartitionIndex) {
        final int next = currentPartitionIndex + 1;
        return next < partitionScanHi ? next : -1;
    }

    @Override
    public boolean supportsSizeCalculation() {
        return true;
    }

    @Override
    public void toTop() {
        partitionIndex = 0;
        partitionScanHi = partitionHi;
    }

    private FullTablePartitionFrame nextSlow() {
        reader.openPartition(partitionIndex);
        // opening partition may produce "data unavailable errors", in which case we must not
        // change partition index prematurely
        partitionIndex++;
        final byte format = reader.getPartitionFormat(frame.partitionIndex);
        final boolean hasDelta = reader.getTxFile().getPartitionHasDelta(frame.partitionIndex);
        frame.partitionFrameState = 0;
        if (hasDelta) {
            final long state = reader.getOrOpenPartitionFrameState(frame.partitionIndex);
            if (state != 0 && PartitionFrameState.hasCustomFrames(state)) {
                frame.partitionFrameState = state;
                frame.rowHi = PartitionFrameState.getLogicalPartitionRowCount(state);
            }
        }
        if (format == PartitionFormat.PARQUET) {
            frame.parquetMetaDecoder = reader.getAndInitParquetPartitionDecoder(frame.partitionIndex);
            frame.format = PartitionFormat.PARQUET;
            return frame;
        }

        assert format == PartitionFormat.NATIVE;
        frame.format = PartitionFormat.NATIVE;
        frame.parquetMetaDecoder = null;
        return frame;
    }
}
