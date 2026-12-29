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

package io.questdb.griffin.batch.window;

import io.questdb.griffin.batch.agg.AggregateArguments;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.lv.LiveViewStatePageReader;
import io.questdb.cairo.lv.LiveViewStatePageWriter;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.std.Unsafe;

import static io.questdb.griffin.batch.window.WindowFrameKernels.Extremum.HAS_VALUE;
import static io.questdb.griffin.batch.window.WindowFrameKernels.Extremum.VALUE;

/**
 * Legacy checkpoint layout for a running MIN or MAX.
 */
final class LiveViewKernelCheckpointExtremum implements LiveViewKernelCheckpoint {
    private final int tag;
    private final int width;

    LiveViewKernelCheckpointExtremum(WindowFrameKernels.Extremum kernel) {
        tag = kernel.tag;
        assert tag == ColumnType.LONG || tag == ColumnType.DOUBLE || tag == ColumnType.DATE || tag == ColumnType.TIMESTAMP
                || ColumnType.isDecimal(tag);
        width = WindowValues.widthOf(tag);
    }

    @Override
    public int formatVersion() {
        // Legacy running LONG and DOUBLE extrema dropped their initialized byte in format version 2.
        return tag == ColumnType.LONG || tag == ColumnType.DOUBLE ? 2 : 1;
    }

    @Override
    public void freeze(LiveViewStatePageWriter sink, long state) {
        LiveViewKernelCheckpointWords.freezeSignedValue(sink, state + VALUE, width);
    }

    @Override
    public void initialize(WindowKernel kernel, long state) {
        reset(state);
    }

    @Override
    public boolean isDirtyTracked() {
        return true;
    }

    @Override
    public void reset(long state) {
        WindowValues.putNull(tag, state + VALUE);
        Unsafe.putLong(state + HAS_VALUE, 0);
    }

    @Override
    public long restore(LiveViewStatePageReader source, long offset, long state, GroupByAllocator heap) {
        final long value = state + VALUE;
        offset = LiveViewKernelCheckpointWords.restoreSignedValue(source, offset, value, width);
        Unsafe.putLong(state + HAS_VALUE, WindowValues.isNull(tag, value) ? 0 : 1);
        return offset;
    }

    boolean isPartitionCreatedOnReset() {
        // Running LONG and DOUBLE resetPartition() calls createValue() and writes the NULL sentinel,
        // so an anchored reset materializes a fresh partition entry even when the triggering row is NULL.
        return tag == ColumnType.LONG || tag == ColumnType.DOUBLE;
    }

    boolean hasSparsePartitions() {
        // LONG, DOUBLE, DATE and TIMESTAMP first enter the legacy partition map on a non-NULL row.
        return tag == ColumnType.LONG || tag == ColumnType.DOUBLE || tag == ColumnType.DATE || tag == ColumnType.TIMESTAMP;
    }

    boolean writeAbsentPartition(AggregateArguments arguments, int slot, int row, long output) {
        assert hasSparsePartitions();
        if (!WindowValues.isNull(tag, arguments.values(slot, row))) {
            return false;
        }
        WindowValues.putNull(tag, output);
        return true;
    }
}
