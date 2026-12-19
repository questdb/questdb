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

package io.questdb.griffin.batch;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

final class BatchHorizonDriver extends HorizonStep implements BatchOperator {
    private final BatchRecord masterInput = new BatchRecord();
    // the row of the input batch from which the window has not taken the rows
    private int inputRow;

    BatchHorizonDriver(RecordMetadata master, LongList offsets, ObjList<BatchHorizonJoin.Input> slaves) {
        // the batches the driver publishes outlive their calls, and read the copies of the rows the window carries
        super(master, offsets, slaves, new BufferPool());
    }

    @Override
    public void beginOpen(SymbolTableSource master, long inputSize, BatchOpen open) throws SqlException {
        inputRow = 0;
        openStep(master, open);
    }

    @Override
    public void close() {
        Throwable failure = releaseStep(null);
        failure = closeStep(failure);
        Misc.free(masterInput);
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Sweeps the horizons of the rows of the driver's morsel in steps over the window, which takes the rows of each
     * input batch and carries those that do not complete to the next batch of the morsel: the rows of the morsel that
     * follow the window come at or after its rows, so its lookups resume their searches across the batches. The morsel
     * ends the window, see {@link #endMorsel}.
     */
    @Override
    public Progress execute(BatchView input, BatchView output) {
        return sweep(input, output);
    }

    /**
     * Matches all the horizons of the rows the window carries at the end of the morsel, which the next morsel, of other
     * rows of the scan, does not follow.
     */
    @Override
    public Progress endMorsel(BatchView output) {
        return sweep(null, output);
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return columnCount;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        return releaseStep(failure);
    }

    @Override
    public long reportedSize(long inputSize) {
        return inputSize >= 0 && inputSize <= Long.MAX_VALUE / offsets.length ? inputSize * offsets.length : -1;
    }

    /**
     * Runs the steps over the window that the rows of {@code input} from {@link #inputRow} on join, or, at the end of
     * the morsel, null, over the rows it carries, and emits the rows they complete, a batch a call: NEED_INPUT once the
     * window took the input's rows and its steps emitted what they complete, or once the morsel's window ended.
     */
    private Progress sweep(@Nullable BatchView input, BatchView output) {
        while (true) {
            if (!hasStep()) {
                if (input != null && inputRow == input.getRowCount()) {
                    inputRow = 0;
                    endInput();
                    output.setRowCount(0);
                    return Progress.NEED_INPUT;
                }
                if (input != null) {
                    masterInput.of(input);
                    inputRow = addRows(input, masterInput, inputRow);
                } else if (windowRowCount() == 0) {
                    // the next morsel's window drops the rows the steps emitted, see addRows
                    output.setRowCount(0);
                    return Progress.NEED_INPUT;
                }
                beginStep(input != null);
            }
            if (!matchMore()) {
                output.setRowCount(0);
                return Progress.HAVE_MORE_OUTPUT;
            }
            if (hasOutput()) {
                emit(output);
                return Progress.HAVE_MORE_OUTPUT;
            }
        }
    }
}
