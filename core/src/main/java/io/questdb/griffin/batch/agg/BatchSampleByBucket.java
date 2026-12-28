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

package io.questdb.griffin.batch.agg;

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import org.jetbrains.annotations.Nullable;

/**
 * Appends the SAMPLE BY bucket of each row to its input rows, whose timestamps nothing proves to arrive in order: a row
 * with an earlier timestamp than the ones before falls into their last bucket, or fails an interpolating SAMPLE BY, see
 * {@link SampleByBuckets}. Rows that are in order need no such column, see {@link StreamGroupBy}.
 */
final class BatchSampleByBucket implements BatchOperator {
    // each input row in order, with its bucket; the grid anchors at the first row, so no row evaluates ahead
    static final BatchTraits TRAITS = BatchTraits.sameRows();
    private final SampleByBuckets buckets;
    private final int columnCount;
    private final int timestampType;
    private SymbolTableSource input;

    /**
     * Owns {@code buckets}, those of rows with {@code columnCount} columns and timestamps of {@code timestampType}.
     */
    BatchSampleByBucket(int columnCount, int timestampType, SampleByBuckets buckets) {
        this.columnCount = columnCount;
        this.timestampType = timestampType;
        this.buckets = buckets;
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        this.input = input;
        buckets.open(input, open.getExecutionContext());
    }

    @Override
    public void close() {
        input = null;
        buckets.close();
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        for (int i = 0; i < columnCount; i++) {
            output.getColumn(i).copyFrom(input.getColumn(i));
        }
        output.passRows(input);
        final ColumnBuffer column = output.getBuffer(columnCount, timestampType);
        column.clear();
        buckets.write(input, column);
        column.publish(output.getColumn(columnCount), null);
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return columnCount + 1;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return input.getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return input.newSymbolTable(columnIndex);
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        input = null;
        return buckets.release(failure);
    }

    @Override
    public BatchTraits traits() {
        return TRAITS;
    }

    @Override
    public boolean waitsAtOpen() {
        return buckets.waitsAtOpen();
    }
}
