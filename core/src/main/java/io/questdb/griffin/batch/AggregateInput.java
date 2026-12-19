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

import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * How a {@link BatchAggregate} reads its input rows into its {@link AggregateState}, which its descriptor chooses: it
 * aggregates them ({@link Plain}), aggregates them through an order-sensitive chain ({@link Lazy}), aggregates them
 * bucket by bucket ({@link Bucketed}), or registers the groups of a merge of partial states ({@link MergeKeys}).
 */
abstract class AggregateInput implements QuietCloseable {

    @Override
    public void close() {
    }

    /**
     * Adds the rows of {@code input} to {@code state}; false when its rows of a bucket end before the input does. The
     * aggregate then emits the bucket's groups and passes the same input again, to continue at the next bucket.
     */
    abstract boolean consume(AggregateState state, BatchView input);

    /**
     * Opens the input over {@code input}, of {@code inputSize} rows or -1, and returns what the state's functions read
     * its symbols through.
     */
    SymbolTableSource open(SymbolTableSource input, long inputSize, SqlExecutionContext executionContext) throws SqlException {
        return input;
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        return failure;
    }

    /**
     * The rows the state reads of an input of {@code inputSize} rows, once open.
     */
    long reportedSize(long inputSize) {
        return inputSize;
    }

    /**
     * The rows of a SAMPLE BY, which come with their buckets in ascending order: the aggregate emits the groups of a
     * bucket when the first row of the next bucket arrives, then drops them and restarts its aggregates.
     */
    static final class Bucketed extends AggregateInput {
        private final int bucketIndex;
        private final boolean mergesStates;
        private final BatchRecord bucketRecord = new BatchRecord();
        private long bucket;
        private int inputRow;
        private long rowId;

        /**
         * {@code bucketIndex}: the input column of each row's bucket, which the groups key. When
         * {@code mergesStates} is set, the following column owns the fixed states the worker aggregated for those keys.
         */
        Bucketed(int bucketIndex, boolean mergesStates) {
            this.bucketIndex = bucketIndex;
            this.mergesStates = mergesStates;
        }

        @Override
        public void close() {
            bucketRecord.close();
        }

        @Override
        boolean consume(AggregateState state, BatchView input) {
            final int rowCount = input.getRowCount();
            bucketRecord.of(input);
            for (int row = inputRow; row < rowCount; row++) {
                bucketRecord.setRow(row);
                final long rowBucket = bucketRecord.getTimestamp(bucketIndex);
                if (rowBucket != bucket && (row > inputRow || state.getGroupCount() > 0)) {
                    // the input brings its buckets in ascending order
                    assert rowBucket > bucket;
                    consumeRows(state, input, row);
                    inputRow = row;
                    bucket = rowBucket;
                    return false;
                }
                bucket = rowBucket;
            }
            consumeRows(state, input, rowCount);
            inputRow = 0;
            rowId += rowCount;
            return true;
        }

        private void consumeRows(AggregateState state, BatchView input, int hi) {
            if (mergesStates) {
                state.mergeSampleStates(input, inputRow, hi, bucketIndex + 1);
            } else {
                state.aggregate(input, inputRow, hi, rowId);
            }
        }

        @Override
        SymbolTableSource open(SymbolTableSource input, long inputSize, SqlExecutionContext executionContext) {
            inputRow = 0;
            rowId = 0;
            return input;
        }
    }

    /**
     * The rows of an order-sensitive projection and the stages above it, which the aggregate opens and reads its rows
     * through, see {@link AggregateState#aggregate(BatchView, BatchLazyProjection, long)}.
     */
    static final class Lazy extends AggregateInput {
        private final BatchLazyProjection lazy;
        private long rowId;

        /**
         * Takes {@code lazy}.
         */
        Lazy(BatchLazyProjection lazy) {
            this.lazy = lazy;
        }

        @Override
        public void close() {
            Misc.free(lazy);
        }

        @Override
        boolean consume(AggregateState state, BatchView input) {
            state.aggregate(input, lazy, rowId);
            rowId += input.getRowCount();
            return true;
        }

        @Override
        SymbolTableSource open(SymbolTableSource input, long inputSize, SqlExecutionContext executionContext) throws SqlException {
            rowId = 0;
            BatchOpen.openInPlace(lazy, input, inputSize, executionContext);
            return lazy.getSymbolTableSource();
        }

        @Override
        @Nullable Throwable release(@Nullable Throwable failure) {
            return lazy.release(failure);
        }

        @Override
        long reportedSize(long inputSize) {
            return lazy.reportedSize(inputSize);
        }
    }

    /**
     * The first rows of the groups that the partial states of a merge found, which register the groups in the order of
     * those rows, for the merge to give them their values; the aggregate computes no argument of them.
     */
    static final class MergeKeys extends AggregateInput {
        @Override
        boolean consume(AggregateState state, BatchView input) {
            state.registerKeys(input);
            return true;
        }
    }

    /**
     * The rows of the input as they come.
     */
    static final class Plain extends AggregateInput {
        private long rowId;

        @Override
        boolean consume(AggregateState state, BatchView input) {
            state.aggregate(input, rowId);
            rowId += input.getRowCount();
            return true;
        }

        @Override
        SymbolTableSource open(SymbolTableSource input, long inputSize, SqlExecutionContext executionContext) {
            rowId = 0;
            return input;
        }
    }
}
