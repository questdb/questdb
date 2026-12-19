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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Chars;
import io.questdb.std.DirectIntList;
import io.questdb.std.Hash;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.Nullable;

import java.util.Arrays;

/**
 * The partitions of the rows of a {@link MaterializedWindow} among the drivers of the execution: a row goes to the
 * bucket its partition key hashes to, so the rows of a window partition share a bucket, and each bucket's evaluator
 * runs over its rows in a task of its own. The first bucket is the window's evaluator; every other one is a copy of it
 * with calls of its own, kernels or functions, which reads the window's rows through a view with symbol tables of its
 * own. A bucket of
 * more rows than a sort step sorts in parallel before the tasks start.
 */
final class WindowPartitions implements QuietCloseable {
    // Each routing task keeps one word per bucket. Larger driver pools use the single-pass router.
    private static final int MAX_ROUTING_SLICES = 32;
    private final ObjList<Bucket> buckets;
    private final BatchCopier copier;
    private final int keyColumn;
    private final int keyType;
    private final RecordMetadata metadata;
    private final long parallelSortThreshold;
    private final BatchRecord record = new BatchRecord();
    private final BatchView rows;
    private final BatchPartitionTasks tasks;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private boolean countingRows;
    private SymbolTableSource input;
    private boolean isActive;
    private long routingKeys;
    private int routingRows;

    /**
     * Partitions {@code rows}, the rows of {@code metadata} the window keeps, whose columns {@code copier} copies, by
     * the value of column {@code keyColumn}: {@code owner} evaluates the first bucket, and a copy of it running each of
     * {@code copies}, which the partitions own, each other bucket.
     */
    WindowPartitions(CairoConfiguration configuration, int keyColumn, RecordMetadata metadata, BatchCopier copier, BatchView rows,
                     WindowEvaluator owner, ObjList<WindowCalls> copies) {
        this.keyColumn = keyColumn;
        this.metadata = metadata;
        this.copier = copier;
        this.rows = rows;
        this.keyType = ColumnType.tagOf(metadata.getColumnType(keyColumn));
        this.parallelSortThreshold = configuration.getSqlSortEncodedParallelThreshold();
        final int bucketCount = copies.size() + 1;
        buckets = new ObjList<>(bucketCount);
        buckets.add(new Bucket(owner, null));
        for (int i = 0, n = copies.size(); i < n; i++) {
            final BatchView view = new BatchView(metadata.getColumnCount());
            buckets.add(new Bucket(new WindowEvaluator(copies.getQuick(i), view, owner), view));
        }
        tasks = new BatchPartitionTasks(bucketCount, (bucket, task) -> runBucket(bucket));
        record.of(rows);
    }

    static boolean supportsKeyType(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.INT, ColumnType.SYMBOL, ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP,
                 ColumnType.STRING, ColumnType.VARCHAR -> true;
            default -> false;
        };
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        for (int i = 1, n = buckets.size(); i < n; i++) {
            final Bucket bucket = buckets.getQuick(i);
            failure = Misc.freeBestEffort(failure, bucket.evaluator);
            failure = Misc.freeBestEffort(failure, bucket.view);
        }
        failure = Misc.freeBestEffort(failure, record);
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Evaluates the {@code rowCount} rows by partitions, unless they are too few to share or the execution runs fewer
     * tasks than buckets; false when it did not.
     */
    boolean evaluate(int rowCount) {
        if (!isActive || rowCount < BatchRuntime.BATCH_ROW_COUNT) {
            return false;
        }
        final long keys = keyType == ColumnType.INT ? rows.getColumn(keyColumn).contiguousAddress(2) : 0;
        final int bucketCount = buckets.size();
        if (keys != 0 && bucketCount > 1 && bucketCount <= MAX_ROUTING_SLICES
                && rowCount >= (long) bucketCount * BatchRuntime.BATCH_ROW_COUNT) {
            routeIntSlices(keys, rowCount);
        } else {
            for (int i = 0; i < rowCount; i++) {
                final long key;
                if (keys != 0) {
                    key = Unsafe.getInt(keys + ((long) i << 2));
                } else {
                    record.setRow(i);
                    key = key();
                }
                buckets.getQuick(BatchKeyPartitions.partitionOf(Hash.hashLong64(key), buckets.size())).ordinals.add(i);
                if ((i & 2047) == 2047) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
            }
        }
        for (int i = 1, n = buckets.size(); i < n; i++) {
            final Bucket bucket = buckets.getQuick(i);
            for (int k = 0; k < copier.getColumnCount(); k++) {
                final int c = copier.getColumnIndex(k);
                final ColumnView view = bucket.view.getColumn(c);
                view.copyFrom(rows.getColumn(c));
                if (ColumnType.isSymbol(metadata.getColumnType(c))) {
                    view.setSymbolTable(bucket.getSymbolTable(c));
                }
            }
            bucket.view.setRowCount(rowCount);
        }
        // a bucket of more rows than a sort step, one large partition, say, sorts in parallel before the tasks
        for (int i = 0, n = buckets.size(); i < n; i++) {
            final Bucket bucket = buckets.getQuick(i);
            final int bucketRows = (int) bucket.ordinals.size();
            bucket.isSorted = bucketRows > parallelSortThreshold;
            if (bucket.isSorted) {
                bucket.evaluator.sort(bucket.ordinals, bucketRows, true);
            }
        }
        // a bucket's functions check the breaker of the task that evaluates it
        tasks.run(buckets.size(), buckets.size());
        return true;
    }

    /**
     * Opens the partitions of an execution over {@code input} of {@code inputSize} rows, -1 where unknown: those of an
     * input too small to share, or of an execution that runs fewer tasks than buckets, stay inactive. The window's
     * evaluator opens first, as the copies share the ranks of its orders' symbol keys.
     */
    void open(SymbolTableSource input, long inputSize, SqlExecutionContext executionContext) throws SqlException {
        this.input = input;
        circuitBreaker = executionContext.getCircuitBreaker();
        if (inputSize >= 0 && inputSize < BatchRuntime.BATCH_ROW_COUNT) {
            return;
        }
        tasks.open(executionContext);
        isActive = tasks.taskCount(buckets.size(), 0) == buckets.size();
        if (!isActive) {
            return;
        }
        for (int i = 0, n = buckets.size(); i < n; i++) {
            final Bucket bucket = buckets.getQuick(i);
            bucket.ordinals.setMemoryTracker(executionContext.getMemoryTracker());
            if (i > 0) {
                bucket.symbols.setPos(metadata.getColumnCount());
                for (int k = 0; k < copier.getColumnCount(); k++) {
                    final int c = copier.getColumnIndex(k);
                    if (ColumnType.isSymbol(metadata.getColumnType(c))) {
                        bucket.symbols.setQuick(c, input.newSymbolTable(c));
                    }
                }
                bucket.evaluator.open(bucket, executionContext, tasks.breaker(i));
            }
        }
    }

    /**
     * Releases the execution, keeping {@code failure} primary: the tasks, the copies' evaluators, views and symbol
     * tables, and the ordinals of every bucket.
     */
    @Nullable Throwable release(@Nullable Throwable failure) {
        isActive = false;
        tasks.release();
        for (int i = 0, n = buckets.size(); i < n; i++) {
            final Bucket bucket = buckets.getQuick(i);
            if (i > 0) {
                failure = bucket.evaluator.release(failure);
                failure = bucket.view.release(failure);
                failure = Misc.freeObjListIfCloseableBestEffort(failure, bucket.symbols);
                bucket.symbols.clear();
            }
            failure = Misc.freeBestEffort(failure, bucket.ordinals);
        }
        input = null;
        circuitBreaker = null;
        return failure;
    }

    private void evaluateBucket(int index) {
        final Bucket bucket = buckets.getQuick(index);
        if (bucket.ordinals.size() > 0) {
            bucket.evaluator.evaluate(bucket.ordinals, (int) bucket.ordinals.size(), bucket.isSorted);
        }
    }

    private long key() {
        return switch (keyType) {
            case ColumnType.INT, ColumnType.SYMBOL -> record.getInt(keyColumn);
            case ColumnType.STRING -> {
                final CharSequence key = record.getStrA(keyColumn);
                yield key == null ? 0 : Chars.hashCode(key);
            }
            case ColumnType.VARCHAR -> {
                final Utf8Sequence key = record.getVarcharA(keyColumn);
                yield key == null ? 0 : Utf8s.hashCode(key);
            }
            default -> record.getLong(keyColumn);
        };
    }

    /**
     * Counts each slice's rows per bucket, reserves the tracked ordinal lists, then fills each list in source order.
     * A completed task group separates each phase from the next.
     */
    private void routeIntSlices(long keys, int rowCount) {
        final int n = buckets.size();
        for (int i = 0; i < n; i++) {
            final Bucket slice = buckets.getQuick(i);
            if (slice.routingOffsets == null) {
                slice.routingOffsets = new long[n];
            } else {
                Arrays.fill(slice.routingOffsets, 0);
            }
        }
        routingKeys = keys;
        routingRows = rowCount;
        try {
            countingRows = true;
            tasks.run(n, n);
            for (int b = 0; b < n; b++) {
                long total = 0;
                for (int i = 0; i < n; i++) {
                    total += buckets.getQuick(i).routingOffsets[b];
                }
                final DirectIntList ordinals = buckets.getQuick(b).ordinals;
                if (total > ordinals.getCapacity()) {
                    ordinals.setCapacity(total);
                }
                ordinals.setPos(total);
                long address = ordinals.getAddress();
                for (int i = 0; i < n; i++) {
                    final long[] offsets = buckets.getQuick(i).routingOffsets;
                    final long count = offsets[b];
                    offsets[b] = address;
                    address += count * Integer.BYTES;
                }
            }
            countingRows = false;
            tasks.run(n, n);
        } finally {
            routingKeys = 0;
        }
    }

    private void runBucket(int index) {
        if (routingKeys == 0) {
            evaluateBucket(index);
            return;
        }
        final int n = buckets.size();
        final int lo = (int) ((long) routingRows * index / n);
        final int hi = (int) ((long) routingRows * (index + 1) / n);
        final long[] offsets = buckets.getQuick(index).routingOffsets;
        final SqlExecutionCircuitBreaker breaker = tasks.breaker(index);
        for (int row = lo; row < hi; row++) {
            final int key = Unsafe.getInt(routingKeys + ((long) row << 2));
            final int bucket = BatchKeyPartitions.partitionOf(Hash.hashLong64(key), n);
            if (countingRows) {
                offsets[bucket]++;
            } else {
                Unsafe.putInt(offsets[bucket], row);
                offsets[bucket] += Integer.BYTES;
            }
            if ((row & 2047) == 2047) {
                breaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
        }
    }

    /**
     * A bucket: the indexes of its rows, the evaluator that runs over them and, for a copy, the view of the window's
     * rows it reads and the symbol tables of that view, which its functions also read.
     */
    private final class Bucket implements SymbolTableSource {
        private final WindowEvaluator evaluator;
        private final DirectIntList ordinals = new DirectIntList(16, MemoryTag.NATIVE_DEFAULT, true);
        private final ObjList<SymbolTable> symbols = new ObjList<>();
        private final @Nullable BatchView view;
        private boolean isSorted;
        // Counts before reservation, then the next ordinal address for each bucket in this input slice.
        private long[] routingOffsets;

        private Bucket(WindowEvaluator evaluator, @Nullable BatchView view) {
            this.evaluator = evaluator;
            this.view = view;
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return symbols.getQuick(columnIndex);
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return input.newSymbolTable(columnIndex);
        }
    }
}
