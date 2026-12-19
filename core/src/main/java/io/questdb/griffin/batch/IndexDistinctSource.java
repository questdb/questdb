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

import io.questdb.cairo.AbstractPartitionFrameCursorFactory;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CompositeAwarePartitionFrameCursor;
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.PartitionFrame;
import io.questdb.cairo.sql.PartitionFrameCursor;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.DirectBitSet;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * The distinct values of a SYMBOL column with a posting index: the keys the index lists in each frame, read without a
 * row id, until every key is found. Emits them in symbol key order with NULL last, as one SYMBOL column.
 */
final class IndexDistinctSource implements BatchSource {
    private final BatchView batch = new BatchView(1);
    private final IntList columnIndexes;
    private final CompositeAwarePartitionFrameCursor compositeFrames = new CompositeAwarePartitionFrameCursor();
    private final DirectBitSet foundKeys = new DirectBitSet(DirectBitSet.BITS_PER_WORD, MemoryTag.NATIVE_BIT_SET, true);
    private final AtomicInteger foundCount = new AtomicInteger();
    private final int keyColumnIndex;
    private final DirectIntList keys = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final PartitionFrameCursorFactory partitionFrames;
    private final BatchPartitionTasks tasks;
    private final ObjList<PartitionKeys> workers;
    private int active;
    private int claimed;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private int emitted;
    private PartitionFrameCursor frameCursor;
    private boolean exhausted;
    private boolean submitted;
    private boolean isRead;
    private int symbolCount;
    private SymbolMapReader symbolTable;

    /**
     * Owns {@code partitionFrames}, whose frames of {@code columnIndexes} it reads the index of table column
     * {@code keyColumnIndex} over.
     */
    IndexDistinctSource(PartitionFrameCursorFactory partitionFrames, int keyColumnIndex, IntList columnIndexes, int workerCount) {
        this.partitionFrames = partitionFrames;
        if (partitionFrames instanceof AbstractPartitionFrameCursorFactory factory && !factory.getTableToken().isLiveView()) {
            factory.setSnapshotColumns(columnIndexes, false);
        }
        this.keyColumnIndex = keyColumnIndex;
        this.columnIndexes = columnIndexes;
        workers = new ObjList<>(workerCount);
        for (int i = 0; i < workerCount; i++) {
            workers.add(new PartitionKeys(workerCount == 1 ? foundKeys : new DirectBitSet(DirectBitSet.BITS_PER_WORD, MemoryTag.NATIVE_BIT_SET, true)));
        }
        tasks = workerCount == 1 ? null : new BatchPartitionTasks(workerCount, (worker, task) -> collect(worker));
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(release(null));
        Misc.free(partitionFrames);
        Misc.free(foundKeys);
        Misc.free(batch);
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return symbolTable;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return frameCursor.newSymbolTable(keyColumnIndex);
    }

    @Override
    public @Nullable BatchView next() {
        if (!isRead) {
            readKeys();
            isRead = true;
        }
        final int keyCount = (int) keys.size();
        if (emitted == keyCount) {
            return null;
        }
        final ColumnView view = batch.getColumn(0);
        view.of(ColumnView.LAYOUT_FIXED, keys.getAddress(), (long) keyCount * Integer.BYTES, 0, 0, symbolTable);
        view.mapIdentity(emitted);
        final int rowCount = Math.min(BatchRuntime.BATCH_ROW_COUNT, keyCount - emitted);
        batch.setRowCount(rowCount);
        emitted += rowCount;
        return batch;
    }

    @Override
    public void beginOpen(BatchOpen batchOpen) throws SqlException {
        final SqlExecutionContext executionContext = batchOpen.getExecutionContext();
        circuitBreaker = executionContext.getCircuitBreaker();
        keys.setMemoryTracker(executionContext.getMemoryTracker());
        frameCursor = compositeFrames.of(partitionFrames.getCursor(executionContext, columnIndexes, PartitionFrameCursorFactory.ORDER_ASC), false);
        symbolTable = frameCursor.getTableReader().getSymbolMapReader(keyColumnIndex);
        symbolCount = symbolTable.getSymbolCount();
        foundKeys.setMemoryTracker(executionContext.getMemoryTracker());
        foundKeys.reserve(symbolCount + 1);
        foundKeys.clear();
        for (int i = 0; i < workers.size(); i++) {
            final PartitionKeys state = workers.getQuick(i);
            state.bits.setMemoryTracker(executionContext.getMemoryTracker());
            state.clear();
        }
        if (tasks != null) {
            tasks.open(executionContext);
        }
        active = claimed = 0;
        foundCount.set(0);
        submitted = exhausted = isRead = false;
        emitted = 0;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        try {
            if (tasks != null) {
                tasks.release();
            }
            for (int i = 0, n = workers.size(); i < n; i++) {
                final PartitionKeys state = workers.getQuick(i);
                state.clear();
                state.bits.close();
            }
            foundKeys.close();
            frameCursor = Misc.free(frameCursor);
            symbolTable = null;
            Misc.free(keys);
            return failure;
        } catch (Throwable th) {
            return Misc.foldCleanupFailure(failure, th);
        }
    }

    private void collect(int worker) {
        final PartitionKeys state = workers.getQuick(worker);
        final DirectBitSet bits = state.bits;
        bits.reserve(symbolCount + 1);
        int added = 0;
        for (int i = 0, n = state.ranges.size(); i < n && foundCount.get() < symbolCount + 1; i += 2) {
            if (tasks != null && tasks.isStopping()) {
                return;
            }
            final long lo = state.ranges.getQuick(i);
            final long hi = state.ranges.getQuick(i + 1);
            added += lo < 0 ? state.reader.collectDistinctKeys(bits) : state.reader.collectDistinctKeysInRange(bits, lo, hi);
        }
        if (added > 0) {
            foundCount.addAndGet(bits == foundKeys ? added : foundKeys.atomicOr(bits));
        }
    }

    private void readKeys() {
        final TableReader reader = frameCursor.getTableReader();
        while (true) {
            if (submitted) {
                if (tasks != null) {
                    tasks.await();
                }
                for (int i = 0; i < active; i++) {
                    workers.getQuick(i).clear();
                }
                active = claimed = 0;
                submitted = false;
            }
            if (exhausted || foundCount.get() >= symbolCount + 1) {
                break;
            }
            while (claimed < workers.size()) {
                circuitBreaker.statefulThrowExceptionIfTripped();
                final PartitionFrame frame = frameCursor.next();
                if (frame == null) {
                    exhausted = true;
                    break;
                }
                final int partition = frame.getPartitionIndex();
                final IndexReader index = reader.getIndexReader(partition, keyColumnIndex, IndexReader.DIR_FORWARD);
                int worker = 0;
                while (worker < active && workers.getQuick(worker).reader != index) {
                    worker++;
                }
                final PartitionKeys state = workers.getQuick(worker);
                if (worker == active) {
                    active++;
                    state.reader = index;
                }
                final long lo = frame.getRowLo();
                final long hi = frame.getRowHi();
                final boolean whole = lo == 0 && hi == reader.getPartitionRowCount(partition) && !reader.getTxFile().isPartitionComposite(partition);
                state.ranges.add(whole ? -1 : lo);
                state.ranges.add(hi - 1);
                claimed++;
            }
            if (active > 0) {
                submitted = true;
                if (active == 1) {
                    collect(0);
                } else {
                    tasks.start(active);
                }
            }
        }
        keys.clear();
        for (int bit = foundKeys.nextSetBit(1); bit > 0 && bit <= symbolCount; bit = foundKeys.nextSetBit(bit + 1)) {
            keys.add(bit - 1);
        }
        if (foundKeys.get(0)) {
            keys.add(SymbolTable.VALUE_IS_NULL);
        }
    }

    private static final class PartitionKeys {
        private final DirectBitSet bits;
        private final LongList ranges = new LongList();
        private IndexReader reader;

        private PartitionKeys(DirectBitSet bits) {
            this.bits = bits;
        }

        private void clear() {
            reader = null;
            ranges.clear();
        }
    }
}
