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

package io.questdb.griffin.batch.scan;

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferPool;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.DriverSource;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.cairo.AbstractPartitionFrameCursorFactory;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CompositeAwarePartitionFrameCursor;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.idx.AbstractPostingIndexReader;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.PartitionFrame;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerWrapper;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeKeyRows;
import io.questdb.std.DirectBitSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The distinct values of a SYMBOL column with a posting index as the input of a segment: the keys that the index lists
 * in the rows of a scan, found without reading a row id. A morsel is a range of the keys. The driver that claims it
 * looks for them in the index of one partition after the other, until it found each, and puts out those it found, in
 * the order of the keys. NULL is a morsel of its own behind the symbols: the flag of the column may not tell of it, so the
 * search ends only where a partition has it, while that for the symbols ends as soon as the partitions read so far hold
 * every one. So the drivers share the partitions they opened and nothing else.
 */
final class IndexKeysInput implements SegmentInput {
    // a frame: its partition, its first and its last row, and its timestamps
    private static final int FRAME_LONGS = 5;
    // the fewest looks at a key of a partition that are worth a morsel
    private static final int MIN_LOOKUPS = 8 * BatchRuntime.BATCH_ROW_COUNT;
    private final IntList columnIndexes;
    // the frames of partitions with a cold delta, and of those in Parquet, which cost more to open than the others and
    // come after them: the keys of the others may be all
    private final LongList deltaFrames = new LongList();
    private final CompositeAwarePartitionFrameCursor frameCursor = new CompositeAwarePartitionFrameCursor();
    private final LongList frames = new LongList();
    // the index of the partition of each frame that a driver came to
    private final ObjList<IndexReader> indexes = new ObjList<>();
    private final int keyColumnIndex;
    private final LongList parquetFrames = new LongList();
    private final PartitionFrameCursorFactory partitionFrames;
    // the breaker of a read of a cold delta, which decodes rows, or null before the first one
    private @Nullable SqlExecutionCircuitBreakerWrapper deltaBreaker;
    // a partition has a cold delta, whose index tells its keys only all at once
    private boolean hasDelta;
    private boolean isExhausted;
    // the first key that no driver has: NULL, which is key 0, comes behind the others, but not where all are one morsel
    private int nextKey;
    private int partitionCount;
    private int symbolCount;

    /**
     * Takes {@code partitionFrames}, whose frames of {@code columnIndexes} it reads the index of table column
     * {@code keyColumnIndex} over.
     */
    IndexKeysInput(PartitionFrameCursorFactory partitionFrames, int keyColumnIndex, IntList columnIndexes) {
        this.partitionFrames = partitionFrames;
        this.keyColumnIndex = keyColumnIndex;
        this.columnIndexes = columnIndexes;
        if (partitionFrames instanceof AbstractPartitionFrameCursorFactory factory) {
            factory.setSnapshotColumns(columnIndexes, false);
            factory.requireSnapshot();
        }
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        final SqlExecutionContext context = open.getExecutionContext();
        frameCursor.of(partitionFrames.getCursor(context, columnIndexes, PartitionFrameCursorFactory.ORDER_ASC), false);
        final TableReader table = frameCursor.getTableReader();
        partitionCount = countPartitions(table);
        symbolCount = table.getSymbolMapReader(keyColumnIndex).getSymbolCount();
        hasDelta = table.hasAnyDelta();
        isExhausted = false;
        nextKey = hasDelta ? 0 : 1;
        if (hasDelta) {
            if (deltaBreaker == null) {
                final CairoEngine engine = context.getCairoEngine();
                deltaBreaker = new SqlExecutionCircuitBreakerWrapper(engine, engine.getConfiguration().getCircuitBreakerConfiguration());
            }
            deltaBreaker.init(context.getCircuitBreaker());
        }
    }

    @Override
    public long calculateSize() {
        return -1;
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, deltaBreaker);
        deltaBreaker = null;
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, partitionFrames));
    }

    /**
     * The drivers find the keys of a morsel on their own, as those of a scan.
     */
    @Override
    public boolean isScanned() {
        return true;
    }

    @Override
    public boolean isSelfContained() {
        return true;
    }

    /**
     * As many keys as make {@link #MIN_LOOKUPS} looks at a key, over all partitions, in whole strides of the index, which hold
     * the keys side by side.
     */
    @Override
    public int sizeMorsels(int morselRows, int driverCount) {
        return hasDelta ? symbolCount + 1 : Math.max(MIN_LOOKUPS / Math.max(1, partitionCount), PostingIndexUtils.DENSE_STRIDE);
    }

    @Override
    public DriverSource newDriverSource(int driver) {
        return new Reader();
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        indexes.clear();
        frames.clear();
        parquetFrames.clear();
        deltaFrames.clear();
        return Misc.freeBestEffort(failure, frameCursor);
    }

    @Override
    public long reportedSize() {
        return rowBound() == 0 ? 0 : -1;
    }

    @Override
    public long rowBound() {
        return partitionCount == 0 ? 0 : symbolCount + 1L;
    }

    @Override
    public void stop() {
    }

    /**
     * The partitions that the read covers at most: those from the first interval to the last one.
     */
    private int countPartitions(TableReader table) {
        final int partitionCount = table.getPartitionCount();
        if (partitionCount == 0) {
            return 0;
        }
        final LongList intervals = frameCursor.getIntervals();
        if (intervals == null) {
            return partitionCount;
        }
        if (intervals.size() == 0) {
            return 0;
        }
        final int hi = Math.min(partitionCount - 1, table.getPartitionIndexByTimestamp(intervals.getLast()));
        final int lo = Math.max(0, table.getPartitionIndexByTimestamp(intervals.getQuick(0)));
        return hi < lo ? 0 : hi - lo + 1;
    }

    /**
     * Finds the next frame to read, and those before it that wait for the others, and returns whether there is one.
     */
    private boolean findFrame() {
        while (indexes.size() * FRAME_LONGS == frames.size() && !isExhausted) {
            final PartitionFrame frame = frameCursor.next();
            if (frame == null) {
                isExhausted = true;
                frames.add(parquetFrames);
                frames.add(deltaFrames);
                break;
            }
            final LongList kind = frameCursor.getTableReader().getTxFile().getPartitionHasDelta(frame.getPartitionIndex()) ? deltaFrames
                    : frame.getPartitionFormat() == PartitionFormat.PARQUET ? parquetFrames : frames;
            kind.add(frame.getPartitionIndex());
            kind.add(frame.getRowLo());
            kind.add(frame.getRowHi() - 1);
            kind.add(frame.getTimestampLo());
            kind.add(frame.getTimestampHi());
        }
        return indexes.size() * FRAME_LONGS < frames.size();
    }

    /**
     * Has {@code reader} read frame {@code index}, in the order of the reads, and returns false behind the last one. The
     * first driver that comes to a partition opens its index.
     */
    private synchronized boolean openFrame(int index, Reader reader) {
        final int at = index * FRAME_LONGS;
        if (index == indexes.size()) {
            if (!findFrame()) {
                return false;
            }
            final int partition = (int) frames.getQuick(at);
            // the reader of an index looks for changes each time the table gives it out, which others read here
            indexes.add(index > 0 && frames.getQuick(at - FRAME_LONGS) == partition ? indexes.getQuick(index - 1)
                    : frameCursor.getTableReader().getIndexReader(partition, keyColumnIndex, IndexReader.DIR_FORWARD));
        }
        reader.index = indexes.getQuick(index);
        reader.rowLo = frames.getQuick(at + 1);
        reader.rowHi = frames.getQuick(at + 2);
        reader.timestampLo = frames.getQuick(at + 3);
        reader.timestampHi = frames.getQuick(at + 4);
        return true;
    }

    /**
     * The source of one driver, which finds the keys of the range it claimed last.
     */
    private final class Reader implements DriverSource {
        // a bit for each key of the range
        private final DirectBitSet found = new DirectBitSet(DirectBitSet.BITS_PER_WORD, MemoryTag.NATIVE_BIT_SET, true);
        private final BufferPool pool = new BufferPool();
        private final BatchView output = new BatchView(1, BatchRuntime.BATCH_ROW_COUNT, pool);
        private int foundCount;
        private int frame;
        private IndexReader index;
        // the driver looks for keys: those it found come next
        private boolean isSearching;
        private int keyHi;
        private int keyLo;
        private int nextWord;
        private long rowHi;
        private long rowLo;
        private @Nullable SymbolTable symbols;
        private long timestampHi;
        private long timestampLo;

        @Override
        public void beginOpen(BatchOpen open) {
            final MemoryTracker tracker = open.getExecutionContext().getMemoryTracker();
            pool.open(tracker);
            output.open(tracker);
            found.setMemoryTracker(tracker);
        }

        /**
         * Claims keys that no driver has: a stride of the index or more, all symbols at once where they fit, and then NULL.
         * Of a table with a cold delta it claims every key, however few rows the delivery asks for.
         */
        @Override
        public boolean claimNext(int phase, int maxRows) {
            final int end = symbolCount + 1;
            if (nextKey > end) {
                return false;
            }
            if (nextKey == 0 || nextKey == end) {
                keyLo = 0;
                keyHi = nextKey == 0 ? end : 1;
                nextKey = end + 1;
            } else {
                keyLo = nextKey;
                keyHi = end - keyLo <= maxRows ? end
                        : (keyLo + Math.max(maxRows, PostingIndexUtils.DENSE_STRIDE)) & -PostingIndexUtils.DENSE_STRIDE;
                nextKey = keyHi;
            }
            found.reserve(keyHi - keyLo);
            found.clear();
            foundCount = frame = nextWord = 0;
            isSearching = true;
            return true;
        }

        @Override
        public void close() {
            CairoException.rethrowCleanupFailure(pool.release(Misc.freeBestEffort(Misc.freeBestEffort(null, output), found)));
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            if (symbols == null) {
                symbols = newSymbolTable(columnIndex);
            }
            return symbols;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return frameCursor.newSymbolTable(keyColumnIndex);
        }

        @Override
        public @Nullable BatchView next() {
            while (isSearching) {
                isSearching = foundCount < keyHi - keyLo && openFrame(frame, this);
                if (isSearching) {
                    search();
                    frame++;
                    if (foundCount < keyHi - keyLo) {
                        // the driver checks its query before the next partition
                        output.setRowCount(0);
                        return output;
                    }
                }
            }
            return list();
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            index = null;
            failure = Misc.freeIfCloseableBestEffort(failure, symbols);
            symbols = null;
            return pool.release(output.release(Misc.freeBestEffort(failure, found)));
        }

        /**
         * The next batch of the keys the driver found, or null behind the last one.
         */
        private @Nullable BatchView list() {
            final int wordCount = (int) Numbers.ceilDiv(keyHi - keyLo, DirectBitSet.BITS_PER_WORD);
            if (nextWord > wordCount) {
                return null;
            }
            final ColumnBuffer keys = output.getBuffer(0, ColumnType.SYMBOL);
            keys.clear();
            final long listed = NativeKeyRows.listSymbols(found.getAddress(), wordCount, keyLo, nextWord,
                    keys.appendFixedRows(BatchRuntime.BATCH_ROW_COUNT), BatchRuntime.BATCH_ROW_COUNT);
            int count = Numbers.decodeLowInt(listed);
            keys.truncate(count);
            nextWord = Numbers.decodeHighInt(listed);
            if (nextWord == wordCount && count < BatchRuntime.BATCH_ROW_COUNT) {
                nextWord++;
                if (keyLo == 0 && found.get(0)) {
                    keys.appendSymbolKey(SymbolTable.VALUE_IS_NULL);
                    count++;
                }
            }
            keys.publish(output.getColumn(0), getSymbolTable(0));
            output.setRowCount(count);
            return output;
        }

        private void search() {
            if (index instanceof AbstractPostingIndexReader postings) {
                foundCount += postings.collectDistinctKeysInRange(found, keyLo, keyHi, rowLo, rowHi);
            } else if (keyLo == 0) {
                // the index of a partition without the column lists NULL alone, and that of a cold delta every key, which
                // are one morsel, see claimNext
                foundCount += index.collectDistinctKeysInRange(found, rowLo, rowHi, timestampLo, timestampHi, deltaBreaker);
            }
        }
    }
}
