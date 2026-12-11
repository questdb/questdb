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

package io.questdb.griffin.engine.table;

import io.questdb.cairo.CompositeAwarePartitionFrameCursor;
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.PartitionFrame;
import io.questdb.cairo.sql.PartitionFrameCursor;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.DirectBitSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import org.jetbrains.annotations.NotNull;

public class PostingIndexDistinctRecordCursorFactory implements RecordCursorFactory {
    private final IntList columnIndexes;
    private final CompositeAwarePartitionFrameCursor compositeFrameCursor = new CompositeAwarePartitionFrameCursor();

    private final DistinctCursor cursor;
    private final PartitionFrameCursorFactory dfcFactory;
    private final RecordMetadata metadata;

    public PostingIndexDistinctRecordCursorFactory(
            @NotNull RecordMetadata metadata,
            @NotNull PartitionFrameCursorFactory dfcFactory,
            int readerColumnIndex,
            int queryColumnPosition,
            @NotNull IntList columnIndexes
    ) {
        this.metadata = metadata;
        this.dfcFactory = dfcFactory;
        this.columnIndexes = columnIndexes;
        try {
            this.cursor = new DistinctCursor(readerColumnIndex, queryColumnPosition);
        } catch (Throwable th) {
            Misc.free(dfcFactory, th);
            throw th;
        }
    }

    @Override
    public void close() {
        Misc.free(dfcFactory);
        Misc.free(compositeFrameCursor);
        Misc.free(cursor);
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        PartitionFrameCursor frameCursor = compositeFrameCursor.of(
                dfcFactory.getCursor(
                        executionContext,
                        columnIndexes,
                        PartitionFrameCursorFactory.ORDER_ASC
                ),
                false
        );
        try {
            cursor.of(frameCursor, executionContext.getCircuitBreaker());
        } catch (Throwable th) {
            Misc.free(frameCursor);
            throw th;
        }
        return cursor;
    }

    @Override
    public RecordMetadata getMetadata() {
        return metadata;
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("PostingIndex");
        sink.meta("op").val("distinct");
        sink.meta("on").val(metadata.getColumnName(cursor.queryColumnPosition));
        sink.child(dfcFactory);
    }

    private static class DistinctCursor implements RecordCursor {
        private static final int DEFERRED_FRAME_STRIDE = 5;
        private final LongList deferredDeltaFrames = new LongList();
        private final LongList deferredParquetFrames = new LongList();
        private final DirectBitSet foundKeys = new DirectBitSet(DirectBitSet.BITS_PER_WORD, MemoryTag.NATIVE_BIT_SET, true);
        private final int queryColumnPosition;
        private final int readerColumnIndex;
        private final DistinctRecord record = new DistinctRecord();
        private SqlExecutionCircuitBreaker circuitBreaker;
        private int foundCount;
        private PartitionFrameCursor frameCursor;
        private boolean isExhausted;
        private boolean isNullReturned;
        private boolean isScanned;
        private int nextKeyToReturn;
        private int symbolCount;
        private TableReader tableReader;
        private int yieldedCount;

        DistinctCursor(int readerColumnIndex, int queryColumnPosition) {
            this.readerColumnIndex = readerColumnIndex;
            this.queryColumnPosition = queryColumnPosition;
        }

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, RecordCursor.Counter counter) {
            if (!isScanned) {
                scanPartitions(circuitBreaker);
                isScanned = true;
            }
            counter.add(foundCount - yieldedCount);
            yieldedCount = foundCount;
            nextKeyToReturn = symbolCount;
            isNullReturned = true;
            isExhausted = true;
        }

        @Override
        public void close() {
            frameCursor = Misc.free(frameCursor);
            deferredParquetFrames.clear();
            deferredDeltaFrames.clear();
            Misc.free(foundKeys);
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public Record getRecordB() {
            throw new UnsupportedOperationException();
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return frameCursor.getSymbolTable(readerColumnIndex);
        }

        @Override
        public boolean hasNext() {
            if (isExhausted) {
                return false;
            }
            if (!isScanned) {
                scanPartitions(circuitBreaker);
                isScanned = true;
            }
            int bit = foundKeys.nextSetBit(nextKeyToReturn + 1);
            if (bit > 0 && bit <= symbolCount) {
                record.symbolKey = bit - 1;
                nextKeyToReturn = bit;
                yieldedCount++;
                return true;
            }
            nextKeyToReturn = symbolCount;
            if (!isNullReturned && foundKeys.get(0)) {
                isNullReturned = true;
                record.symbolKey = SymbolTable.VALUE_IS_NULL;
                yieldedCount++;
                return true;
            }
            isExhausted = true;
            return false;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return frameCursor.newSymbolTable(readerColumnIndex);
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public void recordAt(Record record, long atRowId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long size() {
            return isScanned ? foundCount : -1;
        }

        @Override
        public void toTop() {
            nextKeyToReturn = 0;
            isScanned = false;
            foundCount = 0;
            yieldedCount = 0;
            isNullReturned = false;
            isExhausted = false;
            deferredParquetFrames.clear();
            deferredDeltaFrames.clear();
            foundKeys.clear();
            if (frameCursor != null) {
                frameCursor.toTop();
            }
        }

        private void collectDeferredFrames(LongList frames, boolean isDelta, int totalExpected, SqlExecutionCircuitBreaker cb) {
            for (int i = 0, n = frames.size(); i < n && foundCount < totalExpected; i += DEFERRED_FRAME_STRIDE) {
                cb.statefulThrowExceptionIfTrippedOrYield();
                final int partitionIndex = (int) frames.getQuick(i);
                final long rowLo = frames.getQuick(i + 1);
                final long rowHi = frames.getQuick(i + 2);
                final long timestampLo = frames.getQuick(i + 3);
                final long timestampHi = frames.getQuick(i + 4);
                final IndexReader indexReader = tableReader.getIndexReader(
                        partitionIndex,
                        readerColumnIndex,
                        IndexReader.DIR_FORWARD
                );
                if (!isDelta
                        && !tableReader.getTxFile().isPartitionComposite(partitionIndex)
                        && rowLo == 0 && rowHi == tableReader.getPartitionRowCount(partitionIndex)) {
                    foundCount += indexReader.collectDistinctKeys(foundKeys);
                } else {
                    foundCount += indexReader.collectDistinctKeysInRange(
                            foundKeys,
                            rowLo,
                            rowHi - 1,
                            timestampLo,
                            timestampHi,
                            cb
                    );
                }
            }
        }

        private void deferFrame(LongList target, PartitionFrame frame) {
            target.add(frame.getPartitionIndex());
            target.add(frame.getRowLo());
            target.add(frame.getRowHi());
            target.add(frame.getTimestampLo());
            target.add(frame.getTimestampHi());
        }

        private void scanPartitions(SqlExecutionCircuitBreaker cb) {
            // Consult the breaker before scanning, so an empty table (whose first frame is null and
            // returns below before the in-loop check) still observes cancellation.
            cb.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
            deferredParquetFrames.clear();
            deferredDeltaFrames.clear();
            int totalExpected = symbolCount + 1;
            // Scan in cost order: hot native partitions first, then non-delta Parquet, then cold Delta.
            // Finding all symbols in cheaper partitions skips cold/Delta work completely.
            while (foundCount < totalExpected) {
                PartitionFrame frame = frameCursor.next();
                if (frame == null) {
                    break;
                }
                cb.statefulThrowExceptionIfTrippedOrYield();
                if (frame.getPartitionFrameState() != 0) {
                    deferFrame(deferredDeltaFrames, frame);
                    continue;
                }
                if (frame.getPartitionFormat() == PartitionFormat.PARQUET) {
                    deferFrame(deferredParquetFrames, frame);
                    continue;
                }
                int partitionIndex = frame.getPartitionIndex();
                IndexReader indexReader = tableReader.getIndexReader(
                        partitionIndex,
                        readerColumnIndex,
                        IndexReader.DIR_FORWARD
                );
                long rowLo = frame.getRowLo();
                long rowHi = frame.getRowHi();
                // Only a flat base frame spans the complete persisted index.
                boolean isFullPartition = !tableReader.getTxFile().isPartitionComposite(partitionIndex)
                        && rowLo == 0 && rowHi == tableReader.getPartitionRowCount(partitionIndex);
                foundCount += isFullPartition
                        ? indexReader.collectDistinctKeys(foundKeys)
                        : indexReader.collectDistinctKeysInRange(
                        foundKeys,
                        rowLo,
                        rowHi - 1,
                        frame.getTimestampLo(),
                        frame.getTimestampHi(),
                        cb
                );
            }
            if (foundCount < totalExpected && deferredParquetFrames.size() > 0) {
                collectDeferredFrames(deferredParquetFrames, false, totalExpected, cb);
            }
            if (foundCount < totalExpected && deferredDeltaFrames.size() > 0) {
                collectDeferredFrames(deferredDeltaFrames, true, totalExpected, cb);
            }
            deferredParquetFrames.clear();
            deferredDeltaFrames.clear();
        }

        void of(PartitionFrameCursor frameCursor, SqlExecutionCircuitBreaker circuitBreaker) {
            this.frameCursor = frameCursor;
            this.circuitBreaker = circuitBreaker;
            this.tableReader = frameCursor.getTableReader();
            SymbolMapReader smr = tableReader.getSymbolMapReader(readerColumnIndex);
            this.symbolCount = smr.getSymbolCount();
            this.record.symbolTable = smr;
            this.nextKeyToReturn = 0;
            this.isScanned = false;
            this.foundCount = 0;
            this.yieldedCount = 0;
            this.isNullReturned = false;
            this.isExhausted = false;
            deferredParquetFrames.clear();
            deferredDeltaFrames.clear();
            foundKeys.reserve(symbolCount + 1);
            foundKeys.clear();
        }
    }

    private static class DistinctRecord implements Record {
        private int symbolKey;
        private SymbolTable symbolTable;

        @Override
        public int getInt(int col) {
            return symbolKey;
        }

        @Override
        public long getRowId() {
            return Numbers.LONG_NULL;
        }

        @Override
        public CharSequence getSymA(int col) {
            return symbolTable.valueOf(symbolKey);
        }

        @Override
        public CharSequence getSymB(int col) {
            return symbolTable.valueBOf(symbolKey);
        }
    }
}
