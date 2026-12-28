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

package io.questdb.test.griffin.batch;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ColumnVersionReader;
import io.questdb.cairo.PartitionDeltaStats;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.PartitionFrameSource;
import io.questdb.cairo.sql.PartitionFrameState;
import io.questdb.cairo.sql.PartitionFrameStateFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.test.tools.TestUtils;

/**
 * Partitions with a delta that changes no row: the states of one table reader, each with the files of its partition as its
 * base, and one index for all, which a single thread at a time reads as that of a real delta.
 */
final class DeltaStates implements PartitionFrameStateFactory {
    private static final long STATE_BASE_ID = 6L * Long.BYTES;
    private static final long STATE_BASE_ROWS = 5L * Long.BYTES;
    private static final long STATE_HAS_CUSTOM_FRAMES = 3L * Long.BYTES;
    private static final long STATE_ROWS = 2L * Long.BYTES;
    private static final long STATE_SUMMARIES = 0;
    private static final long STATE_WINDOW_COUNT = Long.BYTES;
    private static final long SIZE = PartitionFrameState.HEADER_BYTES + (long) PartitionFrameState.SUMMARY_LONGS * Long.BYTES;
    private final IndexReader index;
    private long columnVersion;

    DeltaStates(IndexReader index) {
        this.index = index;
    }

    @Override
    public void bind(long state) {
    }

    @Override
    public void close() {
    }

    @Override
    public void destroy(long state) {
        Unsafe.free(state, SIZE, MemoryTag.NATIVE_DEFAULT);
    }

    @Override
    public IndexReader getIndexReader(TableReader reader, long state, int partitionIndex, int columnIndex, int direction) {
        return index;
    }

    @Override
    public long open(TableReader reader, int partitionIndex, long readerSeqTxn) {
        final long rows = reader.getTxFile().getPartitionSize(partitionIndex);
        final long state = Unsafe.calloc(SIZE, MemoryTag.NATIVE_DEFAULT);
        Unsafe.putLong(state + STATE_BASE_ROWS, rows);
        Unsafe.putLong(state + STATE_ROWS, rows);
        Unsafe.putLong(state + STATE_HAS_CUSTOM_FRAMES, 1);
        Unsafe.putLong(state + STATE_BASE_ID, reader.getTxFile().getPartitionNameTxn(partitionIndex));
        // one window without rows of the delta
        final long summary = state + PartitionFrameState.HEADER_BYTES;
        Unsafe.putLong(state + STATE_SUMMARIES, summary);
        Unsafe.putLong(state + STATE_WINDOW_COUNT, 1);
        Unsafe.putLong(summary + (long) PartitionFrameState.SUMMARY_BASE_ROWS * Long.BYTES, rows);
        Unsafe.putLong(summary + (long) PartitionFrameState.SUMMARY_LOGICAL_ROWS * Long.BYTES, rows);
        columnVersion = reader.getColumnVersionReader().getVersion();
        return state;
    }

    @Override
    public void readSource(long state, PartitionFrameSource target) {
        target.of(PartitionFrameSource.NATIVE, PartitionFrameState.getBaseId(state), columnVersion, 0, -1);
    }

    @Override
    public void readStats(long state, PartitionDeltaStats target) {
        target.of(getLogicalRowCount(state), Long.MAX_VALUE, Long.MIN_VALUE);
    }

    /**
     * Has the first partition of {@code table} have a delta.
     */
    static void addDelta(CairoEngine engine, String table) {
        engine.releaseAllReaders();
        engine.releaseAllWriters();
        try (TableWriter writer = TestUtils.newOffPoolWriter(engine.getConfiguration(), engine.verifyTableName(table), engine)) {
            writer.getTxWriter().setPartitionDeltaActiveByTimestamp(0);
            writer.getTxWriter().setPartitionHasDelta(0, true);
            writer.bumpPartitionTableVersion();
        }
    }

    /**
     * An index that a test overrides what it reads of.
     */
    abstract static class Index implements IndexReader {

        @Override
        public long getColumnTop() {
            throw new UnsupportedOperationException();
        }

        @Override
        public long getColumnTxn() {
            throw new UnsupportedOperationException();
        }

        @Override
        public RowCursor getCursor(int key, long minValue, long maxValue) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long getKeyBaseAddress() {
            throw new UnsupportedOperationException();
        }

        @Override
        public int getKeyCount() {
            throw new UnsupportedOperationException();
        }

        @Override
        public long getKeyMemorySize() {
            throw new UnsupportedOperationException();
        }

        @Override
        public long getPartitionTxn() {
            throw new UnsupportedOperationException();
        }

        @Override
        public long getValueBaseAddress() {
            throw new UnsupportedOperationException();
        }

        @Override
        public int getValueBlockCapacity() {
            throw new UnsupportedOperationException();
        }

        @Override
        public long getValueMemorySize() {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean isOpen() {
            return true;
        }

        @Override
        public void of(
                CairoConfiguration configuration,
                Path path,
                CharSequence columnName,
                long columnNameTxn,
                long partitionTxn,
                long columnTop,
                RecordMetadata metadata,
                ColumnVersionReader columnVersionReader,
                long partitionTimestamp
        ) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void reloadConditionally() {
        }
    }
}
