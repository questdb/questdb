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

package io.questdb.cairo.frm.file;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.frm.FrameColumn;
import io.questdb.cairo.idx.IndexFactory;
import io.questdb.cairo.idx.IndexWriter;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.cairo.idx.PostingIndexWriter;
import io.questdb.std.Misc;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;

public class ContiguousFileIndexedFrameColumn extends ContiguousFileFixFrameColumn {
    private final CairoConfiguration configuration;
    private byte indexType = IndexType.NONE;
    private IndexWriter indexWriter;
    private long upcomingTableTxn = -1L;

    public ContiguousFileIndexedFrameColumn(CairoConfiguration configuration) {
        super(configuration);
        this.configuration = configuration;
    }

    @Override
    public void append(long appendOffsetRowCount, FrameColumn sourceColumn, long sourceLo, long sourceHi, int commitMode) {
        super.append(appendOffsetRowCount, sourceColumn, sourceLo, sourceHi, commitMode);
        if (sourceHi > sourceLo) {
            // The keys just written are the source's, read where the source holds them: the target is written with
            // positioned writes under mixed I/O and has no mapping to read them back through.
            final long sourceTop = sourceColumn.getColumnTop();
            final long keysAddr = sourceColumn.getContiguousDataAddr(sourceHi)
                    + ((sourceLo - sourceTop) << ColumnType.pow2SizeOf(getColumnType()));
            indexWrittenRows(appendOffsetRowCount, sourceHi - sourceLo, keysAddr);
        }
    }

    @Override
    public void appendNulls(long rowCount, long sourceColumnTop, int commitMode) {
        super.appendNulls(rowCount, sourceColumnTop, commitMode);
        if (sourceColumnTop > 0) {
            // Must come BEFORE rollbackConditionally, which can publish. See append().
            if (upcomingTableTxn >= 0) {
                indexWriter.setNextTxnAtSeal(upcomingTableTxn);
            }
            if (rowCount == getColumnTop()
                    && indexWriter instanceof PostingIndexWriter pw
                    && pw.hasIndexedRowsAtOrAbove(rowCount)) {
                pw.discardForRebuild();
            } else {
                indexWriter.rollbackConditionally(rowCount);
            }
            for (long i = 0; i < sourceColumnTop; i++) {
                indexWriter.add(0, rowCount + i);
            }
            indexWriter.setMaxValue(rowCount + sourceColumnTop - 1);
            indexWriter.commit();
        }
    }

    @Override
    public void close() {
        Misc.free(indexWriter);
        upcomingTableTxn = -1L;
        super.close();
    }

    public IndexWriter getIndexWriter() {
        return indexWriter;
    }

    @Override
    public void merge(
            long appendOffsetRowCount,
            FrameColumn sourceColumn1,
            long source1Lo,
            long source1Hi,
            FrameColumn sourceColumn2,
            long source2Lo,
            long source2Hi,
            long mergeIndexAddr,
            long mergeIndexRows,
            int commitMode
    ) {
        super.merge(
                appendOffsetRowCount,
                sourceColumn1,
                source1Lo,
                source1Hi,
                sourceColumn2,
                source2Lo,
                source2Hi,
                mergeIndexAddr,
                mergeIndexRows,
                commitMode
        );
        // A merged row keeps its key but lands at a new row, so the index has to be told where it went. A merge
        // writes through the column's mapping, so its keys are read back from there.
        if (mergeIndexRows > 0) {
            final int shl = ColumnType.pow2SizeOf(getColumnType());
            final long offset = (appendOffsetRowCount - getColumnTop()) << shl;
            indexWrittenRows(appendOffsetRowCount, mergeIndexRows, mapWritable(offset + (mergeIndexRows << shl)) + offset);
        }
    }

    public void ofRW(
            Path partitionPath,
            CharSequence columnName,
            long columnTxn,
            int columnType,
            int indexBlockCapacity,
            byte indexType,
            long columnTop,
            int columnIndex,
            boolean isEmpty
    ) {
        super.ofRW(partitionPath, columnName, columnTxn, columnType, columnTop, columnIndex);
        this.upcomingTableTxn = -1L;
        try {
            if (indexWriter == null || this.indexType != indexType) {
                if (indexWriter != null) {
                    Misc.free(indexWriter);
                }
                this.indexType = indexType;
                this.indexWriter = IndexFactory.createWriter(indexType, configuration);
            }
            final boolean isInit;
            if (isEmpty && columnTop > 0 && IndexType.isPosting(indexType)) {
                // On a live existing partition whose row count shrank to (or stayed at) columnTop,
                // an earlier write may already have published a .pk chain and pending seal purges.
                // Preserve any existing .pk instead of unlinking and resetting sealTxn to 0.
                final int plen = partitionPath.size();
                try {
                    isInit = !configuration.getFilesFacade().exists(
                            PostingIndexUtils.keyFileName(partitionPath, columnName, columnTxn)
                    );
                } finally {
                    partitionPath.trimTo(plen);
                }
            } else {
                isInit = isEmpty;
            }
            indexWriter.of(partitionPath, columnName, columnTxn, isInit ? indexBlockCapacity : 0);
        } catch (Throwable e) {
            close();
            throw e;
        }
    }

    // Keep old signature for backward compatibility
    public void ofRW(
            Path partitionPath,
            CharSequence columnName,
            long columnTxn,
            int columnType,
            int indexBlockCapacity,
            long columnTop,
            int columnIndex,
            boolean isEmpty
    ) {
        ofRW(partitionPath, columnName, columnTxn, columnType, indexBlockCapacity, IndexType.BITMAP, columnTop, columnIndex, isEmpty);
    }

    @Override
    public void ofRW(
            Path partitionPath,
            CharSequence columnName,
            long columnTxn,
            int columnType,
            long columnTop,
            int columnIndex
    ) {
        // close to reuse
        closed = false;
        super.close();
        throw new UnsupportedOperationException();
    }

    public void setPartitionContext(long partitionTimestamp, long partitionNameTxn) {
        assert indexWriter != null;
        indexWriter.setPartitionContext(partitionTimestamp, partitionNameTxn);
    }

    @Override
    public void setUpcomingTableTxn(long upcomingTableTxn) {
        this.upcomingTableTxn = upcomingTableTxn;
    }

    /**
     * Publishes index entries for {@code rowCount} rows this column has just written at
     * {@code appendOffsetRowCount}, whose keys are at {@code mappedAddress}.
     */
    private void indexWrittenRows(long appendOffsetRowCount, long rowCount, long mappedAddress) {
        assert rowCount > 0;
        final int shl = ColumnType.pow2SizeOf(getColumnType());
        // Must come BEFORE rollbackConditionally: that call publishes when the index still holds rowids at or above
        // the append offset (an O3 split shrank the partition without resealing the parent), and ofRW's of() has.
        if (upcomingTableTxn >= 0) {
            indexWriter.setNextTxnAtSeal(upcomingTableTxn);
        }
        if (appendOffsetRowCount == getColumnTop()
                && indexWriter instanceof PostingIndexWriter pw
                && pw.hasIndexedRowsAtOrAbove(appendOffsetRowCount)) {
            pw.discardForRebuild();
        } else {
            indexWriter.rollbackConditionally(appendOffsetRowCount);
        }
        for (long i = 0; i < rowCount; i++) {
            indexWriter.add(TableUtils.toIndexKey(Unsafe.getInt(mappedAddress + (i << shl))), appendOffsetRowCount + i);
        }
        indexWriter.setMaxValue(appendOffsetRowCount + rowCount - 1);
        indexWriter.commit();
    }

    // Useful for debugging
    @SuppressWarnings("unused")
    private int keyCount(int key, long size, long mappedAddress) {
        int count = 0;
        for (long i = 0; i < size; i++) {
            if (TableUtils.toIndexKey(Unsafe.getInt(mappedAddress + (i << 2))) == key) {
                count++;
            }
        }
        return count;
    }
}
