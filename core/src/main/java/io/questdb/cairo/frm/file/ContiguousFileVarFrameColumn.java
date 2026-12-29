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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypeDriver;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.frm.FrameColumn;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.Path;

import static io.questdb.cairo.TableUtils.dFile;
import static io.questdb.cairo.TableUtils.iFile;
import static io.questdb.cairo.TableWriter.TIMESTAMP_MERGE_ENTRY_BYTES;

public class ContiguousFileVarFrameColumn implements FrameColumn {
    private static final Log LOG = LogFactory.getLog(ContiguousFileFixFrameColumn.class);
    private static final int MEMORY_TAG = MemoryTag.MMAP_TABLE_WRITER;
    private final FilesFacade ff;
    private final int fileOpts;
    private final boolean mixedIOFlag;
    private final ColumnWriteBuffer writeBuffer = new ColumnWriteBuffer();
    // The least lengths this column knows its two files to have, learnt from the files once per open.
    // See ContiguousFileFixFrameColumn#allocatedBytes.
    private long allocatedAuxBytes;
    private long allocatedDataBytes;
    private long appendOffsetRowCount = -1;
    private long auxFd = -1;
    private long auxMapAddr;
    private long auxMapSize;
    private long auxPreallocStep;
    private boolean closed = false;
    private int columnIndex;
    private long columnTop;
    private int columnType;
    private ColumnTypeDriver columnTypeDriver;
    // Partition's committed physical row count at open time, or -1 to floor used bytes to the file lengths on disk.
    private long committedRowCount = -1;
    private long dataAppendOffsetBytes = -1;
    private long dataFd = -1;
    private long dataMapAddr;
    private long dataMapSize;
    private long dataPreallocStep;
    // Highest byte offsets dirtied through auxMapAddr / dataMapAddr since the last msync or unmap; 0 when clean.
    private long dirtyAuxMapHi;
    private long dirtyDataMapHi;
    // See ContiguousFileFixFrameColumn#isAllocatedBytesKnown.
    private boolean isAllocatedAuxBytesKnown;
    private boolean isAllocatedDataBytesKnown;
    // See ContiguousFileFixFrameColumn#isPartialTrimPending, one per file.
    private boolean isAuxPartialTrimPending;
    // See ContiguousFileFixFrameColumn#isSyncPending, one per file.
    private boolean isAuxSyncPending;
    private boolean isCommittedDataBytesKnown;
    private boolean isDataPartialTrimPending;
    private boolean isDataSyncPending;
    // Set by reserve(): a dedup merge can write more data than the reservation was sized for, see appendData.
    private boolean isDedup;
    private boolean isReadOnly;
    // See ContiguousFileFixFrameColumn#setTrimOnClose.
    private boolean isTrimOnClose;
    // See setReadWindow: the top getColumnTop() reports is capped here, while columnTop stays the file's own.
    private long logicalRowHi = Long.MAX_VALUE;
    private long mapRowHi;
    private long maxPreallocSize;
    private RecycleBin<FrameColumn> recycleBin;
    // See ContiguousFileFixFrameColumn#usedBytes, one per file.
    private long usedAuxBytes;
    private long usedDataBytes;

    public ContiguousFileVarFrameColumn(CairoConfiguration configuration) {
        this.ff = configuration.getFilesFacade();
        this.fileOpts = configuration.getWriterFileOpenOpts();
        this.mixedIOFlag = configuration.isWriterMixedIOEnabled();
    }

    @Override
    public void addTop(long value) {
        this.columnTop += value;
    }

    @Override
    public void append(long appendOffsetRowCount, FrameColumn sourceColumn, long sourceLo, long sourceHi, int commitMode) {
        final int sourceStorageType = sourceColumn.getStorageType();
        if (sourceStorageType != COLUMN_CONTIGUOUS_FILE && sourceStorageType != COLUMN_MEMORY) {
            throw new UnsupportedOperationException();
        }

        // The source's mappings are asked for by logical row, top included.
        final long sourceRowHi = sourceHi;
        // Each side offsets by its OWN column top: a column whose data starts at a top does not hold the rows below it.
        sourceLo -= sourceColumn.getColumnTop();
        sourceHi -= sourceColumn.getColumnTop();
        appendOffsetRowCount -= columnTop;

        assert sourceLo >= 0;
        assert sourceHi >= 0;
        assert appendOffsetRowCount >= 0;

        if (sourceHi <= sourceLo) {
            return;
        }

        // Either source hands its aux vector over as the address of its row 0: a memory source already is one, and a
        // file source maps itself - once for the whole extent when its frame keeps it open, so a plan does not map it
        // per action.
        final boolean isFileSource = sourceStorageType == COLUMN_CONTIGUOUS_FILE;
        final long srcAuxAddr = sourceColumn.getContiguousAuxAddr(isFileSource ? sourceRowHi : sourceHi);
        final long targetDataOffset = getDataAppendOffsetBytes(appendOffsetRowCount);
        final long srcDataOffset = columnTypeDriver.getDataVectorOffset(srcAuxAddr, sourceLo);
        assert (sourceLo == 0 && srcDataOffset == 0) || (sourceLo > 0 && srcDataOffset >= columnTypeDriver.getDataVectorMinEntrySize() && srcDataOffset < TableUtils.MAX_VAR_COLUMN_DATA_SIZE);
        final long srcDataSize = columnTypeDriver.getDataVectorSize(srcAuxAddr, sourceLo, sourceHi - 1);

        if (srcDataSize > 0) {
            assert srcDataSize < TableUtils.MAX_VAR_COLUMN_DATA_SIZE;
            appendData(sourceColumn, isFileSource, isFileSource ? sourceRowHi : sourceHi, srcDataOffset, srcDataSize, targetDataOffset, commitMode);
        }

        final long dstAuxOffset = columnTypeDriver.getAuxVectorOffset(appendOffsetRowCount);
        final long dstAuxSize = columnTypeDriver.getAuxVectorSize(sourceHi - sourceLo);
        if (mixedIOFlag) {
            if (!isAllocatedAuxBytesKnown) {
                // See ContiguousFileFixFrameColumn#append: reserve() ran through an earlier open of this file.
                ensureAuxAllocated(dstAuxOffset + dstAuxSize);
            }
            assertAuxWriteReserved(dstAuxOffset + dstAuxSize);
            writeShiftedAux(srcDataOffset - targetDataOffset, srcAuxAddr, sourceLo, sourceHi, appendOffsetRowCount);
        } else {
            final long dstAuxAddr = mapAuxWritable(dstAuxOffset + dstAuxSize) + dstAuxOffset;
            columnTypeDriver.shiftCopyAuxVector(
                    srcDataOffset - targetDataOffset,
                    srcAuxAddr,
                    sourceLo,
                    sourceHi - 1, // inclusive
                    dstAuxAddr,
                    dstAuxSize
            );
        }
        markAuxWritten(commitMode, dstAuxOffset + dstAuxSize, !mixedIOFlag);

        this.appendOffsetRowCount = appendOffsetRowCount + (sourceHi - sourceLo);
        this.dataAppendOffsetBytes = targetDataOffset + srcDataSize;
    }

    /**
     * Copies one contiguous run of the source's DATA vector to {@code targetDataOffset} in this column's data file.
     *
     * @param sourceRowHi the row the source's mapping is asked to reach: logical, top included, for a file source
     */
    private void appendData(
            FrameColumn sourceColumn,
            boolean isFileSource,
            long sourceRowHi,
            long srcDataOffset,
            long srcDataSize,
            long targetDataOffset,
            int commitMode
    ) {
        if (mixedIOFlag) {
            // reserve() allocated the plan's full extent before this positioned write; mixed I/O needs no target
            // mapping. Only a file source has an fd to copy from, so only it takes the kernel's fd-to-fd path.
            if (!isAllocatedDataBytesKnown || isDedup) {
                // See ContiguousFileFixFrameColumn#append: reserve() ran through an earlier open of this file.
                // On a dedup table, reserve() sizes the data as the sources' bytes, but a dedup merge earlier in the
                // plan writes one incoming value once per pre-existing duplicate key and can outgrow that, so grow
                // the file here rather than fail. A single compare when the reservation does cover the write.
                ensureDataAllocated(targetDataOffset + srcDataSize);
            }
            assertDataWriteReserved(targetDataOffset + srcDataSize);
            if (isFileSource) {
                final long sourceFd = sourceColumn.getPrimaryFd();
                if (ff.copyData(sourceFd, dataFd, srcDataOffset, targetDataOffset, srcDataSize) != srcDataSize) {
                    throw CairoException.critical(ff.errno()).put("Cannot copy data [fd=").put(dataFd)
                            .put(", destOffset=").put(targetDataOffset)
                            .put(", size=").put(srcDataSize)
                            .put(", fileSize=").put(ff.length(dataFd))
                            .put(", srcFd=").put(sourceFd)
                            .put(", srcOffset=").put(srcDataOffset)
                            .put(", srcFileSize=").put(ff.length(sourceFd))
                            .put(']');
                }
            } else {
                ColumnWriteBuffer.write(ff, dataFd, sourceColumn.getContiguousDataAddr(sourceRowHi) + srcDataOffset, srcDataSize, targetDataOffset);
            }
        } else {
            final long srcDataAddress = sourceColumn.getContiguousDataAddr(sourceRowHi) + srcDataOffset;
            final long dstDataAddress = mapDataWritable(targetDataOffset + srcDataSize) + targetDataOffset;
            Vect.memcpy(dstDataAddress, srcDataAddress, srcDataSize);
        }
        markDataWritten(commitMode, targetDataOffset + srcDataSize, !mixedIOFlag);
    }

    @Override
    public void appendNulls(long rowCount, long sourceColumnTop, int commitMode) {
        rowCount -= columnTop;
        assert rowCount >= 0;

        if (sourceColumnTop > 0) {
            long targetDataOffset = getDataAppendOffsetBytes(rowCount);
            long srcDataSize = sourceColumnTop * columnTypeDriver.getDataVectorMinEntrySize();
            if (srcDataSize > 0) {
                // Set nulls in variable file
                final long targetDataMemAddr = mapDataWritable(targetDataOffset + srcDataSize) + targetDataOffset;
                columnTypeDriver.setDataVectorEntriesToNull(targetDataMemAddr, sourceColumnTop);
                markDataWritten(commitMode, targetDataOffset + srcDataSize, true);

                // Cache the new data append offset
                this.appendOffsetRowCount = rowCount + sourceColumnTop;
                this.dataAppendOffsetBytes = targetDataOffset + srcDataSize;
            }

            // Set pointers to nulls
            long srcAuxSize = columnTypeDriver.getAuxVectorSize(sourceColumnTop);
            long dstAuxOffset = columnTypeDriver.getAuxVectorSize(rowCount);
            final long targetAuxMemAddr = mapAuxWritable(dstAuxOffset + srcAuxSize) + dstAuxOffset;
            // We need to write pointer to nulls in aux vector.
            // If the destination is empty (0 rows) and we need to write 1 null
            // then we need to write value -1 to offset 0 (targetDataOffset) in data vector
            // and value 4 (targetDataOffset + columnTypeDriver.getDataVectorMinEntrySize()) at offset 8 (dstAuxOffset) at aux vector.
            columnTypeDriver.setPartAuxVectorNull(
                    targetAuxMemAddr,
                    targetDataOffset + columnTypeDriver.getDataVectorMinEntrySize(),
                    sourceColumnTop
            );
            markAuxWritten(commitMode, dstAuxOffset + srcAuxSize, true);
        }
    }

    @Override
    public void close() {
        if (!closed) {
            Throwable failure = null;
            // See ContiguousFileFixFrameColumn#close.
            isAuxSyncPending = false;
            isDataSyncPending = false;
            dirtyAuxMapHi = 0;
            dirtyDataMapHi = 0;
            try {
                if (auxMapAddr != 0) {
                    final long addr = auxMapAddr;
                    final long size = auxMapSize;
                    auxMapAddr = 0;
                    auxMapSize = 0;
                    try {
                        ff.munmap(addr, size, MEMORY_TAG);
                    } catch (Throwable th) {
                        failure = th;
                    }
                }

                if (dataMapAddr != 0) {
                    final long addr = dataMapAddr;
                    final long size = dataMapSize;
                    dataMapAddr = 0;
                    dataMapSize = 0;
                    try {
                        ff.munmap(addr, size, MEMORY_TAG);
                    } catch (Throwable th) {
                        failure = Misc.foldCleanupFailurePreferringError(failure, th);
                    }
                }

                if (isTrimOnClose && failure == null) {
                    try {
                        final boolean isDataTrimSafe = dataFd != -1 && isAllocatedDataBytesKnown
                                && ensureCommittedDataBytesKnown();
                        if (auxFd != -1) {
                            // After the munmaps above; see ContiguousFileFixFrameColumn#close.
                            ContiguousFileFixFrameColumn.trimUnused(ff, auxFd, allocatedAuxBytes, usedAuxBytes, isAuxPartialTrimPending, columnIndex);
                        }
                        if (isDataTrimSafe) {
                            ContiguousFileFixFrameColumn.trimUnused(ff, dataFd, allocatedDataBytes, usedDataBytes, isDataPartialTrimPending, columnIndex);
                        }
                    } catch (Throwable th) {
                        failure = Misc.foldCleanupFailurePreferringError(failure, th);
                    }
                }

                if (auxFd != -1) {
                    final long fd = auxFd;
                    auxFd = -1;
                    try {
                        ff.close(fd);
                    } catch (Throwable th) {
                        failure = Misc.foldCleanupFailurePreferringError(failure, th);
                    }
                }
                if (dataFd != -1) {
                    final long fd = dataFd;
                    dataFd = -1;
                    try {
                        ff.close(fd);
                    } catch (Throwable th) {
                        failure = Misc.foldCleanupFailurePreferringError(failure, th);
                    }
                }
            } finally {
                isAuxPartialTrimPending = false;
                isDataPartialTrimPending = false;
                isTrimOnClose = false;
                committedRowCount = -1;
                isCommittedDataBytesKnown = false;
                maxPreallocSize = 0;
                auxPreallocStep = 0;
                dataPreallocStep = 0;
                writeBuffer.close();
                closed = true;
            }

            if (recycleBin != null && !recycleBin.isClosed()) {
                appendOffsetRowCount = 0;
                dataAppendOffsetBytes = 0;
                recycleBin.put(this);
            }
            CairoException.rethrowCleanupFailure(failure);
        }
    }

    @Override
    public int getColumnIndex() {
        return columnIndex;
    }

    @Override
    public long getColumnTop() {
        return Math.min(columnTop, logicalRowHi);
    }

    @Override
    public int getColumnType() {
        return columnType;
    }

    @Override
    public long getContiguousAuxAddr(long rowHi) {
        if (rowHi <= columnTop) {
            return 0;
        }

        mapAllRows(rowHi);
        return auxMapAddr;
    }

    @Override
    public long getContiguousDataAddr(long rowHi) {
        if (rowHi <= columnTop) {
            return 0;
        }

        mapAllRows(rowHi);
        return dataMapAddr;
    }

    @Override
    public long getPrimaryFd() {
        return dataFd;
    }

    @Override
    public long getSecondaryFd() {
        return auxFd;
    }

    @Override
    public int getStorageType() {
        return COLUMN_CONTIGUOUS_FILE;
    }

    @Override
    public boolean isSyncPending() {
        return isAuxSyncPending || isDataSyncPending;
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
        // The target offsets by its OWN column top, exactly as append does; each SOURCE does the same in
        // rowZeroAuxAddr below.
        appendOffsetRowCount -= columnTop;

        assert appendOffsetRowCount >= 0;
        // Not an equality: a deduplicating commit drops rows, so the index is SHORTER than both sides added together.
        assert mergeIndexRows <= (source1Hi - source1Lo) + (source2Hi - source2Lo);

        if (mergeIndexRows == 0) {
            return;
        }

        // Only the DATA side can carry a column top - the O3 side is a batch this commit is writing now, so
        // every row of it exists. When the slice reaches below that top the top-aware kernel takes the top
        // directly and emits this type's NULL for the rows underneath.
        final long src1Top = sourceColumn1.getColumnTop();
        final boolean readsBelowTop = source1Lo < source1Hi && source1Lo < src1Top;
        // Both vectors are addressed from ROW 0 and BYTE 0 of their own column: the merge index carries absolute row
        // ids, and an aux entry carries an absolute data offset, so neither side is relative to the slice being read.
        final long src1AuxAddr = readsBelowTop
                ? sourceColumn1.getContiguousAuxAddr(source1Hi)
                : rowZeroAuxAddr(sourceColumn1, source1Lo, source1Hi);
        final long src2AuxAddr = rowZeroAuxAddr(sourceColumn2, source2Lo, source2Hi);
        final long src1DataAddr = source1Lo < source1Hi ? sourceColumn1.getContiguousDataAddr(source1Hi) : 0;
        final long src2DataAddr = source2Lo < source2Hi ? sourceColumn2.getContiguousDataAddr(source2Hi) : 0;

        final long dataSize;
        if (mergeIndexRows == (source1Hi - source1Lo) + (source2Hi - source2Lo)) {
            // The index kept every row of both sides, which only a non-deduplicating index does. Then each row is
            // written out exactly once and carries its own bytes with it, so the merged image is as long as the two
            // slices put together - the interleaving moves bytes around but creates none.
            final long belowTopRows = readsBelowTop ? Math.min(source1Hi, src1Top) - source1Lo : 0;
            dataSize = (readsBelowTop
                    ? sourceDataSize(src1AuxAddr, Math.max(source1Lo, src1Top) - src1Top, source1Hi - src1Top)
                      + belowTopRows * columnTypeDriver.getDataVectorMinEntrySize()
                    : sourceDataSize(src1AuxAddr, source1Lo, source1Hi))
                    + sourceDataSize(src2AuxAddr, source2Lo, source2Hi);
        } else if (!readsBelowTop) {
            // A shorter index means a DEDUP commit dropped rows, and then the sum above is not an upper bound: a
            // dedup index emits one entry per DATA row and an entry whose key collided carries the INCOMING row's
            // id, so N pre-existing duplicate keys select the same incoming value N times. The sizing has to walk
            // the index, exactly as the classic O3 path's dedupMergeVarColumnSize does - same native, same
            // convention: bit 63 of an entry picks the side and the rest is a row id into that side's row-zero
            // aux vector.
            dataSize = columnTypeDriver.dedupMergeVarColumnSize(mergeIndexAddr, mergeIndexRows, src1AuxAddr, src2AuxAddr);
        } else {
            dataSize = dedupMergedDataSizeBelowTop(mergeIndexAddr, mergeIndexRows, src1AuxAddr, src1Top, src2AuxAddr);
        }
        final long targetDataOffset = getDataAppendOffsetBytes(appendOffsetRowCount);
        final long dstAuxOffset = columnTypeDriver.getAuxVectorOffset(appendOffsetRowCount);
        final long dstAuxSize = columnTypeDriver.getAuxVectorSize(mergeIndexRows);

        final long dstAuxAddr = mapAuxWritable(dstAuxOffset + dstAuxSize) + dstAuxOffset;
        // The kernel writes ABSOLUTE data offsets into the aux entries and addresses its writes by the same value,
        // so it is handed the address of byte 0 of the data file - which is what the column's mapping starts at.
        final long dstDataBase = dataSize > 0 ? mapDataWritable(targetDataOffset + dataSize) : 0;
        final long dstDataAddr = dataSize > 0 ? dstDataBase + targetDataOffset : 0;
        if (readsBelowTop) {
            columnTypeDriver.o3ColumnMergeWithTop(
                    mergeIndexAddr,
                    mergeIndexRows,
                    src1Top,
                    src1AuxAddr,
                    src1DataAddr,
                    src2AuxAddr,
                    src2DataAddr,
                    dstAuxAddr,
                    dstDataBase,
                    targetDataOffset
            );
        } else {
            columnTypeDriver.o3ColumnMerge(
                    mergeIndexAddr,
                    mergeIndexRows,
                    src1AuxAddr,
                    src1DataAddr,
                    src2AuxAddr,
                    src2DataAddr,
                    dstAuxAddr,
                    dstDataBase,
                    targetDataOffset
            );
        }

        markAuxWritten(commitMode, dstAuxOffset + dstAuxSize, true);
        if (dstDataAddr != 0) {
            markDataWritten(commitMode, targetDataOffset + dataSize, true);
        }

        this.appendOffsetRowCount = appendOffsetRowCount + mergeIndexRows;
        this.dataAppendOffsetBytes = targetDataOffset + dataSize;
    }

    public void ofRO(Path partitionPath, CharSequence columnName, long columnTxn, int columnType, long columnTop, int columnIndex, boolean isEmpty) {
        assert auxFd == -1;
        closed = false;
        int plen = partitionPath.size();

        try {
            this.columnType = columnType;
            this.columnTypeDriver = ColumnType.getDriver(columnType);
            this.columnTop = columnTop;
            this.columnIndex = columnIndex;
            this.appendOffsetRowCount = -1;
            this.dataAppendOffsetBytes = -1;
            // A pooled column must not carry the previous owner's window into this open.
            this.logicalRowHi = Long.MAX_VALUE;
            this.mapRowHi = 0;

            if (!isEmpty) {
                dFile(partitionPath, columnName, columnTxn);
                this.dataFd = TableUtils.openRO(ff, partitionPath.$(), LOG);
                partitionPath.trimTo(plen);
                iFile(partitionPath, columnName, columnTxn);
                this.auxFd = TableUtils.openRO(ff, partitionPath.$(), LOG);
            }
            this.isReadOnly = true;
            this.committedRowCount = -1;
            this.isCommittedDataBytesKnown = false;
            this.dirtyAuxMapHi = 0;
            this.dirtyDataMapHi = 0;
        } catch (Exception e) {
            close();
            throw e;
        } finally {
            partitionPath.trimTo(plen);
        }
    }

    public void ofRW(Path partitionPath, CharSequence columnName, long columnTxn, int columnType, long columnTop, int columnIndex) {
        assert auxFd == -1;
        closed = false;
        int plen = partitionPath.size();
        allocatedAuxBytes = 0;
        allocatedDataBytes = 0;
        isAllocatedAuxBytesKnown = false;
        isAllocatedDataBytesKnown = false;
        isAuxPartialTrimPending = false;
        isDataPartialTrimPending = false;
        isDedup = false;
        usedAuxBytes = 0;
        usedDataBytes = 0;
        dirtyAuxMapHi = 0;
        dirtyDataMapHi = 0;
        committedRowCount = -1;
        isCommittedDataBytesKnown = false;
        maxPreallocSize = 0;
        auxPreallocStep = 0;
        dataPreallocStep = 0;

        try {
            // Negative col top means column does not exist in the partition.
            // Create it.
            this.columnType = columnType;
            this.columnTypeDriver = ColumnType.getDriver(columnType);
            this.columnTop = columnTop;
            this.columnIndex = columnIndex;
            this.appendOffsetRowCount = -1;
            this.dataAppendOffsetBytes = -1;
            // A pooled column must not carry the previous owner's window into this open.
            this.logicalRowHi = Long.MAX_VALUE;
            this.mapRowHi = 0;

            dFile(partitionPath, columnName, columnTxn);
            this.dataFd = TableUtils.openRW(ff, partitionPath.$(), LOG, fileOpts);
            partitionPath.trimTo(plen);
            iFile(partitionPath, columnName, columnTxn);
            this.auxFd = TableUtils.openRW(ff, partitionPath.$(), LOG, fileOpts);
            this.isReadOnly = false;
        } catch (Throwable e) {
            close();
            throw e;
        } finally {
            partitionPath.trimTo(plen);
        }
    }

    @Override
    public void resetReservation(boolean isTrimUnused) {
        // See ContiguousFileFixFrameColumn#resetReservation.
        try {
            if (isTrimUnused) {
                trimUnusedReservation();
            }
        } finally {
            allocatedAuxBytes = 0;
            allocatedDataBytes = 0;
            usedAuxBytes = 0;
            usedDataBytes = 0;
            isAllocatedAuxBytesKnown = false;
            isAllocatedDataBytesKnown = false;
            isAuxPartialTrimPending = false;
            isDataPartialTrimPending = false;
            isTrimOnClose = false;
            committedRowCount = -1;
            isCommittedDataBytesKnown = false;
            maxPreallocSize = 0;
            auxPreallocStep = 0;
            dataPreallocStep = 0;
        }
    }

    @Override
    public void reserve(long rowLo, long rowHi, long dataBytes, boolean isDedup) {
        this.isDedup = isDedup;
        final long rows = rowHi - columnTop;
        if (rows > 0) {
            final long auxSize = columnTypeDriver.getAuxVectorSize(rows);
            if (mixedIOFlag) {
                ensureAuxAllocated(auxSize);
            } else {
                mapAuxWritable(auxSize);
            }
        }
        if (dataBytes > 0) {
            // The data file grows from wherever the rows already in it end, which the aux vector says.
            final long dataOffset = getDataAppendOffsetBytes(Math.max(0, rowLo - columnTop));
            if (mixedIOFlag) {
                ensureDataAllocated(dataOffset + dataBytes);
            } else {
                mapDataWritable(dataOffset + dataBytes);
            }
        }
    }

    @Override
    public void setCommittedRowCount(long rowCount) {
        if (!isReadOnly) {
            this.committedRowCount = rowCount;
            this.isCommittedDataBytesKnown = false;
        }
    }

    @Override
    public void setMaxPreallocSize(long maxPreallocSize) {
        this.maxPreallocSize = Math.max(0, maxPreallocSize);
    }

    @Override
    public void setReadWindow(long logicalRowHi, long mapRowHi) {
        this.logicalRowHi = logicalRowHi;
        this.mapRowHi = mapRowHi;
    }

    public void setRecycleBin(RecycleBin<FrameColumn> recycleBin) {
        assert this.recycleBin == null;
        this.recycleBin = recycleBin;
    }

    @Override
    public void setTrimOnClose(boolean isTrimOnClose) {
        this.isTrimOnClose = isTrimOnClose && !isReadOnly;
    }

    @Override
    public void sync() {
        // See ContiguousFileFixFrameColumn#sync.
        if (isDataSyncPending) {
            if (!ff.isSyncfsFileSystemWide()) {
                syncDataMapped();
            }
            ff.fsync(dataFd);
            isDataSyncPending = false;
        }
        if (isAuxSyncPending) {
            if (!ff.isSyncfsFileSystemWide()) {
                syncAuxMapped();
            }
            ff.fsync(auxFd);
            isAuxSyncPending = false;
        }
    }

    @Override
    public void syncMapped() {
        // Flush data (.d) before aux (.i) so offsets never become durable ahead of their payload.
        syncDataMapped();
        syncAuxMapped();
    }

    @Override
    public boolean hasUnusedReservation() {
        if (isReadOnly) {
            return false;
        }
        if (auxFd != -1 && isAllocatedAuxBytesKnown
                && (allocatedAuxBytes > Files.ceilPageSize(usedAuxBytes) || isAuxPartialTrimPending)) {
            return true;
        }
        if (dataFd != -1 && isAllocatedDataBytesKnown
                && (isDataPartialTrimPending || allocatedDataBytes > Files.ceilPageSize(usedDataBytes))) {
            return ensureCommittedDataBytesKnown()
                    && (isDataPartialTrimPending || allocatedDataBytes > Files.ceilPageSize(usedDataBytes));
        }
        return false;
    }

    @Override
    public void trimUnusedReservation() {
        if (!isReadOnly) {
            final boolean isDataTrimSafe = dataFd != -1 && isAllocatedDataBytesKnown && ensureCommittedDataBytesKnown();
            if (auxFd != -1 && isAllocatedAuxBytesKnown) {
                final long trimmedAux = Files.ceilPageSize(usedAuxBytes);
                if (allocatedAuxBytes > trimmedAux || isAuxPartialTrimPending) {
                    if (auxMapAddr != 0) {
                        final long addr = auxMapAddr;
                        final long size = auxMapSize;
                        auxMapAddr = 0;
                        auxMapSize = 0;
                        dirtyAuxMapHi = 0;
                        ff.munmap(addr, size, MEMORY_TAG);
                    }
                    if (ContiguousFileFixFrameColumn.trimUnused(ff, auxFd, allocatedAuxBytes, usedAuxBytes, isAuxPartialTrimPending, columnIndex)) {
                        allocatedAuxBytes = Math.min(allocatedAuxBytes, trimmedAux);
                        isAuxPartialTrimPending = false;
                    }
                }
            }
            if (isDataTrimSafe) {
                final long trimmedData = Files.ceilPageSize(usedDataBytes);
                if (allocatedDataBytes > trimmedData || isDataPartialTrimPending) {
                    if (dataMapAddr != 0) {
                        final long addr = dataMapAddr;
                        final long size = dataMapSize;
                        dataMapAddr = 0;
                        dataMapSize = 0;
                        dirtyDataMapHi = 0;
                        ff.munmap(addr, size, MEMORY_TAG);
                    }
                    if (ContiguousFileFixFrameColumn.trimUnused(ff, dataFd, allocatedDataBytes, usedDataBytes, isDataPartialTrimPending, columnIndex)) {
                        allocatedDataBytes = Math.min(allocatedDataBytes, trimmedData);
                        isDataPartialTrimPending = false;
                    }
                }
            }
        }
    }

    /**
     * The exact byte length of the merged data vector for a DEDUP index whose data side reaches BELOW its column
     * top. {@link ColumnTypeDriver#dedupMergeVarColumnSize} cannot size that shape: it addresses the data side by
     * absolute row id, and the rows under the top have no aux entry to address. The top-aware kernel writes this
     * type's NULL for them instead, which costs {@link ColumnTypeDriver#getDataVectorMinEntrySize()} bytes each -
     * the same per-row price the non-dedup branch above charges for them.
     */
    private long dedupMergedDataSizeBelowTop(
            long mergeIndexAddr,
            long mergeIndexRows,
            long src1AuxAddr,
            long src1Top,
            long src2AuxAddr
    ) {
        final long nullSize = columnTypeDriver.getDataVectorMinEntrySize();
        long dataSize = 0;
        for (long i = 0; i < mergeIndexRows; i++) {
            // An index entry is a (timestamp, row id) pair; bit 63 of the row id is set when the row comes from the
            // DATA column and clear when it comes from the O3 batch.
            final long rowId = Unsafe.getUnsafe().getLong(mergeIndexAddr + i * TIMESTAMP_MERGE_ENTRY_BYTES + Long.BYTES);
            if (rowId < 0) {
                // The data side's aux vector is addressed from ITS row zero, which is the column top's row.
                final long storageRow = (rowId & Long.MAX_VALUE) - src1Top;
                dataSize += storageRow < 0 ? nullSize : columnTypeDriver.getDataVectorSize(src1AuxAddr, storageRow, storageRow);
            } else {
                dataSize += columnTypeDriver.getDataVectorSize(src2AuxAddr, rowId, rowId);
            }
        }
        return dataSize;
    }

    /**
     * Makes the aux file at least {@code size} bytes long; see ContiguousFileFixFrameColumn#ensureAllocated.
     */
    private void ensureAuxAllocated(long size) {
        if (size > allocatedAuxBytes) {
            if (!isAllocatedAuxBytesKnown) {
                final long fileLength = ff.length(auxFd);
                allocatedAuxBytes = Math.max(allocatedAuxBytes, fileLength);
                if (committedRowCount >= 0) {
                    final long committedRows = committedRowCount - columnTop;
                    final long committedAuxBytes = committedRows > 0 ? columnTypeDriver.getAuxVectorSize(committedRows) : 0;
                    usedAuxBytes = Math.max(usedAuxBytes, Math.min(fileLength, committedAuxBytes));
                } else {
                    usedAuxBytes = Math.max(usedAuxBytes, fileLength);
                }
                isAllocatedAuxBytesKnown = true;
            }
            if (size > allocatedAuxBytes) {
                allocateAux(size);
            }
        }
    }

    private boolean ensureCommittedDataBytesKnown() {
        if (!isCommittedDataBytesKnown && committedRowCount >= 0) {
            final long committedRows = committedRowCount - columnTop;
            if (committedRows > 0 && auxFd != -1) {
                if (appendOffsetRowCount == committedRows) {
                    assert dataAppendOffsetBytes >= 0;
                    usedDataBytes = Math.max(usedDataBytes, Math.min(allocatedDataBytes, dataAppendOffsetBytes));
                } else if (appendOffsetRowCount <= committedRows || usedDataBytes < dataAppendOffsetBytes) {
                    try {
                        final long committedDataBytes = columnTypeDriver.getDataVectorSizeAtFromFd(ff, auxFd, committedRows - 1);
                        usedDataBytes = Math.max(usedDataBytes, Math.min(allocatedDataBytes, committedDataBytes));
                    } catch (CairoException e) {
                        // Trim is best-effort: keep the data file untouched if we cannot read the committed floor.
                        LOG.debug().$("could not inspect committed data bytes for trim [auxFd=").$(auxFd)
                                .$(", columnIndex=").$(columnIndex)
                                .$(", committedRows=").$(committedRows)
                                .$(", errno=").$(e.getErrno())
                                .I$();
                        return false;
                    }
                }
            }
            isCommittedDataBytesKnown = true;
        }
        return true;
    }

    /**
     * Makes the data file at least {@code size} bytes long; see ContiguousFileFixFrameColumn#ensureAllocated.
     */
    private void ensureDataAllocated(long size) {
        if (size > allocatedDataBytes) {
            if (!isAllocatedDataBytesKnown) {
                final long fileLength = ff.length(dataFd);
                allocatedDataBytes = Math.max(allocatedDataBytes, fileLength);
                if (committedRowCount < 0) {
                    usedDataBytes = Math.max(usedDataBytes, fileLength);
                    isCommittedDataBytesKnown = true;
                } else {
                    final long committedRows = committedRowCount - columnTop;
                    if (committedRows <= 0) {
                        isCommittedDataBytesKnown = true;
                    } else if (appendOffsetRowCount >= committedRows) {
                        assert dataAppendOffsetBytes >= 0;
                        // No bytes have been written to dataFd while isAllocatedDataBytesKnown is false, so the
                        // cached data append offset at or above committedRows already equals the committed floor.
                        usedDataBytes = Math.max(usedDataBytes, Math.min(fileLength, dataAppendOffsetBytes));
                        isCommittedDataBytesKnown = true;
                    }
                }
                isAllocatedDataBytesKnown = true;
                if (size <= allocatedDataBytes) {
                    return;
                }
            }
            allocateData(size);
        }
    }

    /**
     * Grows the aux file to at least {@code size}, using geometric preallocation when enabled.
     */
    private void allocateAux(long size) {
        final long exactSize = Files.ceilPageSize(size);
        try {
            if (maxPreallocSize > Files.PAGE_SIZE) {
                final long nextStep = ContiguousFileFixFrameColumn.nextPreallocStep(auxPreallocStep, maxPreallocSize);
                final long targetSize = ContiguousFileFixFrameColumn.nextAllocationSize(allocatedAuxBytes, exactSize, nextStep);
                final long result = ContiguousFileFixFrameColumn.allocateRange(ff, auxFd, allocatedAuxBytes, exactSize, targetSize);
                if (result < 0) {
                    allocatedAuxBytes = -result;
                    isAuxPartialTrimPending = true;
                } else {
                    allocatedAuxBytes = result;
                }
                auxPreallocStep = allocatedAuxBytes == targetSize ? nextStep : 0;
            } else {
                allocatedAuxBytes = ContiguousFileFixFrameColumn.allocateRange(ff, auxFd, allocatedAuxBytes, exactSize, exactSize);
            }
        } catch (CairoException e) {
            isAuxPartialTrimPending = true;
            throw e;
        }
    }

    /**
     * Grows the data file to at least {@code size}, using geometric preallocation when enabled.
     */
    private void allocateData(long size) {
        final long exactSize = Files.ceilPageSize(size);
        try {
            if (maxPreallocSize > Files.PAGE_SIZE) {
                final long nextStep = ContiguousFileFixFrameColumn.nextPreallocStep(dataPreallocStep, maxPreallocSize);
                final long targetSize = ContiguousFileFixFrameColumn.nextAllocationSize(allocatedDataBytes, exactSize, nextStep);
                final long result = ContiguousFileFixFrameColumn.allocateRange(ff, dataFd, allocatedDataBytes, exactSize, targetSize);
                if (result < 0) {
                    allocatedDataBytes = -result;
                    isDataPartialTrimPending = true;
                } else {
                    allocatedDataBytes = result;
                }
                dataPreallocStep = allocatedDataBytes == targetSize ? nextStep : 0;
            } else {
                allocatedDataBytes = ContiguousFileFixFrameColumn.allocateRange(ff, dataFd, allocatedDataBytes, exactSize, exactSize);
            }
        } catch (CairoException e) {
            isDataPartialTrimPending = true;
            throw e;
        }
    }

    /**
     * Writable columns only: makes the aux file at least {@code size} bytes long and its one mapping cover all of it,
     * and returns the address of its byte 0; see ContiguousFileFixFrameColumn#mapWritable.
     */
    private long mapAuxWritable(long size) {
        assert !isReadOnly;
        ensureAuxAllocated(size);
        if (auxMapSize < allocatedAuxBytes) {
            auxMapAddr = auxMapAddr == 0
                    ? TableUtils.mapRWNoAlloc(ff, auxFd, allocatedAuxBytes, 0, MEMORY_TAG)
                    : TableUtils.mremap(ff, auxFd, auxMapAddr, auxMapSize, allocatedAuxBytes, Files.MAP_RW, MEMORY_TAG);
            auxMapSize = allocatedAuxBytes;
        }
        return auxMapAddr;
    }

    /**
     * The data-file counterpart of {@link #mapAuxWritable}.
     */
    private long mapDataWritable(long size) {
        assert !isReadOnly;
        ensureDataAllocated(size);
        if (dataMapSize < allocatedDataBytes) {
            dataMapAddr = dataMapAddr == 0
                    ? TableUtils.mapRWNoAlloc(ff, dataFd, allocatedDataBytes, 0, MEMORY_TAG)
                    : TableUtils.mremap(ff, dataFd, dataMapAddr, dataMapSize, allocatedDataBytes, Files.MAP_RW, MEMORY_TAG);
            dataMapSize = allocatedDataBytes;
        }
        return dataMapAddr;
    }

    private long getDataAppendOffsetBytes(long appendOffsetRowCount) {
        // cache repeated calls to this method provided the append offset row count is the same
        if (this.appendOffsetRowCount != appendOffsetRowCount) {
            dataAppendOffsetBytes = columnTypeDriver.getDataVectorSizeAtFromFd(ff, auxFd, appendOffsetRowCount - 1);
            this.appendOffsetRowCount = appendOffsetRowCount;
        }
        return dataAppendOffsetBytes;
    }

    private void assertAuxWriteReserved(long fileOffsetHi) {
        assert isAllocatedAuxBytesKnown;
        assert fileOffsetHi <= allocatedAuxBytes : "positioned aux write exceeds reservation [column=" + columnIndex
                + ", writeHi=" + fileOffsetHi + ", allocated=" + allocatedAuxBytes + ']';
    }

    private void assertDataWriteReserved(long fileOffsetHi) {
        assert isAllocatedDataBytesKnown;
        assert fileOffsetHi <= allocatedDataBytes : "positioned data write exceeds reservation [column=" + columnIndex
                + ", writeHi=" + fileOffsetHi + ", allocated=" + allocatedDataBytes + ']';
    }

    private void mapAllRows(long rowHi) {
        if (!isReadOnly) {
            // Writable columns are not used yet, can be easily implemented if needed
            throw new UnsupportedOperationException("Cannot map writable column");
        }

        final long mapHi = Math.max(rowHi, mapRowHi);
        final long newAuxMemSize = columnTypeDriver.getAuxVectorSize(mapHi - columnTop);
        if (newAuxMemSize <= auxMapSize) {
            // The aux mapping already covers these rows, and the data mapping was sized from it.
            return;
        }

        // Grow both mappings. A kept-open column serves one piece after another, and a later piece - or the next
        // commit's plan, while the frame is cached - can reach higher than the first did. The files only grow at their
        // tails and every caller takes the addresses afresh after this call, so each mapping is remapped bigger.
        auxMapAddr = auxMapAddr == 0
                ? TableUtils.mapRO(ff, auxFd, newAuxMemSize, 0, MEMORY_TAG)
                : TableUtils.mremap(ff, auxFd, auxMapAddr, auxMapSize, newAuxMemSize, Files.MAP_RO, MEMORY_TAG);
        auxMapSize = newAuxMemSize;

        final long newDataMemSize = columnTypeDriver.getDataVectorSize(auxMapAddr, 0, mapHi - columnTop - 1);
        if (newDataMemSize > dataMapSize) {
            dataMapAddr = dataMapAddr == 0
                    ? TableUtils.mapRO(ff, dataFd, newDataMemSize, 0, MEMORY_TAG)
                    : TableUtils.mremap(ff, dataFd, dataMapAddr, dataMapSize, newDataMemSize, Files.MAP_RO, MEMORY_TAG);
            dataMapSize = newDataMemSize;
        }
    }

    /**
     * See ContiguousFileFixFrameColumn#markWritten.
     */
    private void markAuxWritten(int commitMode, long writeHi, boolean isMapped) {
        usedAuxBytes = Math.max(usedAuxBytes, writeHi);
        if (isMapped) {
            dirtyAuxMapHi = Math.max(dirtyAuxMapHi, writeHi);
        }
        if (commitMode == CommitMode.SYNC) {
            isAuxSyncPending = true;
        }
    }

    private void markDataWritten(int commitMode, long writeHi, boolean isMapped) {
        usedDataBytes = Math.max(usedDataBytes, writeHi);
        if (isMapped) {
            dirtyDataMapHi = Math.max(dirtyDataMapHi, writeHi);
        }
        if (commitMode == CommitMode.SYNC) {
            isDataSyncPending = true;
        }
    }

    private void syncAuxMapped() {
        assert !isReadOnly;
        if (auxMapAddr != 0 && dirtyAuxMapHi > 0) {
            ff.msync(auxMapAddr, Math.min(dirtyAuxMapHi, auxMapSize), false);
            dirtyAuxMapHi = 0;
        }
    }

    private void syncDataMapped() {
        assert !isReadOnly;
        if (dataMapAddr != 0 && dirtyDataMapHi > 0) {
            ff.msync(dataMapAddr, Math.min(dirtyDataMapHi, dataMapSize), false);
            dirtyDataMapHi = 0;
        }
    }

    /**
     * The address the source's row 0 WOULD be at in its AUX vector, which is what the merge index's absolute row ids
     * address.
     */
    private long rowZeroAuxAddr(FrameColumn column, long lo, long hi) {
        if (lo >= hi) {
            return 0;
        }
        final long top = column.getColumnTop();
        if (lo < top) {
            throw CairoException.critical(0).put("merge reads below a column top [column=").put(columnIndex)
                    .put(", rowLo=").put(lo)
                    .put(", columnTop=").put(top)
                    .put(']');
        }
        return column.getContiguousAuxAddr(hi) - columnTypeDriver.getAuxVectorOffset(top);
    }

    /**
     * Writes the aux entries of source rows {@code [lo, hi)}, shifted by {@code shift} onto this column's data offsets,
     * at the aux offset of target row {@code appendOffsetRowCount}: shifted into the write buffer and written from
     * there, a buffer's worth of rows at a time. A chunk's aux size counts every entry the chunk needs, so with an N+1
     * aux vector consecutive chunks write their shared boundary entry twice, with the same value.
     */
    private void writeShiftedAux(long shift, long srcAuxAddr, long lo, long hi, long appendOffsetRowCount) {
        long rowsPerChunk = ColumnWriteBuffer.MAX_SIZE >> 3;
        while (rowsPerChunk > 1 && columnTypeDriver.getAuxVectorSize(rowsPerChunk) > ColumnWriteBuffer.MAX_SIZE) {
            rowsPerChunk >>= 1;
        }
        final long buffer = writeBuffer.reserve(columnTypeDriver.getAuxVectorSize(Math.min(hi - lo, rowsPerChunk)));
        for (long chunkLo = lo; chunkLo < hi; chunkLo += rowsPerChunk) {
            final long chunkHi = Math.min(chunkLo + rowsPerChunk, hi);
            final long chunkAuxSize = columnTypeDriver.getAuxVectorSize(chunkHi - chunkLo);
            columnTypeDriver.shiftCopyAuxVector(shift, srcAuxAddr, chunkLo, chunkHi - 1, buffer, chunkAuxSize);
            ColumnWriteBuffer.write(
                    ff,
                    auxFd,
                    buffer,
                    chunkAuxSize,
                    columnTypeDriver.getAuxVectorOffset(appendOffsetRowCount + (chunkLo - lo))
            );
        }
    }

    private long sourceDataSize(long auxAddr, long lo, long hi) {
        return lo < hi ? columnTypeDriver.getDataVectorSize(auxAddr, lo, hi - 1) : 0;
    }
}
