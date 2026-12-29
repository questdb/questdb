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

public class ContiguousFileFixFrameColumn implements FrameColumn {
    public static final int MEMORY_TAG = MemoryTag.MMAP_TABLE_WRITER;
    // Initial step for geometric preallocation on cached columns; doubles per growth up to maxPreallocSize.
    static final long MIN_PREALLOC_STEP = Math.max(Files.PAGE_SIZE, 64 * 1024L);
    private static final Log LOG = LogFactory.getLog(ContiguousFileFixFrameColumn.class);
    protected final FilesFacade ff;
    private final int fileOpts;
    private final boolean mixedIOFlag;
    private final ColumnWriteBuffer writeBuffer = new ColumnWriteBuffer();
    // Introduce a flag to avoid double close, which will lead to very serious consequences.
    protected boolean closed;
    // The least length this column knows its file to have. Every write checks its end against this number instead of
    // asking the file system, and a reserve() ahead of a plan makes the whole plan's writes pass the check without a
    // single fallocate or fstat. Learnt from the file once per open, see isAllocatedBytesKnown.
    private long allocatedBytes;
    private int columnIndex;
    private long columnTop;
    private int columnType;
    // Partition's committed physical row count at open time, or -1 to floor usedBytes to the file length on disk.
    private long committedRowCount = -1;
    // Highest byte offset dirtied through mapAddr since the last msync or unmap; 0 when clean.
    private long dirtyMapHi;
    private long fd = -1;
    // False until the first write of this open asked the file for its length; allocatedBytes means nothing before.
    private boolean isAllocatedBytesKnown;
    // ensureAllocated() sets this when allocateRange() fails or cannot trim a partial extension; triggers trim on eviction/close.
    private boolean isPartialTrimPending;
    private boolean isReadOnly;
    // Set by a write under CommitMode.SYNC, cleared by sync(): the file owes an fsync. Every other commit mode leaves
    // the file to the kernel's writeback, see markWritten.
    private boolean isSyncPending;
    // See setTrimOnClose.
    private boolean isTrimOnClose;
    // See setReadWindow: the top getColumnTop() reports is capped here, while columnTop stays the file's own.
    private long logicalRowHi = Long.MAX_VALUE;
    // One mapping of the file from its byte 0. Read-only columns map the rows they are asked for; writable ones map
    // everything allocated, and grow the same mapping as the file grows, so the writes of a plan - and of the plans
    // after it, while the frame is cached - share one mapping rather than mapping and unmapping each its own slice.
    private long mapAddr;
    private long mapRowHi;
    private long mapSize;
    // Cap for geometric preallocation on cached writable frames; 0 allocates exact page-aligned sizes.
    private long maxPreallocSize;
    // Last geometric growth step applied to this open file; 0 until the first preallocated extension.
    private long preallocStep;
    private RecycleBin<FrameColumn> recycleBin;
    private int shl;
    // The bytes a close has to leave the file: its length when this open learnt it, raised to the end of every write
    // since. What allocatedBytes holds above it, a page rounded, is reservation no write used.
    private long usedBytes;

    public ContiguousFileFixFrameColumn(CairoConfiguration configuration) {
        this.ff = configuration.getFilesFacade();
        this.fileOpts = configuration.getWriterFileOpenOpts();
        this.mixedIOFlag = configuration.isWriterMixedIOEnabled();
    }

    @Override
    public void addTop(long value) {
        assert value >= 0;
        columnTop += value;
    }

    @Override
    public void append(long appendOffsetRowCount, FrameColumn sourceColumn, long sourceLo, long sourceHi, int commitMode) {
        final int sourceStorageType = sourceColumn.getStorageType();
        if (sourceStorageType != COLUMN_CONTIGUOUS_FILE && sourceStorageType != COLUMN_MEMORY) {
            throw new UnsupportedOperationException();
        }

        // The source's mapping is asked for by logical row, top included.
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

        final long size = (sourceHi - sourceLo) << shl;
        final long srcOffset = sourceLo << shl;
        final long dstOffset = appendOffsetRowCount << shl;

        if (mixedIOFlag) {
            // reserve() allocated the plan's full extent before this positioned write; mixed I/O needs no target
            // mapping. Only a file source has an fd to copy from, so only it takes the kernel's fd-to-fd path.
            if (!isAllocatedBytesKnown) {
                // A frame too wide to keep its columns open reserved through an earlier open of this file: learn the
                // length that reservation left, allocating only if it falls short.
                ensureAllocated(dstOffset + size);
            }
            assertWriteReserved(dstOffset + size);
            if (sourceStorageType == COLUMN_CONTIGUOUS_FILE) {
                copyFromFile(sourceColumn, srcOffset, dstOffset, size);
            } else if (sourceColumn.isTimestampIndex()) {
                writeFromTimestampIndex(sourceColumn.getContiguousDataAddr(sourceHi), sourceLo, sourceHi, dstOffset);
            } else {
                ColumnWriteBuffer.write(ff, fd, sourceColumn.getContiguousDataAddr(sourceHi) + srcOffset, size, dstOffset);
            }
            markWritten(commitMode, dstOffset + size, false);
            return;
        }

        // Either source hands its rows over as an address of its row 0: a memory source already is one, and a file
        // source maps itself - once for the whole extent when its frame keeps it open, so a plan does not map it per
        // action.
        final long dstAddress = mapWritable(dstOffset + size) + dstOffset;
        if (sourceColumn.isTimestampIndex()) {
            // The designated timestamp of an O3 frame arrives as the 16-bytes-per-row sorted INDEX
            // rather than as a column, so its rows are de-interleaved out of the index instead of
            // copied.
            Vect.copyFromTimestampIndex(sourceColumn.getContiguousDataAddr(sourceHi), sourceLo, sourceHi - 1, dstAddress);
        } else {
            final long srcAddress = sourceStorageType == COLUMN_CONTIGUOUS_FILE
                    ? sourceColumn.getContiguousDataAddr(sourceRowHi)
                    : sourceColumn.getContiguousDataAddr(sourceHi);
            Vect.memcpy(dstAddress, srcAddress + srcOffset, size);
        }
        markWritten(commitMode, dstOffset + size, true);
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
        // The target offsets by its OWN column top, exactly as append does: a row below the top is not in
        // the file at all, so the top is the difference between the row a caller names and the row the file
        // holds, and it is the column that knows it. Each SOURCE does the same in rowZeroAddr below.
        appendOffsetRowCount -= columnTop;

        assert appendOffsetRowCount >= 0;
        // Not an equality: a deduplicating commit drops rows, so the index is SHORTER than both sides added together.
        assert mergeIndexRows <= (source1Hi - source1Lo) + (source2Hi - source2Lo);

        final long size = mergeIndexRows << shl;

        // The shuffle picks rows by the ABSOLUTE row id the merge index carries, so each source is
        // addressed from ITS row 0 and the index does the rest. The designated timestamp reads neither
        // source: the merge index was built out of both sides' timestamps and already holds the answer.
        final boolean isTimestamp = sourceColumn2.isTimestampIndex();
        // Only the DATA side can carry a column top.
        final long src1Top = isTimestamp ? 0 : sourceColumn1.getColumnTop();
        final boolean readsBelowTop = source1Lo < source1Hi && source1Lo < src1Top;
        final long src1Address = isTimestamp ? 0
                : readsBelowTop
                  // UNBIASED: the file's first stored row IS logical row src1Top, and the kernel does the
                  // subtraction itself.
                  ? sourceColumn1.getContiguousDataAddr(source1Hi)
                  : rowZeroAddr(sourceColumn1, source1Lo, source1Hi);
        final long src2Address = isTimestamp ? 0 : rowZeroAddr(sourceColumn2, source2Lo, source2Hi);
        final long dstAddress = mapWritable((appendOffsetRowCount << shl) + size) + (appendOffsetRowCount << shl);
        long nullValueAddress = 0;
        try {
            if (isTimestamp) {
                Vect.oooCopyIndex(mergeIndexAddr, mergeIndexRows, dstAddress);
            } else if (readsBelowTop) {
                // One element wide, holding this type's NULL pattern - one kernel per width covers every
                // fixed type that way.
                nullValueAddress = Unsafe.malloc(1L << shl, MemoryTag.NATIVE_O3);
                TableUtils.setNull(columnType, nullValueAddress, 1);
                mergeShuffleWithTop(
                        src1Address,
                        src2Address,
                        dstAddress,
                        mergeIndexAddr,
                        mergeIndexRows,
                        src1Top,
                        nullValueAddress,
                        shl
                );
            } else {
                mergeShuffle(src1Address, src2Address, dstAddress, mergeIndexAddr, mergeIndexRows, shl);
            }
            markWritten(commitMode, (appendOffsetRowCount << shl) + size, true);
        } finally {
            if (nullValueAddress != 0) {
                Unsafe.free(nullValueAddress, 1L << shl, MemoryTag.NATIVE_O3);
            }
        }
    }

    private long rowZeroAddr(FrameColumn column, long lo, long hi) {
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
        return column.getContiguousDataAddr(hi) - (top << shl);
    }

    private static void mergeShuffle(long src1, long src2, long dst, long mergeIndexAddr, long rows, int shl) {
        switch (shl) {
            case 0 -> Vect.mergeShuffle8Bit(src1, src2, dst, mergeIndexAddr, rows);
            case 1 -> Vect.mergeShuffle16Bit(src1, src2, dst, mergeIndexAddr, rows);
            case 2 -> Vect.mergeShuffle32Bit(src1, src2, dst, mergeIndexAddr, rows);
            case 3 -> Vect.mergeShuffle64Bit(src1, src2, dst, mergeIndexAddr, rows);
            case 4 -> Vect.mergeShuffle128Bit(src1, src2, dst, mergeIndexAddr, rows);
            case 5 -> Vect.mergeShuffle256Bit(src1, src2, dst, mergeIndexAddr, rows);
            default ->
                    throw CairoException.critical(0).put("unsupported column width for merge [shl=").put(shl).put(']');
        }
    }

    /**
     * The column-top aware counterpart of {@link #mergeShuffle}.
     */
    private static void mergeShuffleWithTop(
            long src1,
            long src2,
            long dst,
            long mergeIndexAddr,
            long rows,
            long srcDataTop,
            long pNullValue,
            int shl
    ) {
        switch (shl) {
            case 0 -> Vect.mergeShuffle8BitWithTop(src1, src2, dst, mergeIndexAddr, rows, srcDataTop, pNullValue);
            case 1 -> Vect.mergeShuffle16BitWithTop(src1, src2, dst, mergeIndexAddr, rows, srcDataTop, pNullValue);
            case 2 -> Vect.mergeShuffle32BitWithTop(src1, src2, dst, mergeIndexAddr, rows, srcDataTop, pNullValue);
            case 3 -> Vect.mergeShuffle64BitWithTop(src1, src2, dst, mergeIndexAddr, rows, srcDataTop, pNullValue);
            case 4 -> Vect.mergeShuffle128BitWithTop(src1, src2, dst, mergeIndexAddr, rows, srcDataTop, pNullValue);
            case 5 -> Vect.mergeShuffle256BitWithTop(src1, src2, dst, mergeIndexAddr, rows, srcDataTop, pNullValue);
            default ->
                    throw CairoException.critical(0).put("unsupported column width for merge [shl=").put(shl).put(']');
        }
    }

    @Override
    public void appendNulls(long rowCount, long sourceColumnTop, int commitMode) {
        rowCount -= columnTop;
        assert rowCount >= 0;
        assert sourceColumnTop >= 0;

        if (sourceColumnTop > 0) {
            final long mappedAddress = mapWritable((rowCount + sourceColumnTop) << shl) + (rowCount << shl);
            TableUtils.setNull(columnType, mappedAddress, sourceColumnTop);
            markWritten(commitMode, (rowCount + sourceColumnTop) << shl, true);
        }
    }

    @Override
    public void close() {
        if (!closed) {
            Throwable failure = null;
            // A flush still owed here is either the frame's to do - FrameImpl#releaseColumn noted it before this
            // close - or belongs to a write being abandoned.
            isSyncPending = false;
            dirtyMapHi = 0;
            try {
                if (mapAddr != 0) {
                    final long addr = mapAddr;
                    final long size = mapSize;
                    mapAddr = 0;
                    mapSize = 0;
                    try {
                        ff.munmap(addr, size, MEMORY_TAG);
                    } catch (Throwable th) {
                        failure = th;
                    }
                }
                if (fd > -1) {
                    final long colFd = fd;
                    fd = -1;
                    if (isTrimOnClose && failure == null) {
                        // After the munmap above: Windows refuses to shorten a file while a view of it is mapped.
                        try {
                            trimUnused(ff, colFd, allocatedBytes, usedBytes, isPartialTrimPending, columnIndex);
                        } catch (Throwable th) {
                            failure = th;
                        }
                    }
                    try {
                        ff.close(colFd);
                    } catch (Throwable th) {
                        failure = Misc.foldCleanupFailurePreferringError(failure, th);
                    }
                }
            } finally {
                isPartialTrimPending = false;
                isTrimOnClose = false;
                committedRowCount = -1;
                maxPreallocSize = 0;
                preallocStep = 0;
                writeBuffer.close();
                closed = true;
            }

            if (recycleBin != null && !recycleBin.isClosed()) {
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
        return 0;
    }

    @Override
    public long getContiguousDataAddr(long rowHi) {
        if (rowHi <= columnTop) {
            // No data
            return 0;
        }

        mapAllRows(rowHi);
        return mapAddr;
    }

    @Override
    public long getPrimaryFd() {
        return fd;
    }

    @Override
    public long getSecondaryFd() {
        throw new UnsupportedOperationException();
    }

    @Override
    public int getStorageType() {
        return COLUMN_CONTIGUOUS_FILE;
    }

    @Override
    public boolean isSyncPending() {
        return isSyncPending;
    }

    public void ofRO(Path partitionPath, CharSequence columnName, long columnTxn, int columnType, long columnTop, int columnIndex, boolean isEmpty) {
        assert fd == -1;
        int plen = 0;

        try {
            of(columnType, columnTop, columnIndex);
            // Set whether or not there is a file to open: a pooled column must not carry its previous owner's mode.
            this.isReadOnly = true;
            this.committedRowCount = -1;
            this.dirtyMapHi = 0;

            if (!isEmpty) {
                plen = partitionPath.size();
                dFile(partitionPath, columnName, columnTxn);
                this.fd = TableUtils.openRO(ff, partitionPath.$(), LOG);
            }
        } catch (Throwable e) {
            close();
            throw e;
        } finally {
            if (!isEmpty) {
                partitionPath.trimTo(plen);
            }
        }
    }

    public void ofRW(Path partitionPath, CharSequence columnName, long columnTxn, int columnType, long columnTop, int columnIndex) {
        assert fd == -1;
        int plen = partitionPath.size();
        allocatedBytes = 0;
        isAllocatedBytesKnown = false;
        isPartialTrimPending = false;
        usedBytes = 0;
        dirtyMapHi = 0;
        committedRowCount = -1;
        maxPreallocSize = 0;
        preallocStep = 0;

        try {
            // Negative col top means column does not exist in the partition.
            // Create it.
            of(columnType, columnTop, columnIndex);
            dFile(partitionPath, columnName, columnTxn);
            this.fd = TableUtils.openRW(ff, partitionPath.$(), LOG, fileOpts);
            this.isReadOnly = false;
        } catch (Throwable e) {
            close();
            throw e;
        } finally {
            if (plen != 0) {
                partitionPath.trimTo(plen);
            }
        }
    }

    @Override
    public void resetReservation(boolean isTrimUnused) {
        try {
            if (isTrimUnused) {
                trimUnusedReservation();
            }
        } finally {
            allocatedBytes = 0;
            usedBytes = 0;
            isAllocatedBytesKnown = false;
            isPartialTrimPending = false;
            isTrimOnClose = false;
            committedRowCount = -1;
            maxPreallocSize = 0;
            preallocStep = 0;
        }
    }

    @Override
    public void reserve(long rowLo, long rowHi, long dataBytes, boolean isDedup) {
        // Fixed width: the rows alone say how long the file gets, whatever is written into them.
        final long rows = rowHi - columnTop;
        if (rows > 0) {
            final long size = rows << shl;
            if (mixedIOFlag) {
                ensureAllocated(size);
            } else {
                mapWritable(size);
            }
        }
    }

    @Override
    public void setCommittedRowCount(long rowCount) {
        if (!isReadOnly) {
            this.committedRowCount = rowCount;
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
        if (isSyncPending) {
            if (!ff.isSyncfsFileSystemWide()) {
                syncMapped();
            }
            // Flushes every dirty page of the file, the ones written through the mapping included.
            ff.fsync(fd);
            isSyncPending = false;
        }
    }

    @Override
    public void syncMapped() {
        assert !isReadOnly;
        if (mapAddr != 0 && dirtyMapHi > 0) {
            ff.msync(mapAddr, Math.min(dirtyMapHi, mapSize), false);
            dirtyMapHi = 0;
        }
    }

    @Override
    public boolean hasUnusedReservation() {
        return fd > -1 && !isReadOnly && isAllocatedBytesKnown
                && (allocatedBytes > Files.ceilPageSize(usedBytes) || isPartialTrimPending);
    }

    @Override
    public void trimUnusedReservation() {
        if (fd > -1 && !isReadOnly && isAllocatedBytesKnown) {
            final long trimmedSize = Files.ceilPageSize(usedBytes);
            if (allocatedBytes > trimmedSize || isPartialTrimPending) {
                if (mapAddr != 0) {
                    final long addr = mapAddr;
                    final long size = mapSize;
                    mapAddr = 0;
                    mapSize = 0;
                    dirtyMapHi = 0;
                    ff.munmap(addr, size, MEMORY_TAG);
                }
                if (trimUnused(ff, fd, allocatedBytes, usedBytes, isPartialTrimPending, columnIndex)) {
                    allocatedBytes = Math.min(allocatedBytes, trimmedSize);
                    isPartialTrimPending = false;
                }
            }
        }
    }

    /**
     * Writable columns only. Makes the file at least {@code size} bytes long and the column's one mapping cover all
     * of it, and returns the address of the file's byte 0. A no-op when a previous call - a {@link #reserve} ahead of
     * the plan, typically - already got that far; otherwise one fallocate and one map or remap, which grows the same
     * mapping instead of adding another. The mapping can move, so an address taken before a call is stale after it.
     */
    protected long mapWritable(long size) {
        assert !isReadOnly;
        ensureAllocated(size);
        if (mapSize < allocatedBytes) {
            mapAddr = mapAddr == 0
                    ? TableUtils.mapRWNoAlloc(ff, fd, allocatedBytes, 0, MEMORY_TAG)
                    : TableUtils.mremap(ff, fd, mapAddr, mapSize, allocatedBytes, Files.MAP_RW, MEMORY_TAG);
            mapSize = allocatedBytes;
        }
        return mapAddr;
    }

    private static boolean trimPartialAllocation(FilesFacade ff, long fd, long targetLength) {
        final long fileLength;
        try {
            fileLength = ff.length(fd);
        } catch (CairoException e) {
            LOG.debug().$("could not inspect partial allocation length [fd=").$(fd)
                    .$(", target=").$(targetLength)
                    .$(", errno=").$(e.getErrno())
                    .I$();
            return false;
        }
        if (fileLength > targetLength && !ff.truncate(fd, targetLength)) {
            final int truncateErrno = ff.errno();
            LOG.debug().$("could not trim partial allocation [fd=").$(fd)
                    .$(", from=").$(fileLength)
                    .$(", to=").$(targetLength)
                    .$(", errno=").$(truncateErrno)
                    .I$();
            return false;
        }
        return true;
    }

    private void copyFromFile(FrameColumn sourceColumn, long srcOffset, long dstOffset, long size) {
        final long sourceFd = sourceColumn.getPrimaryFd();
        if (ff.copyData(sourceFd, fd, srcOffset, dstOffset, size) != size) {
            throw CairoException.critical(ff.errno()).put("Cannot copy data [fd=").put(fd)
                    .put(", destOffset=").put(dstOffset)
                    .put(", size=").put(size)
                    .put(", fileSize=").put(ff.length(fd))
                    .put(", srcFd=").put(sourceFd)
                    .put(", srcOffset=").put(srcOffset)
                    .put(", srcFileSize=").put(ff.length(sourceFd))
                    .put(", columnIndex=").put(columnIndex)
                    .put(", dstColumnTop=").put(columnTop)
                    .put(", srcColumnTop=").put(sourceColumn.getColumnTop())
                    .put(']');
        }
    }

    /**
     * Makes the file at least {@code size} bytes long. A no-op when a previous call already grew it that far: the file
     * only ever grows, and only through this column, so the length it reached is the length it still has. The first
     * call of an open asks the file its length, so a file already long enough is not allocated again, and every call
     * after allocates only past that length.
     */
    private void ensureAllocated(long size) {
        if (size > allocatedBytes) {
            if (!isAllocatedBytesKnown) {
                // Positioned writes may have grown the file past what was asked for so far.
                final long fileLength = ff.length(fd);
                allocatedBytes = Math.max(allocatedBytes, fileLength);
                if (committedRowCount >= 0) {
                    final long committedRows = committedRowCount - columnTop;
                    final long committedBytes = committedRows > 0 ? committedRows << shl : 0;
                    usedBytes = Math.max(usedBytes, Math.min(fileLength, committedBytes));
                } else {
                    usedBytes = Math.max(usedBytes, fileLength);
                }
                isAllocatedBytesKnown = true;
                if (size <= allocatedBytes) {
                    return;
                }
            }
            final long exactSize = Files.ceilPageSize(size);
            try {
                if (maxPreallocSize > Files.PAGE_SIZE) {
                    final long nextStep = nextPreallocStep(preallocStep, maxPreallocSize);
                    final long targetSize = nextAllocationSize(allocatedBytes, exactSize, nextStep);
                    final long result = allocateRange(ff, fd, allocatedBytes, exactSize, targetSize);
                    if (result < 0) {
                        allocatedBytes = -result;
                        isPartialTrimPending = true;
                    } else {
                        allocatedBytes = result;
                    }
                    preallocStep = allocatedBytes == targetSize ? nextStep : 0;
                } else {
                    allocatedBytes = allocateRange(ff, fd, allocatedBytes, exactSize, exactSize);
                }
            } catch (CairoException e) {
                isPartialTrimPending = true;
                throw e;
            }
        }
    }

    /**
     * Grows {@code fd} from {@code allocatedBytes} to {@code targetSize}, falling back to {@code exactSize}
     * after reclaiming any partial extension past {@code exactSize}. Returns a negative value
     * ({@code -exactSize}) when the exact fallback succeeded but reclaiming a partial tail past
     * {@code exactSize} failed, signalling the caller to retry trimming on eviction or close.
     */
    static long allocateRange(FilesFacade ff, long fd, long allocatedBytes, long exactSize, long targetSize) {
        // Only the growth: the file already holds allocatedBytes, and allocating from 0 would cost every
        // extent the file has, not just the new ones.
        if (ff.allocate(fd, allocatedBytes, targetSize)) {
            return targetSize;
        }
        int errno = ff.errno();
        // On a nearly full disk, posix_fallocate() on filesystems such as ext4, glibc's fallback, and
        // FreeBSD UFS can leave partially allocated extents and advance file size past exactSize.
        // Reclaim any tail past exactSize before retrying exact-size, and roll back past allocatedBytes
        // if exact allocation also fails.
        if (targetSize > exactSize) {
            final boolean isTrimmed = trimPartialAllocation(ff, fd, exactSize);
            if (ff.allocate(fd, allocatedBytes, exactSize)) {
                return isTrimmed ? exactSize : -exactSize;
            }
            final int retryErrno = ff.errno();
            if (retryErrno != 0) {
                errno = retryErrno;
            }
        }
        trimPartialAllocation(ff, fd, allocatedBytes);
        throw CairoException.critical(errno).put("No space left [size=").put(exactSize).put(", fd=").put(fd).put(']');
    }

    static long nextAllocationSize(long allocatedBytes, long exactSize, long step) {
        final long preallocatedEnd = allocatedBytes <= Long.MAX_VALUE - step
                ? allocatedBytes + step
                : Long.MAX_VALUE;
        return Files.ceilPageSize(Math.max(exactSize, preallocatedEnd));
    }

    static long nextPreallocStep(long currentStep, long maxPreallocSize) {
        final long minStep = Math.min(maxPreallocSize, MIN_PREALLOC_STEP);
        if (currentStep == 0) {
            return minStep;
        }
        return currentStep > (maxPreallocSize >>> 1) ? maxPreallocSize : currentStep << 1;
    }

    /**
     * Verifies that reserve() allocated the whole plan before its first positioned write.
     */
    private void assertWriteReserved(long fileOffsetHi) {
        assert isAllocatedBytesKnown;
        assert fileOffsetHi <= allocatedBytes : "positioned write exceeds reservation [column=" + columnIndex
                + ", writeHi=" + fileOffsetHi + ", allocated=" + allocatedBytes + ']';
    }

    /**
     * De-interleaves the timestamps of rows {@code [lo, hi)} out of an O3 sort index into the write buffer and writes
     * them at {@code dstOffset}, a buffer's worth at a time.
     */
    private void writeFromTimestampIndex(long indexAddr, long lo, long hi, long dstOffset) {
        final long rowsPerChunk = ColumnWriteBuffer.MAX_SIZE >> shl;
        final long buffer = writeBuffer.reserve((hi - lo) << shl);
        for (long chunkLo = lo; chunkLo < hi; chunkLo += rowsPerChunk) {
            final long chunkHi = Math.min(chunkLo + rowsPerChunk, hi);
            Vect.copyFromTimestampIndex(indexAddr, chunkLo, chunkHi - 1, buffer);
            ColumnWriteBuffer.write(ff, fd, buffer, (chunkHi - chunkLo) << shl, dstOffset + ((chunkLo - lo) << shl));
        }
    }

    private void mapAllRows(long rowHi) {
        if (!isReadOnly) {
            // Writable columns are not used yet, can be easily implemented if needed
            throw new UnsupportedOperationException("Cannot map writable column");
        }

        final long newMemSize = (Math.max(rowHi, mapRowHi) - columnTop) << shl;
        if (newMemSize <= mapSize) {
            // The mapping already covers these rows.
            return;
        }

        // Grow. A kept-open column serves one piece after another, and a later piece - or the next commit's plan,
        // while the frame is cached - can reach higher than the first did. The file only grows at its tail and every
        // caller takes the address afresh after this call, so the one mapping is remapped bigger.
        mapAddr = mapAddr == 0
                ? TableUtils.mapRO(ff, fd, newMemSize, MEMORY_TAG)
                : TableUtils.mremap(ff, fd, mapAddr, mapSize, newMemSize, Files.MAP_RO, MEMORY_TAG);
        mapSize = newMemSize;
    }

    /**
     * Records a write ending at file offset {@code writeHi}: for {@link #sync()}, and as bytes a close must not trim.
     * Only {@link CommitMode#SYNC} asks for a flush: {@link CommitMode#ASYNC} is treated as {@link CommitMode#NOSYNC},
     * leaving the dirty pages to the kernel's writeback, which is all the {@code msync(MS_ASYNC)} it stands for does
     * on Linux.
     */
    private void markWritten(int commitMode, long writeHi, boolean isMapped) {
        usedBytes = Math.max(usedBytes, writeHi);
        if (isMapped) {
            dirtyMapHi = Math.max(dirtyMapHi, writeHi);
        }
        if (commitMode == CommitMode.SYNC) {
            isSyncPending = true;
        }
    }

    /**
     * Shortens a file this open grew to {@code usedBytes}, page rounded, when {@code allocatedBytes} exceeds that
     * length or {@code isPartialTrimPending} indicates a prior failed allocation may have left an untrimmed partial
     * extension (in which case {@code ff.length(fd)} inspects the on-disk size). Makes no syscall otherwise: an exact
     * reservation is page aligned at the same length, and a file this open never grew has {@code allocatedBytes} at
     * most its own length. Never shortens below {@code usedBytes}. Best-effort: Windows refuses while any view of the
     * file is mapped, a reader's included, and the bytes then stay for a later open to reuse or trim.
     */
    static boolean trimUnused(
            FilesFacade ff,
            long fd,
            long allocatedBytes,
            long usedBytes,
            boolean isPartialTrimPending,
            int columnIndex
    ) {
        final long size = Files.ceilPageSize(usedBytes);
        long trimFrom = allocatedBytes;
        if (trimFrom <= size && isPartialTrimPending) {
            try {
                trimFrom = ff.length(fd);
            } catch (CairoException e) {
                LOG.debug().$("could not inspect unused reservation length [fd=").$(fd)
                        .$(", columnIndex=").$(columnIndex)
                        .$(", used=").$(usedBytes)
                        .$(", errno=").$(e.getErrno())
                        .I$();
                return false;
            }
        }
        if (trimFrom > size && !ff.truncate(fd, size)) {
            final int errno = ff.errno();
            LOG.debug().$("could not trim unused reservation [fd=").$(fd)
                    .$(", columnIndex=").$(columnIndex)
                    .$(", allocated=").$(trimFrom)
                    .$(", used=").$(usedBytes)
                    .$(", errno=").$(errno)
                    .I$();
            return false;
        }
        return true;
    }

    private void of(int columnType, long columnTop, int columnIndex) {
        this.shl = ColumnType.pow2SizeOf(columnType);
        this.columnType = columnType;
        this.columnTop = columnTop;
        this.columnIndex = columnIndex;
        this.closed = false;
        // A pooled column must not carry the previous owner's window into this open.
        this.logicalRowHi = Long.MAX_VALUE;
        this.mapRowHi = 0;
    }
}
