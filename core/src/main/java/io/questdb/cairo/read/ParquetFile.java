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

package io.questdb.cairo.read;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.TableUtils;
import io.questdb.griffin.engine.functions.table.ParquetFooterCache;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicLong;

/**
 * The file of a Parquet partition that an {@link IoPartition} opened for explicit reads: its descriptor, and its
 * metadata as of the snapshot, which the open reads into memory from the metadata file beside it.
 */
public final class ParquetFile {
    // Coalesce all page indexes + Thrift footer into one tail read when the tail fits in 1 MiB.
    private static final long MAX_SINGLE_TAIL_READ_BYTES = 1L << 20;
    // Upper bound on a Parquet Thrift footer read to reject hostile/corrupt _pm lengths before malloc.
    private static final long MAX_THRIFT_FOOTER_BYTES = 128L << 20;
    private static final AtomicLong NEXT_OPEN_ID = new AtomicLong();
    // Most partition metadata files fit in a single small pread, avoiding an extra header pread syscall.
    private static final long SMALL_METADATA_BYTES = 64L << 10;
    // Small ring of 8-byte boundary words already read on buffered (!isDirect) index/footer reads
    // so adjacent unaligned page-index or footer ranges never re-read a shared 8-byte block.
    private static final int BOUNDARY_CACHE_SIZE = 16;
    private final long[] boundaryOffsets = new long[BOUNDARY_CACHE_SIZE];
    private final long[] boundaryWords = new long[BOUNDARY_CACHE_SIZE];
    private final FilesFacade ff;
    private final ParquetMetaFileReader metadata = new ParquetMetaFileReader();
    private int boundaryCount;
    private int boundaryNext;
    private @Nullable IoFdCache.CachedFd cachedFd;
    private @Nullable IoFdCache.CachedParquetMeta cachedMeta;
    private volatile long cachedTailAddr;
    private volatile long cachedTailLen;
    private volatile long cachedTailOffset;
    private long cachedTailRaw;
    private long cachedTailRawSize;
    private long fd = -1;
    private boolean isDirect;
    private @Nullable IoFdCache metaOwnerCache;
    private long metadataAddress;
    private long metadataSize;
    private long openId;

    public ParquetFile(FilesFacade ff) {
        this.ff = ff;
    }

    /**
     * Frees the metadata and closes the file, and returns the failure of the close.
     */
    public @Nullable CairoException close() {
        // the native reader of the metadata reads the memory
        metadata.clear();
        freeCachedTail();
        synchronized (boundaryOffsets) {
            boundaryCount = 0;
            boundaryNext = 0;
        }
        final IoFdCache.CachedParquetMeta releasedMeta = cachedMeta;
        cachedMeta = null;
        metaOwnerCache = null;
        if (releasedMeta != null) {
            releasedMeta.release();
            metadataSize = 0;
        } else if (metadataAddress != 0) {
            metadataAddress = Unsafe.free(metadataAddress, metadataSize, MemoryTag.NATIVE_TABLE_READER);
            metadataSize = 0;
        }
        final IoFdCache.CachedFd releasedCachedFd = cachedFd;
        cachedFd = null;
        final long closed = fd;
        fd = -1;
        isDirect = false;
        openId = 0;
        if (releasedCachedFd != null) {
            final Throwable closeErr = releasedCachedFd.release(null);
            if (closeErr != null) {
                return closeErr instanceof CairoException ce
                        ? ce
                        : CairoException.critical(0).put("could not close parquet file [fd=").put(closed).put(']');
            }
            return null;
        }
        if (closed != -1 && !ff.close(closed)) {
            return CairoException.critical(ff.errno()).put("could not close parquet file [fd=").put(closed).put(']');
        }
        return null;
    }

    public long getFd() {
        return fd;
    }

    public long getMetadataSize() {
        return metadataSize;
    }

    public long getOpenId() {
        return openId;
    }

    /**
     * Lazily reads the Parquet Thrift footer (coalesced with the contiguous page-index tail when
     * the tail fits within {@link #MAX_SINGLE_TAIL_READ_BYTES}) once for this open file and
     * attaches the parsed {@code FilePageIndex} directory to {@link #metadata}.
     * Returns the native page index pointer, or {@code 0} when page indexes are absent or invalid.
     */
    synchronized long ensurePageIndex(
            long allocator,
            String tableName,
            int partitionIndex,
            long gapBytes,
            long[] outReadBytes,
            @Nullable PageIndexTask task
    ) {
        if (metadata.hasAttemptedPageIndex()) {
            return metadata.getPageIndexPtr();
        }
        final IoFdCache.CachedParquetMeta sharedMeta = cachedMeta;
        if (sharedMeta != null) {
            sharedMeta.copyPageIndexInto(metadata);
            if (metadata.hasAttemptedPageIndex()) {
                return metadata.getPageIndexPtr();
            }
        }
        if (fd < 0 || !metadata.isOpen()) {
            return 0;
        }
        final long fileSize = metadata.getParquetFileSize();
        final long footerOffset = metadata.getParquetFooterOffset();
        final long footerLen = metadata.getParquetFooterLength();
        if (footerOffset < 0 || footerLen <= 0 || footerLen > MAX_THRIFT_FOOTER_BYTES || footerOffset > fileSize - footerLen) {
            metadata.markPageIndexAttempted();
            return 0;
        }
        final long footerEnd = footerOffset + footerLen;
        long maxChunkEnd = 0;
        final int rgCount = metadata.getRowGroupCount();
        final int colCount = metadata.getColumnCount();
        for (int rg = 0; rg < rgCount; rg++) {
            for (int c = 0; c < colCount; c++) {
                final long off = metadata.getChunkOffset(rg, c);
                final long sz = metadata.getChunkSize(rg, c);
                if (off > 0 && sz > 0 && off <= footerOffset && sz <= footerOffset - off) {
                    final long end = off + sz;
                    if (end > maxChunkEnd) {
                        maxChunkEnd = end;
                    }
                }
            }
        }
        final boolean hasIndexTail = gapBytes > 0
                && maxChunkEnd > 0
                && maxChunkEnd <= footerOffset
                && (footerEnd - maxChunkEnd) <= MAX_SINGLE_TAIL_READ_BYTES;
        final long readStart = hasIndexTail ? maxChunkEnd : footerOffset;
        final long alignment = isDirect ? Files.DIRECT_IO_ALIGNMENT : Long.BYTES;
        final long alignedLo = alignment > 1 ? (readStart & -alignment) : readStart;
        if (alignment > 1 && footerEnd > Long.MAX_VALUE - (alignment - 1)) {
            metadata.markPageIndexAttempted();
            return 0;
        }
        final long alignedHi = alignment > 1 ? ((footerEnd + alignment - 1) & -alignment) : footerEnd;
        final long readLen = alignedHi - alignedLo;
        final long slack = alignment > 1 ? alignment : 0;
        if (readLen <= 0 || readLen > Long.MAX_VALUE - slack) {
            metadata.markPageIndexAttempted();
            return 0;
        }
        final long rawSize = readLen + slack;
        long raw = 0;
        boolean cached = false;
        try {
            if (task != null) {
                raw = task.allocTailBuffer(rawSize);
                if (raw == 0) {
                    // Task was handed off / untracked before allocating.
                    return 0;
                }
            } else {
                raw = Unsafe.malloc(rawSize, MemoryTag.NATIVE_TABLE_READER);
            }
            final long bufAddr = alignment > 1 ? ((raw + alignment - 1) & -alignment) : raw;
            final long bytesRead = ff.read(fd, bufAddr, readLen, alignedLo);
            final long expectedHi = Math.max(footerEnd, Math.min(alignedLo + readLen, fileSize));
            if (bytesRead < 0 || alignedLo + bytesRead < expectedHi) {
                throw CairoException.critical(bytesRead < 0 ? ff.errno() : 0)
                        .put("could not read parquet file [table=").put(tableName)
                        .put(", partitionIndex=").put(partitionIndex)
                        .put(", offset=").put(alignedLo)
                        .put(", size=").put(expectedHi - alignedLo)
                        .put(", read=").put(bytesRead)
                        .put(']');
            }
            if (outReadBytes != null) {
                outReadBytes[0] += bytesRead;
            }
            if (!isDirect && bytesRead >= Long.BYTES) {
                synchronized (boundaryOffsets) {
                    recordBoundaryWords(alignedLo, bufAddr, bytesRead, fileSize);
                }
            }
            final long ptr = metadata.createPageIndexFromFooter(allocator, bufAddr + (footerOffset - alignedLo), footerLen);
            if (ptr != 0) {
                metadata.attachPageIndex(ptr);
                if (hasIndexTail && readStart < footerOffset) {
                    if (task != null) {
                        task.detachTailBuffer();
                    }
                    final long tailLen = Math.min(bytesRead, fileSize - alignedLo);
                    if (sharedMeta != null && sharedMeta.publishPageIndexAndTail(metadata, raw, rawSize, bufAddr, alignedLo, tailLen, metaOwnerCache)) {
                        cached = true;
                    } else {
                        freeCachedTail();
                        cachedTailRaw = raw;
                        cachedTailRawSize = rawSize;
                        cachedTailOffset = alignedLo;
                        cachedTailLen = tailLen;
                        cachedTailAddr = bufAddr;
                        cached = true;
                        if (sharedMeta != null) {
                            sharedMeta.publishPageIndex(metadata);
                        }
                    }
                } else if (sharedMeta != null) {
                    sharedMeta.publishPageIndex(metadata);
                }
            } else {
                metadata.markPageIndexAttempted();
                if (sharedMeta != null) {
                    sharedMeta.publishPageIndex(metadata);
                }
            }
            return metadata.getPageIndexPtr();
        } catch (Throwable th) {
            if (th instanceof CairoException e && e.isOutOfMemory()) {
                if (task != null) {
                    task.markOom();
                } else {
                    metadata.markPageIndexAttempted();
                }
                return 0;
            }
            throw th;
        } finally {
            if (!cached && raw != 0) {
                if (task != null) {
                    task.freeTailBuffer(raw, rawSize);
                } else {
                    Unsafe.free(raw, rawSize, MemoryTag.NATIVE_TABLE_READER);
                }
            }
        }
    }

    /**
     * Coalesces and reads the {@code ColumnIndex} and unloaded {@code OffsetIndex} byte ranges for
     * {@code rowGroup} (reusing the cached single-read file tail whenever it covers the planned
     * ranges so zero extra syscalls or overlapping reads occur), caches the validated
     * {@code OffsetIndex}es on {@link #metadata}, and optionally retains {@code readMemory} /
     * {@code outBufMeta} for the caller's subsequent in-memory {@code pruneRowGroupPages} call.
     *
     * @return the number of valid buffer entries populated in {@code outBufMeta} (always {@code 0}
     * when {@code keepBuffersForPrune} is {@code false} or page indexes are absent/unreadable).
     */
    int loadRgIndexBuffers(
            int rowGroup,
            String tableName,
            int partitionIndex,
            @Nullable DirectLongList filterStubs,
            @Nullable DirectIntList offsetCols,
            long gapBytes,
            long allocator,
            boolean keepBuffersForPrune,
            DirectLongList tmpPlannedRanges,
            PlannedRanges tmpPlannedRangesView,
            ExtentPlan tmpPlan,
            ReadMemory readMemory,
            DirectLongList outBufMeta,
            long[] outReadBytes,
            PageIndexTask task
    ) {
        synchronized (task.memLock) {
            if (task.isUntracked) {
                return 0;
            }
            outBufMeta.clear();
        }
        final long pageIndexPtr = ensurePageIndex(allocator, tableName, partitionIndex, gapBytes, outReadBytes, task);
        if (pageIndexPtr == 0) {
            return 0;
        }
        final long fileSize = metadata.getParquetFileSize();
        final DirectLongList activeFilters = filterStubs != null && filterStubs.size() > 0 ? filterStubs : null;
        final int plannedCount;
        try {
            synchronized (task.memLock) {
                if (task.isUntracked) {
                    return 0;
                }
                plannedCount = metadata.planRgIndexRanges(
                        rowGroup,
                        activeFilters,
                        offsetCols,
                        fileSize,
                        gapBytes,
                        tmpPlannedRanges
                );
            }
        } catch (CairoException e) {
            if (e.isOutOfMemory()) {
                task.markOom();
                return 0;
            }
            throw e;
        }
        if (plannedCount == 0) {
            return 0;
        }
        // Fast path: serve all planned index ranges directly from the cached single-read file tail
        // with zero additional syscalls and zero overlapping block reads across row groups.
        long tailAddr = cachedTailAddr;
        long tailOff = cachedTailOffset;
        long tailLen = cachedTailLen;
        if (tailAddr == 0 && cachedMeta != null) {
            final long sharedAddr = cachedMeta.getCachedTailAddr();
            if (sharedAddr != 0) {
                tailAddr = sharedAddr;
                tailOff = cachedMeta.getCachedTailOffset();
                tailLen = cachedMeta.getCachedTailLen();
            }
        }
        if (tailAddr != 0 && tailLen > 0) {
            final long tailHi = tailOff + tailLen;
            boolean allCovered = true;
            for (int i = 0; i < plannedCount; i++) {
                final long lo = tmpPlannedRanges.get(2L * i);
                final long hi = tmpPlannedRanges.get(2L * i + 1);
                if (lo < tailOff || hi > tailHi) {
                    allCovered = false;
                    break;
                }
            }
            if (allCovered) {
                try {
                    synchronized (task.memLock) {
                        if (task.isUntracked) {
                            return 0;
                        }
                        outBufMeta.add(tailOff);
                        outBufMeta.add(tailAddr);
                        outBufMeta.add(tailLen);
                    }
                } catch (CairoException e) {
                    if (e.isOutOfMemory()) {
                        task.markOom();
                        synchronized (task.memLock) {
                            outBufMeta.clear();
                        }
                        return 0;
                    }
                    throw e;
                }
                if (offsetCols != null && offsetCols.size() > 0) {
                    metadata.loadRgOffsetIndexes(rowGroup, fileSize, outBufMeta, 1, offsetCols);
                }
                if (keepBuffersForPrune && activeFilters != null) {
                    return 1;
                }
                synchronized (task.memLock) {
                    outBufMeta.clear();
                }
                return 0;
            }
        }

        final long alignment = isDirect ? Files.DIRECT_IO_ALIGNMENT : Long.BYTES;
        tmpPlannedRangesView.of(tmpPlannedRanges, plannedCount);
        tmpPlan.of(tmpPlannedRangesView, alignment, gapBytes);
        final int extentCount = tmpPlan.getExtentCount();
        if (extentCount == 0) {
            return 0;
        }
        boolean keepMemory = false;
        try {
            long dstAddr;
            synchronized (task.memLock) {
                if (task.isUntracked) {
                    return 0;
                }
                readMemory.allocate(tmpPlan.getReadBytes(), alignment);
                dstAddr = readMemory.getAddress();
            }
            int validBufs = 0;
            for (int i = 0; i < extentCount; i++) {
                final long alignedLo = tmpPlan.getAlignedLo(i);
                final long alignedHi = tmpPlan.getAlignedHi(i);
                final long readLen = alignedHi - alignedLo;
                final long neededHi = tmpPlan.getNeededHi(i);
                final long clampedLen;
                if (!isDirect) {
                    clampedLen = readBufferedAlignedIndexExtent(
                            alignedLo,
                            readLen,
                            neededHi,
                            dstAddr,
                            fileSize,
                            tableName,
                            partitionIndex,
                            rowGroup,
                            outReadBytes
                    );
                } else {
                    final long bytesRead = ff.read(fd, dstAddr, readLen, alignedLo);
                    final long expectedHi = Math.max(neededHi, Math.min(alignedLo + readLen, fileSize));
                    if (bytesRead < 0 || alignedLo + bytesRead < expectedHi) {
                        throw CairoException.critical(bytesRead < 0 ? ff.errno() : 0)
                                .put("could not read parquet file [table=").put(tableName)
                                .put(", partitionIndex=").put(partitionIndex)
                                .put(", rowGroup=").put(rowGroup)
                                .put(", offset=").put(alignedLo)
                                .put(", size=").put(expectedHi - alignedLo)
                                .put(", read=").put(bytesRead)
                                .put(']');
                    }
                    if (outReadBytes != null) {
                        outReadBytes[0] += bytesRead;
                    }
                    clampedLen = Math.min(bytesRead, fileSize - alignedLo);
                }
                synchronized (task.memLock) {
                    if (task.isUntracked) {
                        return 0;
                    }
                    outBufMeta.add(alignedLo);
                    outBufMeta.add(dstAddr);
                    outBufMeta.add(clampedLen);
                }
                validBufs++;
                dstAddr += readLen;
            }
            if (offsetCols != null && offsetCols.size() > 0) {
                metadata.loadRgOffsetIndexes(rowGroup, fileSize, outBufMeta, validBufs, offsetCols);
            }
            if (keepBuffersForPrune && activeFilters != null && validBufs > 0) {
                keepMemory = true;
                return validBufs;
            }
            synchronized (task.memLock) {
                outBufMeta.clear();
            }
            return 0;
        } catch (Throwable th) {
            synchronized (task.memLock) {
                outBufMeta.clear();
            }
            if (th instanceof CairoException e && e.isOutOfMemory()) {
                task.markOom();
                return 0;
            }
            throw th;
        } finally {
            if (!keepMemory) {
                synchronized (task.memLock) {
                    readMemory.free();
                }
            }
        }
    }

    /**
     * Synchronous fast path for {@code IoRowGroups}: when {@code FilePageIndex} is already attached
     * on {@link #metadata} and either all {@code OffsetIndex}es are already loaded or the cached tail
     * buffer covers every planned index range, populates {@code outBufMeta} / loads offset indexes in
     * memory without submitting an async {@link PageIndexTask}. Returns {@code -1} when disk I/O is
     * required, {@code 0} when satisfied with no prune buffers retained, or {@code 1} when
     * {@code outBufMeta} holds the tail buffer for immediate in-memory {@code pruneIoRowGroupPages}.
     */
    public int tryLoadRgIndexBuffersSync(
            int rowGroup,
            @Nullable DirectLongList filterStubs,
            @Nullable DirectIntList offsetCols,
            long gapBytes,
            boolean isKeepingBuffersForPrune,
            DirectLongList tmpPlannedRanges,
            DirectLongList outBufMeta
    ) {
        outBufMeta.clear();
        if (metadata.getPageIndexPtr() == 0) {
            return -1;
        }
        final long fileSize = metadata.getParquetFileSize();
        final DirectLongList activeFilters = filterStubs != null && filterStubs.size() > 0 ? filterStubs : null;
        final int plannedCount = metadata.planRgIndexRanges(
                rowGroup,
                activeFilters,
                offsetCols,
                fileSize,
                gapBytes,
                tmpPlannedRanges
        );
        if (plannedCount == 0) {
            return 0;
        }
        long tailAddr = cachedTailAddr;
        long tailOff = cachedTailOffset;
        long tailLen = cachedTailLen;
        if (tailAddr == 0 && cachedMeta != null) {
            final long sharedAddr = cachedMeta.getCachedTailAddr();
            if (sharedAddr != 0) {
                tailAddr = sharedAddr;
                tailOff = cachedMeta.getCachedTailOffset();
                tailLen = cachedMeta.getCachedTailLen();
            }
        }
        if (tailAddr == 0 || tailLen <= 0) {
            return -1;
        }
        final long tailHi = tailOff + tailLen;
        for (int i = 0; i < plannedCount; i++) {
            final long lo = tmpPlannedRanges.get(2L * i);
            final long hi = tmpPlannedRanges.get(2L * i + 1);
            if (lo < tailOff || hi > tailHi) {
                return -1;
            }
        }
        outBufMeta.add(tailOff);
        outBufMeta.add(tailAddr);
        outBufMeta.add(tailLen);
        if (offsetCols != null && offsetCols.size() > 0) {
            metadata.loadRgOffsetIndexes(rowGroup, fileSize, outBufMeta, 1, offsetCols);
        }
        if (isKeepingBuffersForPrune && activeFilters != null) {
            return 1;
        }
        outBufMeta.clear();
        return 0;
    }

    private int findBoundaryWord(long alignedOffset) {
        for (int i = 0; i < boundaryCount; i++) {
            if (boundaryOffsets[i] == alignedOffset) {
                return i;
            }
        }
        return -1;
    }

    private void putBoundaryWord(long alignedOffset, long word) {
        final int existing = findBoundaryWord(alignedOffset);
        if (existing >= 0) {
            boundaryWords[existing] = word;
            return;
        }
        final int slot;
        if (boundaryCount < BOUNDARY_CACHE_SIZE) {
            slot = boundaryCount++;
        } else {
            slot = boundaryNext;
            boundaryNext = (boundaryNext + 1) % BOUNDARY_CACHE_SIZE;
        }
        boundaryOffsets[slot] = alignedOffset;
        boundaryWords[slot] = word;
    }

    private long readBufferedAlignedIndexExtent(
            long alignedLo,
            long readLen,
            long neededHi,
            long dstAddr,
            long fileSize,
            String tableName,
            int partitionIndex,
            int rowGroup,
            long[] outReadBytes
    ) {
        long diskLo = alignedLo;
        long diskDst = dstAddr;
        long diskLen = readLen;
        boolean hasCachedTailWord = false;
        synchronized (boundaryOffsets) {
            if (diskLen >= Long.BYTES) {
                final int headSlot = findBoundaryWord(diskLo);
                if (headSlot >= 0) {
                    Unsafe.getUnsafe().putLong(diskDst, boundaryWords[headSlot]);
                    diskLo += Long.BYTES;
                    diskDst += Long.BYTES;
                    diskLen -= Long.BYTES;
                }
            }
            if (diskLen >= Long.BYTES && diskLo + diskLen <= fileSize) {
                final long tailOff = diskLo + diskLen - Long.BYTES;
                final int tailSlot = findBoundaryWord(tailOff);
                if (tailSlot >= 0) {
                    Unsafe.getUnsafe().putLong(diskDst + diskLen - Long.BYTES, boundaryWords[tailSlot]);
                    diskLen -= Long.BYTES;
                    hasCachedTailWord = true;
                }
            }
        }
        if (diskLen > 0) {
            final long bytesRead = ff.read(fd, diskDst, diskLen, diskLo);
            final long expectedHi = hasCachedTailWord
                    ? diskLo + diskLen
                    : Math.max(neededHi, Math.min(diskLo + diskLen, fileSize));
            if (bytesRead < 0 || diskLo + bytesRead < expectedHi) {
                throw CairoException.critical(bytesRead < 0 ? ff.errno() : 0)
                        .put("could not read parquet file [table=").put(tableName)
                        .put(", partitionIndex=").put(partitionIndex)
                        .put(", rowGroup=").put(rowGroup)
                        .put(", offset=").put(diskLo)
                        .put(", size=").put(expectedHi - diskLo)
                        .put(", read=").put(bytesRead)
                        .put(']');
            }
            if (outReadBytes != null) {
                outReadBytes[0] += bytesRead;
            }
            synchronized (boundaryOffsets) {
                recordBoundaryWords(diskLo, diskDst, bytesRead, fileSize);
            }
            if (!hasCachedTailWord) {
                return Math.min((diskLo - alignedLo) + bytesRead, fileSize - alignedLo);
            }
        }
        return Math.min(readLen, fileSize - alignedLo);
    }

    private void recordBoundaryWords(long alignedLo, long bufAddr, long bytesRead, long fileSize) {
        final long validBytes = Math.min(bytesRead, fileSize - alignedLo);
        if (validBytes >= Long.BYTES) {
            putBoundaryWord(alignedLo, Unsafe.getUnsafe().getLong(bufAddr));
            final long lastWordRel = (validBytes - Long.BYTES) & -Long.BYTES;
            if (lastWordRel > 0 && lastWordRel + Long.BYTES <= validBytes) {
                putBoundaryWord(alignedLo + lastWordRel, Unsafe.getUnsafe().getLong(bufAddr + lastWordRel));
            }
        }
    }

    private void freeCachedTail() {
        if (cachedTailRaw != 0) {
            cachedTailAddr = 0;
            cachedTailOffset = 0;
            cachedTailLen = 0;
            cachedTailRaw = Unsafe.free(cachedTailRaw, cachedTailRawSize, MemoryTag.NATIVE_TABLE_READER);
            cachedTailRawSize = 0;
        }
    }

    /**
     * The metadata of the file as of the snapshot. One thread at a time may read it.
     */
    public ParquetMetaFileReader getMetadata() {
        return metadata;
    }

    /**
     * Reads the metadata file for partition directory {@code partitionPath} as of the snapshot in
     * which {@code data.parquet} (which stays closed) has {@code committedSize} bytes, reusing and
     * populating {@link IoFdCache} when enabled.
     */
    public void readMetadata(
            Path partitionPath,
            long committedSize,
            int metadataSlot,
            @Nullable IoFdCache fdCache,
            @Nullable String tableDirName,
            long statBuf
    ) {
        final int partitionPathLen = partitionPath.size();
        final CharSequence metadataFile = metadataSlot == 0
                ? TableUtils.PARQUET_METADATA_FILE_NAME
                : TableUtils.PARQUET_METADATA_B_FILE_NAME;
        try {
            if (fdCache == null || !fdCache.isEnabled(ff) || statBuf == 0) {
                readMetadata(partitionPath.concat(metadataFile).$(), committedSize);
                return;
            }
            releaseExistingMetadata();
            final LPSZ dataPath = partitionPath.concat(TableUtils.PARQUET_PARTITION_NAME).$();
            if (ParquetFooterCache.statFileIdentity(dataPath.ptr(), statBuf) != 0) {
                readMetadata(partitionPath.trimTo(partitionPathLen).concat(metadataFile).$(), committedSize);
                return;
            }
            final long dataDev = Unsafe.getLong(statBuf);
            final long dataIno = Unsafe.getLong(statBuf + Long.BYTES);
            final LPSZ metaPath = partitionPath.trimTo(partitionPathLen).concat(metadataFile).$();
            IoFdCache.CachedParquetMeta meta = fdCache.tryAcquireParquetMeta(ff, metaPath, committedSize, dataDev, dataIno, statBuf);
            if (meta == null) {
                meta = readMetadataCached(metaPath, committedSize, statBuf);
                try {
                    final boolean hasMetaIdentity = Unsafe.getLong(statBuf + 2L * Long.BYTES) >= 0;
                    if (hasMetaIdentity) {
                        final long metaDev = Unsafe.getLong(statBuf);
                        final long metaIno = Unsafe.getLong(statBuf + Long.BYTES);
                        final long metaFileSize = Unsafe.getLong(statBuf + 2L * Long.BYTES);
                        final long metaMtimeSec = Unsafe.getLong(statBuf + 3L * Long.BYTES);
                        final long metaMtimeNsec = Unsafe.getLong(statBuf + 4L * Long.BYTES);
                        final long metaCtimeSec = Unsafe.getLong(statBuf + 5L * Long.BYTES);
                        final long metaCtimeNsec = Unsafe.getLong(statBuf + 6L * Long.BYTES);
                        fdCache.putParquetMeta(
                                metaPath,
                                tableDirName,
                                committedSize,
                                dataDev,
                                dataIno,
                                metaDev,
                                metaIno,
                                metaFileSize,
                                metaMtimeSec,
                                metaMtimeNsec,
                                metaCtimeSec,
                                metaCtimeNsec,
                                meta
                        );
                    }
                } catch (Throwable th) {
                    meta.release();
                    throw th;
                }
            }
            try {
                metadata.of(meta.getPrototype());
                cachedMeta = meta;
                metaOwnerCache = fdCache;
                metadataAddress = 0;
                metadataSize = meta.getMetadataSize();
            } catch (Throwable th) {
                metadata.clear();
                meta.release();
                throw th;
            }
        } finally {
            partitionPath.trimTo(partitionPathLen);
        }
    }

    /**
     * Reads the metadata file {@code file} as of the snapshot in which the Parquet file beside it, which stays closed, has
     * {@code committedSize} bytes.
     */
    public void readMetadata(LPSZ file, long committedSize) {
        releaseExistingMetadata();
        final long metadataFd = IoTableReader.open(ff, file, false);
        final long size;
        try {
            final long fileLen = ff.length(metadataFd);
            if (fileLen < 0) {
                throw CairoException.critical(ff.errno()).put("could not stat _pm file [path=").put(file).put(']');
            }
            if (fileLen < ParquetMetaFileReader.HEADER_FIXED_SIZE) {
                throw CairoException.critical(0).put("invalid _pm file: size [path=").put(file).put(", size=").put(fileLen).put(']');
            }
            if (fileLen <= SMALL_METADATA_BYTES) {
                metadataSize = fileLen;
                metadataAddress = Unsafe.malloc(fileLen, MemoryTag.NATIVE_TABLE_READER);
                final long bytes = ff.read(metadataFd, metadataAddress, fileLen, 0);
                if (bytes != fileLen) {
                    throw CairoException.critical(bytes < 0 ? ff.errno() : 0).put("could not read _pm file [path=").put(file)
                            .put(", size=").put(fileLen)
                            .put(", read=").put(bytes)
                            .put(']');
                }
                // the file may hold bytes past those of its header, which an append has not committed;
                // conversely, a concurrent MVCC append may grow the file between ff.length() and ff.read()
                size = Unsafe.getLong(metadataAddress + ParquetMetaFileReader.HEADER_PARQUET_META_FILE_SIZE_OFF);
                if (size < ParquetMetaFileReader.HEADER_FIXED_SIZE) {
                    throw CairoException.critical(0).put("invalid _pm file: size [path=").put(file).put(", size=").put(size).put(']');
                }
                if (size > fileLen) {
                    final long actualLen = ff.length(metadataFd);
                    if (actualLen < 0) {
                        throw CairoException.critical(ff.errno()).put("could not stat _pm file [path=").put(file).put(']');
                    }
                    if (size > actualLen) {
                        throw CairoException.critical(0).put("invalid _pm file: size [path=").put(file).put(", size=").put(size).put(']');
                    }
                    metadataAddress = Unsafe.free(metadataAddress, metadataSize, MemoryTag.NATIVE_TABLE_READER);
                    metadataSize = 0;
                    metadataSize = size;
                    metadataAddress = Unsafe.malloc(size, MemoryTag.NATIVE_TABLE_READER);
                    final long fullBytes = ff.read(metadataFd, metadataAddress, size, 0);
                    if (fullBytes != size) {
                        throw CairoException.critical(fullBytes < 0 ? ff.errno() : 0).put("could not read _pm file [path=").put(file)
                                .put(", size=").put(size)
                                .put(", read=").put(fullBytes)
                                .put(']');
                    }
                }
            } else {
                // the file may hold bytes past those of its header, which an append has not committed
                size = ff.readNonNegativeLong(metadataFd, ParquetMetaFileReader.HEADER_PARQUET_META_FILE_SIZE_OFF);
                if (size < ParquetMetaFileReader.HEADER_FIXED_SIZE) {
                    throw CairoException.critical(0).put("invalid _pm file: size [path=").put(file).put(", size=").put(size).put(']');
                }
                if (size > fileLen) {
                    final long actualLen = ff.length(metadataFd);
                    if (actualLen < 0) {
                        throw CairoException.critical(ff.errno()).put("could not stat _pm file [path=").put(file).put(']');
                    }
                    if (size > actualLen) {
                        throw CairoException.critical(0).put("invalid _pm file: size [path=").put(file).put(", size=").put(size).put(']');
                    }
                }
                metadataSize = size;
                metadataAddress = Unsafe.malloc(size, MemoryTag.NATIVE_TABLE_READER);
                final long bytes = ff.read(metadataFd, metadataAddress, size, 0);
                if (bytes != size) {
                    throw CairoException.critical(bytes < 0 ? ff.errno() : 0).put("could not read _pm file [path=").put(file)
                            .put(", size=").put(size)
                            .put(", read=").put(bytes)
                            .put(']');
                }
            }
        } finally {
            ff.close(metadataFd);
        }
        metadata.of(metadataAddress, size);
        if (!metadata.resolveFooter(committedSize)) {
            throw CairoException.critical(0).put("invalid _pm file: failed to resolve footer [path=").put(file).put(']');
        }
    }

    /**
     * Opens the file in the partition directory {@code path}, through the page cache or, when {@code isDirect}, past it,
     * and reads its metadata as of the snapshot, in which the file has {@code committedSize} bytes. What it opened stays
     * with the partition when it fails, see {@link #close()}.
     */
    void open(Path path, long committedSize, boolean isDirect, int metadataSlot) {
        open(path, committedSize, isDirect, metadataSlot, null, null, 0);
    }

    /**
     * Attempts to attach both the {@code data.parquet} descriptor and resolved {@code _pm} metadata
     * (including any cached {@code FilePageIndex}) synchronously from {@link IoFdCache} without
     * submitting a {@link FileTask}. Returns {@code false} with nothing left attached on any miss
     * or validation failure so the async fallback opens and validates normally.
     */
    boolean tryOpenFromCache(
            Path path,
            long committedSize,
            boolean isDirect,
            int metadataSlot,
            IoFdCache fdCache,
            long statBuf
    ) {
        if (statBuf == 0 || !fdCache.isEnabledAndNonEmpty(ff)) {
            return false;
        }
        final int partitionPathLen = path.size();
        final LPSZ dataFile = path.concat(TableUtils.PARQUET_PARTITION_NAME).$();
        final IoFdCache.CachedFd fdHit = fdCache.tryAcquire(ff, dataFile, isDirect, statBuf);
        if (fdHit == null) {
            return false;
        }
        final long actualSize = IoFdCache.statSizeFromBuf(statBuf);
        final long dataDev = Unsafe.getLong(statBuf);
        final long dataIno = Unsafe.getLong(statBuf + Long.BYTES);
        final CharSequence metadataFile = metadataSlot == 0
                ? TableUtils.PARQUET_METADATA_FILE_NAME
                : TableUtils.PARQUET_METADATA_B_FILE_NAME;
        final LPSZ metaFile = path.trimTo(partitionPathLen).concat(metadataFile).$();
        final IoFdCache.CachedParquetMeta metaHit;
        try {
            metaHit = fdCache.tryAcquireParquetMeta(ff, metaFile, committedSize, dataDev, dataIno, statBuf);
        } catch (Throwable th) {
            CairoException.rethrowCleanupFailure(fdHit.release(th));
            return false;
        }
        if (metaHit == null) {
            CairoException.rethrowCleanupFailure(fdHit.release(null));
            return false;
        }
        if (actualSize < 0 || metaHit.getParquetFileSize() > actualSize) {
            metaHit.release();
            CairoException.rethrowCleanupFailure(fdHit.release(null));
            return false;
        }
        attachCached(fdHit, metaHit, fdCache, isDirect);
        return true;
    }

    void open(
            Path path,
            long committedSize,
            boolean isDirect,
            int metadataSlot,
            @Nullable IoFdCache fdCache,
            @Nullable String tableDirName,
            long statBuf
    ) {
        final int partitionPathLen = path.size();
        final CharSequence metadataFile = metadataSlot == 0
                ? TableUtils.PARQUET_METADATA_FILE_NAME
                : TableUtils.PARQUET_METADATA_B_FILE_NAME;
        if (fdCache != null && fdCache.isEnabled(ff)) {
            openWithCache(path, partitionPathLen, metadataFile, committedSize, isDirect, fdCache, tableDirName, statBuf);
            return;
        }
        readMetadata(path.concat(metadataFile).$(), committedSize);
        final LPSZ file = path.trimTo(partitionPathLen).concat(TableUtils.PARQUET_PARTITION_NAME).$();
        final long size = metadata.getParquetFileSize();
        final long actualSize = ff.length(file);
        if (actualSize < 0) {
            throw CairoException.critical(ff.errno()).put("parquet partition data file missing [path=").put(file).put(']');
        }
        if (size > actualSize) {
            throw CairoException.critical(0).put("parquet partition file too short [expected=").put(size)
                    .put(", actual=").put(actualSize).put(", path=").put(file).put(']');
        }
        final long openedFd = IoTableReader.open(ff, file, isDirect);
        if (!isDirect) {
            // Parquet interleaves column chunks per row group; disable blind kernel readahead
            // so explicit preads do not drag unprojected adjacent columns off disk while keeping
            // OS page cache hits intact.
            try {
                ff.fadvise(openedFd, 0, 0, Files.POSIX_FADV_RANDOM);
            } catch (Throwable th) {
                if (!ff.close(openedFd)) {
                    Misc.foldCleanupFailure(
                            th,
                            CairoException.critical(ff.errno()).put("could not close parquet file [fd=").put(openedFd).put(']')
                    );
                }
                throw th;
            }
        }
        fd = openedFd;
        this.isDirect = isDirect;
        this.openId = NEXT_OPEN_ID.incrementAndGet();
    }

    private void attachCached(
            IoFdCache.CachedFd fdHit,
            IoFdCache.CachedParquetMeta metaHit,
            IoFdCache fdCache,
            boolean isDirect
    ) {
        metadata.of(metaHit.getPrototype());
        cachedMeta = metaHit;
        metaOwnerCache = fdCache;
        metadataAddress = 0;
        metadataSize = metaHit.getMetadataSize();
        cachedFd = fdHit;
        fd = fdHit.getFd();
        this.isDirect = isDirect;
        this.openId = NEXT_OPEN_ID.incrementAndGet();
    }

    private void openWithCache(
            Path path,
            int partitionPathLen,
            CharSequence metadataFile,
            long committedSize,
            boolean isDirect,
            IoFdCache fdCache,
            @Nullable String tableDirName,
            long statBuf
    ) {
        final LPSZ dataFile = path.trimTo(partitionPathLen).concat(TableUtils.PARQUET_PARTITION_NAME).$();
        IoFdCache.CachedFd fdHit = fdCache.tryAcquire(ff, dataFile, isDirect, statBuf);
        if (fdHit != null) {
            final long actualSize;
            final int dataErrno;
            final long dataDev;
            final long dataIno;
            final boolean hasDataIdentity;
            if (statBuf != 0) {
                actualSize = IoFdCache.statSizeFromBuf(statBuf);
                dataErrno = actualSize < 0 ? ff.errno() : 0;
                dataDev = Unsafe.getLong(statBuf);
                dataIno = Unsafe.getLong(statBuf + Long.BYTES);
                hasDataIdentity = true;
            } else {
                try {
                    actualSize = ff.length(fdHit.getFd());
                    dataErrno = actualSize < 0 ? ff.errno() : 0;
                } catch (Throwable th) {
                    CairoException.rethrowCleanupFailure(fdHit.release(th));
                    return;
                }
                hasDataIdentity = fdHit.hasIdentity();
                dataDev = fdHit.getDev();
                dataIno = fdHit.getIno();
            }
            IoFdCache.CachedParquetMeta meta = null;
            try {
                final LPSZ metaFile = path.trimTo(partitionPathLen).concat(metadataFile).$();
                if (hasDataIdentity) {
                    meta = fdCache.tryAcquireParquetMeta(ff, metaFile, committedSize, dataDev, dataIno, statBuf);
                }
                if (meta == null) {
                    meta = readMetadataCached(metaFile, committedSize, statBuf);
                    final boolean hasMetaIdentity = statBuf != 0 && Unsafe.getLong(statBuf + 2L * Long.BYTES) >= 0;
                    final long metaDev = hasMetaIdentity ? Unsafe.getLong(statBuf) : 0;
                    final long metaIno = hasMetaIdentity ? Unsafe.getLong(statBuf + Long.BYTES) : 0;
                    final long metaFileSize = hasMetaIdentity ? Unsafe.getLong(statBuf + 2L * Long.BYTES) : 0;
                    final long metaMtimeSec = hasMetaIdentity ? Unsafe.getLong(statBuf + 3L * Long.BYTES) : 0;
                    final long metaMtimeNsec = hasMetaIdentity ? Unsafe.getLong(statBuf + 4L * Long.BYTES) : 0;
                    final long metaCtimeSec = hasMetaIdentity ? Unsafe.getLong(statBuf + 5L * Long.BYTES) : 0;
                    final long metaCtimeNsec = hasMetaIdentity ? Unsafe.getLong(statBuf + 6L * Long.BYTES) : 0;
                    if (actualSize < 0) {
                        final LPSZ dataPath = path.trimTo(partitionPathLen).concat(TableUtils.PARQUET_PARTITION_NAME).$();
                        throw CairoException.critical(dataErrno).put("parquet partition data file missing [path=").put(dataPath).put(']');
                    }
                    final long expectedSize = meta.getParquetFileSize();
                    if (expectedSize > actualSize) {
                        final LPSZ dataPath = path.trimTo(partitionPathLen).concat(TableUtils.PARQUET_PARTITION_NAME).$();
                        throw CairoException.critical(0).put("parquet partition file too short [expected=").put(expectedSize)
                                .put(", actual=").put(actualSize).put(", path=").put(dataPath).put(']');
                    }
                    if (hasDataIdentity && hasMetaIdentity) {
                        fdCache.putParquetMeta(
                                metaFile,
                                tableDirName,
                                committedSize,
                                dataDev,
                                dataIno,
                                metaDev,
                                metaIno,
                                metaFileSize,
                                metaMtimeSec,
                                metaMtimeNsec,
                                metaCtimeSec,
                                metaCtimeNsec,
                                meta
                        );
                    }
                } else {
                    if (actualSize < 0) {
                        final LPSZ dataPath = path.trimTo(partitionPathLen).concat(TableUtils.PARQUET_PARTITION_NAME).$();
                        throw CairoException.critical(dataErrno).put("parquet partition data file missing [path=").put(dataPath).put(']');
                    }
                    final long expectedSize = meta.getParquetFileSize();
                    if (expectedSize > actualSize) {
                        final LPSZ dataPath = path.trimTo(partitionPathLen).concat(TableUtils.PARQUET_PARTITION_NAME).$();
                        throw CairoException.critical(0).put("parquet partition file too short [expected=").put(expectedSize)
                                .put(", actual=").put(actualSize).put(", path=").put(dataPath).put(']');
                    }
                }
                attachCached(fdHit, meta, fdCache, isDirect);
                fdHit = null;
                meta = null;
                return;
            } catch (Throwable th) {
                if (meta != null) {
                    meta.release();
                }
                if (fdHit != null) {
                    CairoException.rethrowCleanupFailure(fdHit.release(th));
                    return;
                }
                throw th;
            }
        }

        // Cold FD miss: read _pm once, verify data.parquet length, open/cache FD, and publish _pm metadata.
        IoFdCache.CachedParquetMeta freshMeta = null;
        IoFdCache.CachedFd openedFd = null;
        try {
            final LPSZ metaFile = path.trimTo(partitionPathLen).concat(metadataFile).$();
            freshMeta = readMetadataCached(metaFile, committedSize, statBuf);
            final boolean hasMetaIdentity = statBuf != 0 && Unsafe.getLong(statBuf + 2L * Long.BYTES) >= 0;
            final long metaDev = hasMetaIdentity ? Unsafe.getLong(statBuf) : 0;
            final long metaIno = hasMetaIdentity ? Unsafe.getLong(statBuf + Long.BYTES) : 0;
            final long metaFileSize = hasMetaIdentity ? Unsafe.getLong(statBuf + 2L * Long.BYTES) : 0;
            final long metaMtimeSec = hasMetaIdentity ? Unsafe.getLong(statBuf + 3L * Long.BYTES) : 0;
            final long metaMtimeNsec = hasMetaIdentity ? Unsafe.getLong(statBuf + 4L * Long.BYTES) : 0;
            final long metaCtimeSec = hasMetaIdentity ? Unsafe.getLong(statBuf + 5L * Long.BYTES) : 0;
            final long metaCtimeNsec = hasMetaIdentity ? Unsafe.getLong(statBuf + 6L * Long.BYTES) : 0;

            final LPSZ dataPath = path.trimTo(partitionPathLen).concat(TableUtils.PARQUET_PARTITION_NAME).$();
            final long actualSize = ff.length(dataPath);
            if (actualSize < 0) {
                throw CairoException.critical(ff.errno()).put("parquet partition data file missing [path=").put(dataPath).put(']');
            }
            final long expectedSize = freshMeta.getParquetFileSize();
            if (expectedSize > actualSize) {
                throw CairoException.critical(0).put("parquet partition file too short [expected=").put(expectedSize)
                        .put(", actual=").put(actualSize).put(", path=").put(dataPath).put(']');
            }
            openedFd = fdCache.openOrAcquire(ff, dataPath, isDirect, tableDirName, statBuf, true);
            if (openedFd.hasIdentity() && hasMetaIdentity) {
                final LPSZ putMetaPath = path.trimTo(partitionPathLen).concat(metadataFile).$();
                fdCache.putParquetMeta(
                        putMetaPath,
                        tableDirName,
                        committedSize,
                        openedFd.getDev(),
                        openedFd.getIno(),
                        metaDev,
                        metaIno,
                        metaFileSize,
                        metaMtimeSec,
                        metaMtimeNsec,
                        metaCtimeSec,
                        metaCtimeNsec,
                        freshMeta
                );
            }
            attachCached(openedFd, freshMeta, fdCache, isDirect);
            openedFd = null;
            freshMeta = null;
        } catch (Throwable th) {
            if (freshMeta != null) {
                freshMeta.release();
            }
            if (openedFd != null) {
                CairoException.rethrowCleanupFailure(openedFd.release(th));
                return;
            }
            throw th;
        }
    }

    private IoFdCache.CachedParquetMeta readMetadataCached(LPSZ file, long committedSize, long metaIdentityBuf) {
        if (metaIdentityBuf != 0) {
            // Sentinel negative size until fstat succeeds.
            Unsafe.putLong(metaIdentityBuf + 2L * Long.BYTES, -1L);
        }
        final long metadataFd = IoTableReader.open(ff, file, false);
        long bufAddr = 0;
        long bufSize = 0;
        final long size;
        try {
            final long fileLen = ff.length(metadataFd);
            if (fileLen < 0) {
                throw CairoException.critical(ff.errno()).put("could not stat _pm file [path=").put(file).put(']');
            }
            if (fileLen < ParquetMetaFileReader.HEADER_FIXED_SIZE) {
                throw CairoException.critical(0).put("invalid _pm file: size [path=").put(file).put(", size=").put(fileLen).put(']');
            }
            long observedFileLen = fileLen;
            if (fileLen <= SMALL_METADATA_BYTES) {
                bufSize = fileLen;
                bufAddr = Unsafe.malloc(fileLen, MemoryTag.NATIVE_TABLE_READER);
                final long bytes = ff.read(metadataFd, bufAddr, fileLen, 0);
                if (bytes != fileLen) {
                    throw CairoException.critical(bytes < 0 ? ff.errno() : 0).put("could not read _pm file [path=").put(file)
                            .put(", size=").put(fileLen)
                            .put(", read=").put(bytes)
                            .put(']');
                }
                size = Unsafe.getLong(bufAddr + ParquetMetaFileReader.HEADER_PARQUET_META_FILE_SIZE_OFF);
                if (size < ParquetMetaFileReader.HEADER_FIXED_SIZE) {
                    throw CairoException.critical(0).put("invalid _pm file: size [path=").put(file).put(", size=").put(size).put(']');
                }
                if (size > fileLen) {
                    final long actualLen = ff.length(metadataFd);
                    if (actualLen < 0) {
                        throw CairoException.critical(ff.errno()).put("could not stat _pm file [path=").put(file).put(']');
                    }
                    if (size > actualLen) {
                        throw CairoException.critical(0).put("invalid _pm file: size [path=").put(file).put(", size=").put(size).put(']');
                    }
                    observedFileLen = actualLen;
                    bufAddr = Unsafe.free(bufAddr, bufSize, MemoryTag.NATIVE_TABLE_READER);
                    bufSize = 0;
                    bufSize = size;
                    bufAddr = Unsafe.malloc(size, MemoryTag.NATIVE_TABLE_READER);
                    final long fullBytes = ff.read(metadataFd, bufAddr, size, 0);
                    if (fullBytes != size) {
                        throw CairoException.critical(fullBytes < 0 ? ff.errno() : 0).put("could not read _pm file [path=").put(file)
                                .put(", size=").put(size)
                                .put(", read=").put(fullBytes)
                                .put(']');
                    }
                }
            } else {
                size = ff.readNonNegativeLong(metadataFd, ParquetMetaFileReader.HEADER_PARQUET_META_FILE_SIZE_OFF);
                if (size < ParquetMetaFileReader.HEADER_FIXED_SIZE) {
                    throw CairoException.critical(0).put("invalid _pm file: size [path=").put(file).put(", size=").put(size).put(']');
                }
                if (size > fileLen) {
                    final long actualLen = ff.length(metadataFd);
                    if (actualLen < 0) {
                        throw CairoException.critical(ff.errno()).put("could not stat _pm file [path=").put(file).put(']');
                    }
                    if (size > actualLen) {
                        throw CairoException.critical(0).put("invalid _pm file: size [path=").put(file).put(", size=").put(size).put(']');
                    }
                    observedFileLen = actualLen;
                }
                bufSize = size;
                bufAddr = Unsafe.malloc(size, MemoryTag.NATIVE_TABLE_READER);
                final long bytes = ff.read(metadataFd, bufAddr, size, 0);
                if (bytes != size) {
                    throw CairoException.critical(bytes < 0 ? ff.errno() : 0).put("could not read _pm file [path=").put(file)
                            .put(", size=").put(size)
                            .put(", read=").put(bytes)
                            .put(']');
                }
            }
            if (metaIdentityBuf != 0) {
                if (ParquetFooterCache.fstatFileIdentity(Files.toOsFd(metadataFd), metaIdentityBuf) != 0
                        || IoFdCache.statSizeFromBuf(metaIdentityBuf) != observedFileLen) {
                    Unsafe.putLong(metaIdentityBuf + 2L * Long.BYTES, -1L);
                }
            }
        } catch (Throwable th) {
            if (bufAddr != 0) {
                Unsafe.free(bufAddr, bufSize, MemoryTag.NATIVE_TABLE_READER);
            }
            throw th;
        } finally {
            ff.close(metadataFd);
        }
        final ParquetMetaFileReader proto = new ParquetMetaFileReader();
        try {
            proto.of(bufAddr, size);
            if (!proto.resolveFooter(committedSize)) {
                throw CairoException.critical(0).put("invalid _pm file: failed to resolve footer [path=").put(file).put(']');
            }
            return new IoFdCache.CachedParquetMeta(proto, bufAddr, bufSize);
        } catch (Throwable th) {
            proto.clear();
            Unsafe.free(bufAddr, bufSize, MemoryTag.NATIVE_TABLE_READER);
            throw th;
        }
    }

    private void releaseExistingMetadata() {
        if (cachedMeta != null) {
            metadata.clear();
            cachedMeta.release();
            cachedMeta = null;
            metaOwnerCache = null;
            metadataSize = 0;
        } else if (metadataAddress != 0) {
            metadata.clear();
            metadataAddress = Unsafe.free(metadataAddress, metadataSize, MemoryTag.NATIVE_TABLE_READER);
            metadataSize = 0;
        }
    }

    /**
     * Reusable asynchronous {@link FileTask} that reads the Parquet Thrift footer (once) and the
     * coalesced {@code ColumnIndex} / {@code OffsetIndex} extents for a row group on the
     * {@link FileReadPool} worker thread so drivers never block on disk IO while claiming morsels.
     * <p>
     * Holds its own read-reference on {@link IoPartition} ({@link IoPartition#acquireForReads()})
     * while in flight and follows the same cancel / hand-off lifecycle as {@link IoTableReader}'s
     * interval search task: if the owner releases the task while it is running on a worker, the
     * task closes its buffers and releases the partition when {@link #complete()} runs.
     */
    public static final class PageIndexTask extends FileTask implements QuietCloseable {
        private final DirectLongList bufMeta = new DirectLongList(16, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        private final ExtentPlan extentPlan = new ExtentPlan();
        private final DirectLongList filterStubs = new DirectLongList(16, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        private final Runnable listener;
        // Guards MemoryTracker binding, native allocations/resizes, and untrackMemory() on hand-off.
        // Never held across blocking ff.read() calls.
        private final Object memLock = new Object();
        private final DirectIntList offsetCols = new DirectIntList(16, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        private final DirectLongList plannedRanges = new DirectLongList(16, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        private final PlannedRanges plannedRangesView = new PlannedRanges();
        private final long[] readBytesBuf = new long[1];
        private final ReadMemory readMemory = new ReadMemory(null);
        private long allocator;
        private @Nullable Throwable failure;
        private long gapBytes;
        private volatile boolean hasOom;
        private long inFlightTailBytes;
        private boolean isHandedOff;
        private boolean isUntracked;
        private boolean isKeepingBuffersForPrune;
        private @Nullable IoPartition partition;
        private @Nullable FileReadQueue queue;
        private int rowGroup;
        private String tableName;
        private @Nullable MemoryTracker tracker;
        private int validBufs;

        public PageIndexTask(Runnable listener) {
            this.listener = listener;
        }

        public void check() {
            assert !isPending() : "page index task read before it completed";
            CairoException.rethrowCleanupFailure(failure);
        }

        @Override
        public void close() {
            finish();
            synchronized (memLock) {
                Misc.free(bufMeta);
                Misc.free(filterStubs);
                Misc.free(offsetCols);
                Misc.free(plannedRanges);
                tracker = null;
                readMemory.setMemoryTracker(null);
                bufMeta.setMemoryTracker(null);
                filterStubs.setMemoryTracker(null);
                offsetCols.setMemoryTracker(null);
                plannedRanges.setMemoryTracker(null);
            }
        }

        /**
         * Releases the temporary index read buffer and the task's partition read-reference after the
         * caller finishes reading {@link #getBufMeta()}.
         */
        public void finish() {
            validBufs = 0;
            readBytesBuf[0] = 0;
            synchronized (memLock) {
                bufMeta.clear();
                readMemory.free();
            }
            failure = null;
            final IoPartition released = partition;
            partition = null;
            if (released != null) {
                released.releaseForReads();
            }
        }

        public DirectLongList getBufMeta() {
            return bufMeta;
        }

        public long getReadBytes() {
            return readBytesBuf[0];
        }

        public int getValidBufs() {
            return validBufs;
        }

        public boolean hasOom() {
            return hasOom;
        }

        /**
         * Whether the pool still owns this task (until {@link #complete()} clears {@link #queue}).
         */
        public synchronized boolean isInFlight() {
            return queue != null;
        }

        /**
         * Cancels or hands off this task when its owner resets or releases. Returns {@code true}
         * when the task is idle (or was cancelled before starting) and remains reusable; returns
         * {@code false} when the task is running on a worker (or has settled and not yet completed)
         * and has been handed off to close itself on {@link #complete()}.
         */
        public synchronized boolean release(boolean freeBuffers) {
            if (queue != null && (!isPending() || !queue.cancel(this))) {
                isHandedOff = true;
                untrackMemory();
                final FileTask.ReleaseObserver observer = queue.getTaskReleaseObserver();
                if (observer != null) {
                    observer.onHandOff(this);
                }
                return false;
            }
            queue = null;
            if (freeBuffers) {
                close();
            } else {
                finish();
            }
            return true;
        }

        public void submit(
                FileReadQueue queue,
                IoPartition partition,
                String tableName,
                int rowGroup,
                @Nullable DirectLongList filters,
                @Nullable DirectIntList projectedCols,
                long gapBytes,
                long allocator,
                boolean keepBuffersForPrune,
                @Nullable MemoryTracker tracker
        ) {
            synchronized (this) {
                assert !isPending() && !isHandedOff && this.partition == null && this.queue == null : "page index task already active";
                synchronized (memLock) {
                    isUntracked = false;
                    inFlightTailBytes = 0;
                    if (this.tracker != tracker) {
                        readMemory.free();
                        Misc.free(bufMeta);
                        Misc.free(filterStubs);
                        Misc.free(offsetCols);
                        Misc.free(plannedRanges);
                        this.tracker = tracker;
                        readMemory.setMemoryTracker(tracker);
                        bufMeta.setMemoryTracker(tracker);
                        filterStubs.setMemoryTracker(tracker);
                        offsetCols.setMemoryTracker(tracker);
                        plannedRanges.setMemoryTracker(tracker);
                    }
                    bufMeta.reopen();
                    bufMeta.clear();
                    plannedRanges.reopen();
                    plannedRanges.clear();
                    filterStubs.reopen();
                    filterStubs.clear();
                    if (filters != null) {
                        for (long i = 0, n = filters.size(); i < n; i++) {
                            filterStubs.add(filters.get(i));
                        }
                    }
                    offsetCols.reopen();
                    offsetCols.clear();
                    if (projectedCols != null) {
                        for (long i = 0, n = projectedCols.size(); i < n; i++) {
                            offsetCols.add(projectedCols.get(i));
                        }
                    }
                }
                this.tableName = tableName;
                this.rowGroup = rowGroup;
                this.gapBytes = gapBytes;
                this.allocator = allocator;
                this.isKeepingBuffersForPrune = keepBuffersForPrune;
                this.validBufs = 0;
                this.readBytesBuf[0] = 0;
                this.failure = null;
                this.hasOom = false;
                this.queue = queue;
                partition.acquireForReads();
                this.partition = partition;
            }
            queue.submit(this);
        }

        @Override
        protected void complete() {
            synchronized (this) {
                final FileReadQueue released = queue;
                queue = null;
                if (isHandedOff) {
                    try {
                        close();
                    } finally {
                        final FileTask.ReleaseObserver observer = released != null ? released.getTaskReleaseObserver() : null;
                        if (observer != null) {
                            observer.onSettled(this);
                        }
                    }
                    return;
                }
            }
            listener.run();
        }

        @Override
        protected void execute() {
            try {
                final IoPartition p = partition;
                if (p == null) {
                    return;
                }
                validBufs = p.getParquetFile().loadRgIndexBuffers(
                        rowGroup,
                        tableName,
                        p.getPartitionIndex(),
                        filterStubs.size() > 0 ? filterStubs : null,
                        offsetCols.size() > 0 ? offsetCols : null,
                        gapBytes,
                        allocator,
                        isKeepingBuffersForPrune,
                        plannedRanges,
                        plannedRangesView,
                        extentPlan,
                        readMemory,
                        bufMeta,
                        readBytesBuf,
                        this
                );
            } catch (Throwable th) {
                validBufs = 0;
                synchronized (memLock) {
                    bufMeta.clear();
                    readMemory.free();
                }
                failure = th;
            }
        }

        private long allocTailBuffer(long rawSize) {
            synchronized (memLock) {
                if (isUntracked) {
                    return 0;
                }
                final long raw = Unsafe.malloc(rawSize, MemoryTag.NATIVE_TABLE_READER, tracker);
                inFlightTailBytes = rawSize;
                return raw;
            }
        }

        private void detachTailBuffer() {
            synchronized (memLock) {
                if (inFlightTailBytes > 0) {
                    Unsafe.releaseHeldMemory(inFlightTailBytes, tracker);
                    inFlightTailBytes = 0;
                }
            }
        }

        private void freeTailBuffer(long raw, long rawSize) {
            synchronized (memLock) {
                final MemoryTracker freeTracker = inFlightTailBytes > 0 ? tracker : null;
                inFlightTailBytes = 0;
                Unsafe.free(raw, rawSize, MemoryTag.NATIVE_TABLE_READER, freeTracker);
            }
        }

        private void markOom() {
            hasOom = true;
        }

        private void untrackMemory() {
            synchronized (memLock) {
                isUntracked = true;
                final MemoryTracker current = tracker;
                if (current != null) {
                    final long listBytes = (bufMeta.getCapacity() + filterStubs.getCapacity() + plannedRanges.getCapacity()) * Long.BYTES
                            + offsetCols.getCapacity() * Integer.BYTES;
                    Unsafe.releaseHeldMemory(listBytes + inFlightTailBytes, current);
                    inFlightTailBytes = 0;
                    readMemory.untrack();
                    bufMeta.setMemoryTracker(null);
                    filterStubs.setMemoryTracker(null);
                    offsetCols.setMemoryTracker(null);
                    plannedRanges.setMemoryTracker(null);
                    tracker = null;
                }
            }
        }
    }

    private static final class PlannedRanges implements ExtentPlan.Ranges {
        private int count;
        private DirectLongList ranges;

        @Override
        public int count() {
            return count;
        }

        @Override
        public long hi(int index) {
            return ranges.get(2L * index + 1);
        }

        @Override
        public long lo(int index) {
            return ranges.get(2L * index);
        }

        private void of(DirectLongList ranges, int count) {
            this.ranges = ranges;
            this.count = count;
        }
    }
}
