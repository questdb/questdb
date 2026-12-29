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
import io.questdb.griffin.engine.table.parquet.ParquetFileDecoder;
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
 * An external Parquet file opened for explicit {@code io} or {@code direct_io} reads without
 * memory-mapping the file. Reads only the Thrift footer tail via 1-2 aligned {@code pread}
 * calls, parses metadata into a {@link ParquetFileDecoder}, and keeps the descriptor ref-counted
 * so in-flight {@link ChunkWindow} reads or an in-flight async open settle safely on hand-off.
 */
public final class IoParquetFile implements ChunkSource {
    // 64 KiB covers almost all Parquet footers in a single aligned pread.
    private static final long INITIAL_TAIL_READ_BYTES = 64L << 10;
    // Upper bound on Parquet Thrift footer size to reject hostile/corrupt lengths before malloc.
    private static final long MAX_THRIFT_FOOTER_BYTES = 128L << 20;
    private static final long MIN_PARQUET_FILE_SIZE = 12;
    private static final int PARQUET_MAGIC_LE = 'P' | ('A' << 8) | ('R' << 16) | ('1' << 24);
    private static final int PARQUET_TRAILER_LEN = 8;
    private static final AtomicLong NEXT_OPEN_ID = new AtomicLong();

    private final ParquetFileDecoder decoder = new ParquetFileDecoder();
    private final FilesFacade ff;
    private final Runnable listener;
    private final Open openTask = new Open();
    private final Path path = new Path();
    private long cachedTailAddr;
    private long cachedTailLen;
    private long cachedTailOffset;
    private long cachedTailRaw;
    private long cachedTailRawSize;
    private @Nullable Throwable failure;
    private long fd = -1;
    private long fileSize;
    private long footerNeededBytes;
    private long footerReadBytes;
    private boolean isClosing;
    private boolean isDirect;
    private boolean isHandedOff;
    private long openId;
    private @Nullable FileReadQueue openQueue;
    private int readReferences;
    private int references;

    public IoParquetFile(FilesFacade ff, Runnable listener) {
        this.ff = ff;
        this.listener = listener;
    }

    /**
     * Synchronously opens {@code filePath}, reads only its Parquet footer via aligned {@code pread}
     * calls (never calling {@code mmap}), parses metadata into {@code target}, and closes the
     * descriptor. Used at SQL compile time when explicit read mode is active.
     */
    public static void readFooterOnly(
            FilesFacade ff,
            LPSZ filePath,
            boolean isDirect,
            ParquetFileDecoder target
    ) {
        final long fd = openFd(ff, filePath, isDirect);
        Throwable primary = null;
        try {
            final long size = checkFileSize(ff, fd, filePath);
            readFooterFromFd(ff, fd, size, isDirect, filePath, target, null, null);
        } catch (Throwable th) {
            primary = th;
            throw th;
        } finally {
            if (!ff.close(fd)) {
                final CairoException closeErr = CairoException.critical(ff.errno())
                        .put("could not close parquet file [path=").put(filePath).put(", fd=").put(fd).put(']');
                if (primary != null) {
                    Misc.foldCleanupFailure(primary, closeErr);
                } else {
                    throw closeErr;
                }
            }
        }
    }

    /**
     * Takes a reference to this already-open file (for a driver claiming a row group).
     */
    public synchronized void acquire() {
        assert references > 0 && !isHandedOff : "acquiring closed parquet file";
        references++;
    }

    @Override
    public synchronized void acquireForReads() {
        assert references > 0 && !openTask.isPending() : "reads hold a parquet file that is not open";
        references++;
        readReferences++;
    }

    @Override
    public void appendErrorDetails(CairoException sink) {
        sink.put("path=").put(path);
    }

    @Override
    public String invalidChunkPrefix() {
        return "invalid column chunk in parquet file [";
    }

    /**
     * Throws any failure encountered by the async open task once {@link #getPendingOpen()} is null.
     */
    public void checkOpen() {
        assert !openTask.isPending() : "parquet file read before open completed";
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public String describeFile() {
        return "path=" + path;
    }

    @Override
    public long getChunkOffset(int rowGroup, int column) {
        return decoder.getChunkOffset(rowGroup, column);
    }

    @Override
    public long getChunkSize(int rowGroup, int column) {
        return decoder.getChunkSize(rowGroup, column);
    }

    public ParquetFileDecoder getDecoder() {
        return decoder;
    }

    @Override
    public long getFd() {
        return fd;
    }

    @Override
    public long getFileSize() {
        return fileSize;
    }

    public long getFooterNeededBytes() {
        return footerNeededBytes;
    }

    public long getFooterReadBytes() {
        return footerReadBytes;
    }

    @Override
    public long getOpenId() {
        return openId;
    }

    public @Nullable FileTask getPendingOpen() {
        return openTask.isPending() ? openTask : null;
    }

    @Override
    public long getReadAlignment() {
        return isDirect ? Files.DIRECT_IO_ALIGNMENT : Long.BYTES;
    }

    public boolean isDirect() {
        return isDirect;
    }

    @Override
    public synchronized boolean isOpen() {
        return references > 0;
    }

    /**
     * Starts opening {@code filePath} and reading its footer on {@code queue} (or inline when
     * {@code queue} is null), taking the initial reference. Returns {@code false} if a prior
     * release handed an in-flight open off to the pool, in which case the caller allocates a fresh
     * instance.
     */
    public synchronized boolean open(Path filePath, boolean isDirect, @Nullable FileReadQueue queue) {
        if (isHandedOff || openQueue != null || references > 0) {
            return false;
        }
        this.path.of(filePath);
        this.isDirect = isDirect;
        this.failure = null;
        this.fileSize = 0;
        this.footerReadBytes = 0;
        this.footerNeededBytes = 0;
        this.references = 1;
        if (queue == null) {
            openTask.execute();
            openTask.complete();
        } else {
            openQueue = queue;
            try {
                queue.submit(openTask);
            } catch (Throwable th) {
                openQueue = null;
                references = 0;
                throw th;
            }
        }
        return true;
    }

    /**
     * Releases one reference. The last reference closes the decoder and descriptor, cancels a
     * queued open task, or hands an in-flight open task the cleanup responsibility without
     * blocking.
     */
    public void release() {
        Throwable closeFailure = null;
        synchronized (this) {
            assert references > 0;
            if (--references > 0) {
                return;
            }
            if (openQueue != null) {
                final FileReadQueue queue = openQueue;
                if (queue.cancel(openTask)) {
                    openQueue = null;
                } else {
                    isHandedOff = true;
                    final FileTask.ReleaseObserver observer = queue.getTaskReleaseObserver();
                    if (observer != null) {
                        observer.onHandOff(openTask);
                    }
                    return;
                }
            }
            closeFailure = closeResources();
        }
        CairoException.rethrowCleanupFailure(closeFailure);
    }

    @Override
    public synchronized void releaseForReads() {
        assert readReferences > 0;
        readReferences--;
        release();
    }

    /**
     * Marks this file permanently closing and frees its native {@link Path} immediately when no
     * references or open task remain, or defers freeing until the last in-flight read or open task
     * settles.
     */
    public synchronized void closePath() {
        isClosing = true;
        if (!isHandedOff && references == 0 && openQueue == null) {
            Misc.free(path);
        }
    }

    private static long alignUp(long value, long alignment) {
        if (alignment <= 1) {
            return value;
        }
        if (value > Long.MAX_VALUE - (alignment - 1)) {
            throw CairoException.critical(0).put("parquet aligned read offset overflow [value=").put(value).put(']');
        }
        return (value + alignment - 1) & -alignment;
    }

    private static long checkFileSize(FilesFacade ff, long fd, LPSZ filePath) {
        final long size = ff.length(fd);
        if (size < 0) {
            throw CairoException.critical(ff.errno())
                    .put("could not read parquet file size [path=").put(filePath).put(']');
        }
        if (size < MIN_PARQUET_FILE_SIZE) {
            throw CairoException.critical(0)
                    .put("parquet file is too small [path=").put(filePath).put(", size=").put(size).put(']');
        }
        return size;
    }

    private static long openFd(FilesFacade ff, LPSZ filePath, boolean isDirect) {
        final long fd = isDirect ? ff.openRODirect(filePath) : ff.openRONoCache(filePath);
        if (fd < 0) {
            throw CairoException.critical(ff.errno())
                    .put("could not open parquet file [path=").put(filePath).put(']');
        }
        return fd;
    }

    private static void readFooterFromFd(
            FilesFacade ff,
            long fd,
            long fileSize,
            boolean isDirect,
            LPSZ filePath,
            ParquetFileDecoder target,
            @Nullable long[] outStats,
            @Nullable IoParquetFile cacheHost
    ) {
        final long alignment = isDirect ? Files.DIRECT_IO_ALIGNMENT : Long.BYTES;
        final long slack = alignment > 1 ? alignment : 0;
        final long wantLo = Math.max(0L, fileSize - INITIAL_TAIL_READ_BYTES);
        final long alignedLo = alignment > 1 ? (wantLo & -alignment) : wantLo;
        final long alignedHi = alignUp(fileSize, alignment);
        final long readLen = alignedHi - alignedLo;
        if (readLen <= 0 || readLen > Long.MAX_VALUE - slack) {
            throw CairoException.critical(0)
                    .put("invalid parquet tail read length [path=").put(filePath).put(", len=").put(readLen).put(']');
        }

        long totalReadBytes = 0;
        long raw = Unsafe.malloc(readLen + slack, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
        long rawSize = readLen + slack;
        try {
            final long bufAddr = alignment > 1 ? ((raw + alignment - 1) & -alignment) : raw;
            final long bytesRead = ff.read(fd, bufAddr, readLen, alignedLo);
            if (bytesRead < 0 || alignedLo + bytesRead < fileSize) {
                throw CairoException.critical(bytesRead < 0 ? ff.errno() : 0)
                        .put("could not read parquet footer [path=").put(filePath)
                        .put(", offset=").put(alignedLo)
                        .put(", size=").put(fileSize - alignedLo)
                        .put(", read=").put(bytesRead)
                        .put(']');
            }
            totalReadBytes += bytesRead;

            final long trailerOffsetInBuf = fileSize - alignedLo - PARQUET_TRAILER_LEN;
            final int magic = Unsafe.getInt(bufAddr + trailerOffsetInBuf + Integer.BYTES);
            if (magic != PARQUET_MAGIC_LE) {
                throw CairoException.critical(0)
                        .put("invalid parquet file magic [path=").put(filePath).put(']');
            }
            final long footerLen = Integer.toUnsignedLong(Unsafe.getInt(bufAddr + trailerOffsetInBuf));
            if (footerLen == 0 || footerLen > fileSize - MIN_PARQUET_FILE_SIZE || footerLen > MAX_THRIFT_FOOTER_BYTES) {
                throw CairoException.critical(0)
                        .put("invalid parquet footer length [path=").put(filePath)
                        .put(", footerLen=").put(footerLen)
                        .put(", fileSize=").put(fileSize)
                        .put(']');
            }

            final long footerOffset = fileSize - PARQUET_TRAILER_LEN - footerLen;
            final long neededBytes = footerLen + PARQUET_TRAILER_LEN;
            if (footerOffset >= alignedLo) {
                target.ofFooter(
                        bufAddr + (footerOffset - alignedLo),
                        footerLen,
                        fileSize,
                        MemoryTag.NATIVE_PARQUET_PARTITION_DECODER
                );
                // Retain the already-read aligned tail buffer when the file carries a Page Index or
                // Bloom Filters and bytes preceding the footer are already present, avoiding extra preads.
                if (cacheHost != null && alignedLo < footerOffset && (target.hasPageIndex() || target.hasBloomFilters())) {
                    cacheHost.freeCachedTail();
                    cacheHost.cachedTailRaw = raw;
                    cacheHost.cachedTailRawSize = rawSize;
                    cacheHost.cachedTailAddr = bufAddr;
                    cacheHost.cachedTailOffset = alignedLo;
                    cacheHost.cachedTailLen = Math.min(bytesRead, fileSize - alignedLo);
                    raw = 0;
                    rawSize = 0;
                }
            } else {
                // Footer exceeds initial 64 KiB tail read: free first buffer and perform one aligned pread.
                raw = Unsafe.free(raw, rawSize, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                rawSize = 0;

                final long footerEnd = footerOffset + footerLen;
                final long alignedLo2 = alignment > 1 ? (footerOffset & -alignment) : footerOffset;
                final long alignedHi2 = alignUp(footerEnd, alignment);
                final long readLen2 = alignedHi2 - alignedLo2;
                if (readLen2 <= 0 || readLen2 > Long.MAX_VALUE - slack) {
                    throw CairoException.critical(0)
                            .put("invalid parquet footer read length [path=").put(filePath)
                            .put(", len=").put(readLen2).put(']');
                }
                rawSize = readLen2 + slack;
                raw = Unsafe.malloc(rawSize, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                final long bufAddr2 = alignment > 1 ? ((raw + alignment - 1) & -alignment) : raw;
                final long bytesRead2 = ff.read(fd, bufAddr2, readLen2, alignedLo2);
                final long expectedHi2 = Math.min(alignedHi2, fileSize);
                if (bytesRead2 < 0 || alignedLo2 + bytesRead2 < expectedHi2) {
                    throw CairoException.critical(bytesRead2 < 0 ? ff.errno() : 0)
                            .put("could not read parquet footer [path=").put(filePath)
                            .put(", offset=").put(alignedLo2)
                            .put(", size=").put(expectedHi2 - alignedLo2)
                            .put(", read=").put(bytesRead2)
                            .put(']');
                }
                totalReadBytes += bytesRead2;
                target.ofFooter(
                        bufAddr2 + (footerOffset - alignedLo2),
                        footerLen,
                        fileSize,
                        MemoryTag.NATIVE_PARQUET_PARTITION_DECODER
                );
            }
            if (outStats != null) {
                outStats[0] = totalReadBytes;
                outStats[1] = neededBytes;
            }
        } finally {
            if (raw != 0) {
                Unsafe.free(raw, rawSize, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
            }
        }
    }

    private @Nullable Throwable closeResources() {
        freeCachedTail();
        Throwable err = Misc.freeBestEffort(null, decoder);
        final long closed = fd;
        fd = -1;
        fileSize = 0;
        openId = 0;
        failure = null;
        if (closed != -1 && !ff.close(closed)) {
            err = Misc.foldCleanupFailure(
                    err,
                    CairoException.critical(ff.errno())
                            .put("could not close parquet file [path=").put(path).put(", fd=").put(closed).put(']')
            );
        }
        if (isClosing) {
            err = Misc.freeBestEffort(err, path);
        }
        return err;
    }

    private void freeCachedTail() {
        if (cachedTailRaw != 0) {
            cachedTailRaw = Unsafe.free(cachedTailRaw, cachedTailRawSize, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
            cachedTailRawSize = 0;
            cachedTailAddr = 0;
            cachedTailOffset = 0;
            cachedTailLen = 0;
        }
    }

    public boolean tryCachedTailCoverage(DirectLongList ranges, int rangeCount, DirectLongList outBufMeta) {
        final long tailAddr = cachedTailAddr;
        final long tailOff = cachedTailOffset;
        final long tailLen = cachedTailLen;
        if (tailAddr == 0 || tailLen <= 0 || rangeCount <= 0) {
            return false;
        }
        final long tailHi = tailOff + tailLen;
        for (int i = 0; i < rangeCount; i++) {
            final long lo = ranges.get(2L * i);
            final long hi = ranges.get(2L * i + 1);
            if (lo < tailOff || hi > tailHi) {
                return false;
            }
        }
        outBufMeta.clear();
        outBufMeta.add(tailOff);
        outBufMeta.add(tailAddr);
        outBufMeta.add(tailLen);
        return true;
    }

    int loadRgBloomBuffers(
            int rowGroup,
            DirectIntList bloomCols,
            long gapBytes,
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
        if (fd < 0 || !decoder.hasBloomFilters() || bloomCols.size() == 0) {
            return 0;
        }
        final int plannedCount;
        try {
            synchronized (task.memLock) {
                if (task.isUntracked) {
                    return 0;
                }
                plannedCount = decoder.planRgBloomRanges(
                        rowGroup,
                        bloomCols,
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
        synchronized (task.memLock) {
            if (task.isUntracked) {
                return 0;
            }
            if (tryCachedTailCoverage(tmpPlannedRanges, plannedCount, outBufMeta)) {
                return 1;
            }
        }
        final long alignment = getReadAlignment();
        tmpPlannedRangesView.of(tmpPlannedRanges, plannedCount);
        tmpPlan.of(tmpPlannedRangesView, alignment, gapBytes);
        final int extentCount = tmpPlan.getExtentCount();
        if (extentCount == 0) {
            return 0;
        }
        boolean isKeepingMemory = false;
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
                final long bytesRead = ff.read(fd, dstAddr, readLen, alignedLo);
                final long neededHi = tmpPlan.getNeededHi(i);
                final long expectedHi = Math.max(neededHi, Math.min(alignedHi, fileSize));
                if (bytesRead < 0 || alignedLo + bytesRead < expectedHi) {
                    throw CairoException.critical(bytesRead < 0 ? ff.errno() : 0)
                            .put("could not read parquet bloom filter [path=").put(path)
                            .put(", rowGroup=").put(rowGroup)
                            .put(", offset=").put(alignedLo)
                            .put(", size=").put(expectedHi - alignedLo)
                            .put(", read=").put(bytesRead)
                            .put(']');
                }
                if (outReadBytes != null) {
                    outReadBytes[0] += bytesRead;
                }
                final long clampedLen = Math.min(bytesRead, fileSize - alignedLo);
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
            if (validBufs > 0) {
                isKeepingMemory = true;
                return validBufs;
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
            if (!isKeepingMemory) {
                synchronized (task.memLock) {
                    readMemory.free();
                }
            }
        }
    }

    int loadRgIndexBuffers(
            int rowGroup,
            @Nullable DirectLongList filterStubs,
            @Nullable DirectIntList offsetCols,
            long gapBytes,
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
        if (fd < 0 || !decoder.hasPageIndex()) {
            return 0;
        }
        final DirectLongList activeFilters = filterStubs != null && filterStubs.size() > 0 ? filterStubs : null;
        final int plannedCount;
        try {
            synchronized (task.memLock) {
                if (task.isUntracked) {
                    return 0;
                }
                plannedCount = decoder.planRgIndexRanges(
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
        // Fast path: serve all planned index ranges directly from the cached tail buffer with
        // zero additional syscalls and zero allocations.
        final long tailAddr = cachedTailAddr;
        final long tailOff = cachedTailOffset;
        final long tailLen = cachedTailLen;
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
                    decoder.loadRgOffsetIndexes(rowGroup, fileSize, outBufMeta, 1, offsetCols);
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

        final long alignment = getReadAlignment();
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
                final long bytesRead = ff.read(fd, dstAddr, readLen, alignedLo);
                final long neededHi = tmpPlan.getNeededHi(i);
                final long expectedHi = Math.max(neededHi, Math.min(alignedHi, fileSize));
                if (bytesRead < 0 || alignedLo + bytesRead < expectedHi) {
                    throw CairoException.critical(bytesRead < 0 ? ff.errno() : 0)
                            .put("could not read parquet page index [path=").put(path)
                            .put(", rowGroup=").put(rowGroup)
                            .put(", offset=").put(alignedLo)
                            .put(", size=").put(expectedHi - alignedLo)
                            .put(", read=").put(bytesRead)
                            .put(']');
                }
                if (outReadBytes != null) {
                    outReadBytes[0] += bytesRead;
                }
                final long clampedLen = Math.min(bytesRead, fileSize - alignedLo);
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
                decoder.loadRgOffsetIndexes(rowGroup, fileSize, outBufMeta, validBufs, offsetCols);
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

    private synchronized boolean isHandedOff() {
        return isHandedOff;
    }

    private final class Open extends FileTask {
        private final long[] stats = new long[2];

        @Override
        protected void complete() {
            final FileReadQueue queue;
            final boolean isAlreadyHandedOff;
            Throwable closeFailure = null;
            synchronized (IoParquetFile.this) {
                queue = openQueue;
                isAlreadyHandedOff = isHandedOff;
                if (isAlreadyHandedOff) {
                    closeFailure = closeResources();
                    closeFailure = Misc.freeBestEffort(closeFailure, path);
                    openQueue = null;
                } else {
                    openQueue = null;
                }
            }
            if (isAlreadyHandedOff) {
                final FileTask.ReleaseObserver observer = queue != null ? queue.getTaskReleaseObserver() : null;
                if (observer != null) {
                    observer.onSettled(this);
                }
                CairoException.rethrowCleanupFailure(closeFailure);
                return;
            }
            listener.run();
        }

        @Override
        protected void execute() {
            if (isHandedOff()) {
                return;
            }
            long openedFd = -1;
            try {
                openedFd = openFd(ff, path.$(), isDirect);
                final long size = checkFileSize(ff, openedFd, path.$());
                stats[0] = 0;
                stats[1] = 0;
                readFooterFromFd(ff, openedFd, size, isDirect, path.$(), decoder, stats, IoParquetFile.this);
                fd = openedFd;
                openedFd = -1;
                fileSize = size;
                footerReadBytes = stats[0];
                footerNeededBytes = stats[1];
                openId = NEXT_OPEN_ID.incrementAndGet();
            } catch (Throwable th) {
                freeCachedTail();
                Misc.freeBestEffort(th, decoder);
                if (openedFd != -1 && !ff.close(openedFd)) {
                    Misc.foldCleanupFailure(
                            th,
                            CairoException.critical(ff.errno())
                                    .put("could not close parquet file [path=").put(path).put(", fd=").put(openedFd).put(']')
                    );
                }
                failure = th;
            }
        }
    }

    /**
     * Asynchronous {@link FileTask} that loads coalesced {@code ColumnIndex} and {@code OffsetIndex}
     * ranges for one row group of an {@link IoParquetFile} off the compute thread.
     */
    public static final class PageIndexTask extends FileTask implements QuietCloseable {
        private final DirectLongList bufMeta = new DirectLongList(12, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        private final ExtentPlan extentPlan = new ExtentPlan();
        private final DirectLongList filterStubs = new DirectLongList(16, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        private final Runnable listener;
        private final Object memLock = new Object();
        private final DirectIntList offsetCols = new DirectIntList(16, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        private final DirectLongList plannedRanges = new DirectLongList(16, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        private final PlannedRanges plannedRangesView = new PlannedRanges();
        private final long[] readBytesBuf = new long[1];
        private final ReadMemory readMemory = new ReadMemory(null);
        private @Nullable Throwable failure;
        private @Nullable IoParquetFile file;
        private long gapBytes;
        private boolean hasOom;
        private boolean isBloomMode;
        private boolean isHandedOff;
        private boolean isKeepingBuffersForPrune;
        private boolean isUntracked;
        private @Nullable FileReadQueue queue;
        private int rowGroup;
        private @Nullable MemoryTracker tracker;
        private int validBufs;

        public PageIndexTask(Runnable listener) {
            this.listener = listener;
        }

        public void check() {
            assert !isPending() : "page index read before task completed";
            CairoException.rethrowCleanupFailure(failure);
        }

        @Override
        public void close() {
            Throwable failure = null;
            try {
                finish();
            } catch (Throwable th) {
                failure = th;
            } finally {
                synchronized (memLock) {
                    failure = Misc.freeBestEffort(failure, bufMeta);
                    failure = Misc.freeBestEffort(failure, filterStubs);
                    failure = Misc.freeBestEffort(failure, offsetCols);
                    failure = Misc.freeBestEffort(failure, plannedRanges);
                    tracker = null;
                    readMemory.setMemoryTracker(null);
                    bufMeta.setMemoryTracker(null);
                    filterStubs.setMemoryTracker(null);
                    offsetCols.setMemoryTracker(null);
                    plannedRanges.setMemoryTracker(null);
                }
            }
            CairoException.rethrowCleanupFailure(failure);
        }

        public void finish() {
            validBufs = 0;
            readBytesBuf[0] = 0;
            synchronized (memLock) {
                bufMeta.clear();
                readMemory.free();
            }
            failure = null;
            final IoParquetFile released = file;
            file = null;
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

        public synchronized boolean isInFlight() {
            return queue != null;
        }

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
                IoParquetFile file,
                int rowGroup,
                @Nullable DirectLongList filters,
                @Nullable DirectIntList projectedCols,
                long gapBytes,
                boolean keepBuffersForPrune,
                @Nullable MemoryTracker tracker
        ) {
            synchronized (this) {
                assert !isPending() && !isHandedOff && this.file == null && this.queue == null : "page index task already active";
                synchronized (memLock) {
                    isUntracked = false;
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
                this.rowGroup = rowGroup;
                this.gapBytes = gapBytes;
                this.isBloomMode = false;
                this.isKeepingBuffersForPrune = keepBuffersForPrune;
                this.validBufs = 0;
                this.readBytesBuf[0] = 0;
                this.failure = null;
                this.hasOom = false;
                this.queue = queue;
                file.acquireForReads();
                this.file = file;
            }
            try {
                queue.submit(this);
            } catch (Throwable th) {
                synchronized (this) {
                    this.queue = null;
                    finish();
                }
                throw th;
            }
        }

        public void submitBloom(
                FileReadQueue queue,
                IoParquetFile file,
                int rowGroup,
                DirectIntList bloomCols,
                long gapBytes,
                @Nullable MemoryTracker tracker
        ) {
            synchronized (this) {
                assert !isPending() && !isHandedOff && this.file == null && this.queue == null : "page index task already active";
                synchronized (memLock) {
                    isUntracked = false;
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
                    offsetCols.reopen();
                    offsetCols.clear();
                    for (long i = 0, n = bloomCols.size(); i < n; i++) {
                        offsetCols.add(bloomCols.get(i));
                    }
                }
                this.rowGroup = rowGroup;
                this.gapBytes = gapBytes;
                this.isBloomMode = true;
                this.isKeepingBuffersForPrune = true;
                this.validBufs = 0;
                this.readBytesBuf[0] = 0;
                this.failure = null;
                this.hasOom = false;
                this.queue = queue;
                file.acquireForReads();
                this.file = file;
            }
            try {
                queue.submit(this);
            } catch (Throwable th) {
                synchronized (this) {
                    this.queue = null;
                    finish();
                }
                throw th;
            }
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
                final IoParquetFile target = file;
                if (target == null) {
                    return;
                }
                if (isBloomMode) {
                    validBufs = target.loadRgBloomBuffers(
                            rowGroup,
                            offsetCols,
                            gapBytes,
                            plannedRanges,
                            plannedRangesView,
                            extentPlan,
                            readMemory,
                            bufMeta,
                            readBytesBuf,
                            this
                    );
                } else {
                    validBufs = target.loadRgIndexBuffers(
                            rowGroup,
                            filterStubs.size() > 0 ? filterStubs : null,
                            offsetCols.size() > 0 ? offsetCols : null,
                            gapBytes,
                            isKeepingBuffersForPrune,
                            plannedRanges,
                            plannedRangesView,
                            extentPlan,
                            readMemory,
                            bufMeta,
                            readBytesBuf,
                            this
                    );
                }
            } catch (Throwable th) {
                validBufs = 0;
                synchronized (memLock) {
                    bufMeta.clear();
                    readMemory.free();
                }
                failure = th;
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
                    Unsafe.releaseHeldMemory(listBytes, current);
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
