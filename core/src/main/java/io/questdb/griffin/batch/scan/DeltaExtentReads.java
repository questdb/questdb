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

import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.read.FileRead;
import io.questdb.cairo.read.FileReadListener;
import io.questdb.cairo.read.FileReadQueue;
import io.questdb.cairo.read.FileTask;
import io.questdb.cairo.sql.PartitionFrameDecoder;
import io.questdb.std.BoolList;
import io.questdb.std.DirectLongList;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.Utf8SequenceIntHashMap;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Fiber-safe asynchronous extent reader for Delta Run/Part extent plans on {@link FileReadQueue}.
 * <p>
 * Runs two non-blocking phases on the file read pool:
 * <ol>
 *     <li>Opens all unique Run/Part files and stats their lengths in one {@link FileTask}.</li>
 *     <li>Allocates one contiguous 4096-aligned native buffer and submits all extent
 *         {@link FileRead}s in parallel, waking the owner via {@code wakeListener}.</li>
 * </ol>
 * Extends {@link BufferOwner} so downstream {@link BatchView}s and decode resources can pin
 * the external extent buffer with zero copies. Cancelling or releasing while I/O is in flight
 * never blocks: in-flight tasks/reads hand off cleanup and release memory upon settlement.
 */
final class DeltaExtentReads extends BufferOwner implements FileReadListener {
    private static final long MAX_RETAINED_DATA_BUFFER_BYTES = 4L << 20;
    private static final long OWNER_HOLD = 1L << 62;
    private static final int PHASE_IDLE = 0;
    private static final int PHASE_OPENING = 1;
    private static final int PHASE_READING = 2;
    private static final int PHASE_READY = 3;
    private static final long READ_HOLD = (1L << 32) + 1L;
    private final Utf8SequenceIntHashMap bufferedPathMap = new Utf8SequenceIntHashMap();
    private final DirectLongList descriptors = new DirectLongList(16, MemoryTag.NATIVE_TABLE_READER, true);
    private final Utf8SequenceIntHashMap directPathMap = new Utf8SequenceIntHashMap();
    private final DirectLongList externalBuffers = new DirectLongList(16, MemoryTag.NATIVE_TABLE_READER, true);
    private final IntList extentFileIndexes = new IntList();
    private final LongList extentOffsets = new LongList();
    private final LongList extentReadLens = new LongList();
    private final BoolList extentDirectFlags = new BoolList();
    private final LongList extentAlignedOffsets = new LongList();
    private final LongList extentEndOffsets = new LongList();
    private final LongList extentDstAddrs = new LongList();
    private final FilesFacade ff;
    private final BoolList fileDirectFlags = new BoolList();
    private final LongList fileFds = new LongList();
    private final LongList fileLengths = new LongList();
    private final ObjList<Path> filePaths = new ObjList<>();
    private final OpenTask openTask = new OpenTask();
    private final ObjList<FileRead> reads = new ObjList<>();
    private final AtomicLong readState = new AtomicLong(OWNER_HOLD);
    private final ObjList<Path> sparePaths = new ObjList<>();
    private final ObjList<FileRead> spareReads = new ObjList<>();
    private final DirectUtf8String utf8View = new DirectUtf8String();
    private final Runnable wakeListener;
    private long alignedAddr;
    private long dataRawAddr;
    private long dataRawSize;
    private int extentCount;
    private boolean isHandedOff;
    private boolean isOpenTaskInFlight;
    private long neededBytes;
    private @Nullable Throwable openFailure;
    private long pathsBufAddr;
    private long pathsBufCap;
    private int phase = PHASE_IDLE;
    private @Nullable FileReadQueue queue;
    private long readBytes;
    private @Nullable MemoryTracker retainedTracker;
    private @Nullable MemoryTracker tracker;

    DeltaExtentReads(FilesFacade ff, Runnable wakeListener) {
        this.ff = ff;
        this.wakeListener = wakeListener;
        acquire();
    }

    @Override
    public long getCapacity() {
        return dataRawSize
                + pathsBufCap
                + descriptors.getCapacity() * Long.BYTES
                + externalBuffers.getCapacity() * Long.BYTES;
    }

    @Override
    public void onReadComplete(FileRead read) {
        completeRead(READ_HOLD);
    }

    /**
     * Advances the async state machine. Returns {@code true} once all extents have been read
     * into {@link #getExternalBuffers()} and all temporary FDs are closed.
     */
    boolean advance() {
        if (phase == PHASE_READY) {
            return true;
        }
        if (phase == PHASE_IDLE) {
            return false;
        }
        if (phase == PHASE_OPENING) {
            synchronized (openTask) {
                if (isOpenTaskInFlight) {
                    return false;
                }
            }
            if (openFailure != null) {
                final Throwable failure = openFailure;
                openFailure = null;
                phase = PHASE_IDLE;
                closeFileDescriptors();
                CairoException.rethrowCleanupFailure(failure);
            }
            submitReads();
            if ((int) readState.get() != 0) {
                return false;
            }
        }
        if (phase == PHASE_READING) {
            if ((int) readState.get() != 0) {
                return false;
            }
            try {
                finishReads();
            } catch (Throwable th) {
                phase = PHASE_IDLE;
                throw th;
            }
            phase = PHASE_READY;
            return true;
        }
        return false;
    }

    DirectLongList getExternalBuffers() {
        assert phase == PHASE_READY;
        return externalBuffers;
    }

    long getNeededBytes() {
        return neededBytes;
    }

    long getReadBytes() {
        return readBytes;
    }

    boolean isIdle() {
        return phase == PHASE_IDLE;
    }

    boolean isReady() {
        return phase == PHASE_READY;
    }

    /**
     * Releases the creator's reference. Cancels queued tasks/reads without blocking; if any
     * task or read is executing on a worker, hands cleanup over to its completion.
     */
    @Nullable Throwable letGo(@Nullable Throwable failure) {
        if (phase == PHASE_OPENING) {
            final FileReadQueue q = queue;
            if (q != null) {
                if (q.cancel(openTask)) {
                    synchronized (openTask) {
                        isOpenTaskInFlight = false;
                    }
                } else {
                    synchronized (openTask) {
                        if (isOpenTaskInFlight) {
                            isHandedOff = true;
                            retainTrackerForHandOff();
                            final FileTask.ReleaseObserver observer = q.getTaskReleaseObserver();
                            if (observer != null) {
                                observer.onHandOff(openTask);
                            }
                            return failure;
                        }
                    }
                }
            }
        } else if (phase == PHASE_READING) {
            dropQueuedReads();
            if (readState.get() != OWNER_HOLD) {
                isHandedOff = true;
                retainTrackerForHandOff();
                if (readState.addAndGet(-OWNER_HOLD) == 0) {
                    settleHandOff();
                }
                return failure;
            }
        }
        try {
            closeFileDescriptors();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        return release(failure);
    }

    /**
     * Resets this instance for reuse when idle or ready and not retained elsewhere, keeping
     * pooled {@link Path}, {@link FileRead}, and descriptor buffers warm with zero GC.
     * Returns {@code false} if in-flight or retained, in which case the caller must call
     * {@link #letGo(Throwable)}.
     */
    boolean tryResetForReuse() {
        if ((phase != PHASE_IDLE && phase != PHASE_READY) || isHandedOff || isShared() || isUnreferenced()) {
            return false;
        }
        closeFileDescriptors();
        if (dataRawSize > MAX_RETAINED_DATA_BUFFER_BYTES) {
            freeDataBuffer();
        }
        recyclePathsAndReads();
        bufferedPathMap.clear();
        directPathMap.clear();
        descriptors.clear();
        externalBuffers.clear();
        fileDirectFlags.clear();
        fileFds.clear();
        fileLengths.clear();
        extentFileIndexes.clear();
        extentOffsets.clear();
        extentReadLens.clear();
        extentDirectFlags.clear();
        extentAlignedOffsets.clear();
        extentEndOffsets.clear();
        extentDstAddrs.clear();
        extentCount = 0;
        openFailure = null;
        neededBytes = 0;
        readBytes = 0;
        queue = null;
        phase = PHASE_IDLE;
        return true;
    }

    /**
     * Reads the descriptors and paths from {@code plan} (pure in-memory metadata) and submits
     * the async open task on {@code queue}. Returns {@code true} immediately when the plan has
     * zero extents or completes synchronously.
     */
    boolean start(
            PartitionFrameDecoder decoder,
            long plan,
            FileReadQueue queue,
            @Nullable MemoryTracker tracker
    ) {
        assert phase == PHASE_IDLE : "DeltaExtentReads already started";
        this.queue = queue;
        if (this.tracker != tracker) {
            freeDataBuffer();
            freePathsBuffer();
            descriptors.close();
            externalBuffers.close();
            this.tracker = tracker;
            this.descriptors.setMemoryTracker(tracker);
            this.externalBuffers.setMemoryTracker(tracker);
        }
        this.neededBytes = 0;
        this.readBytes = 0;
        this.openFailure = null;

        extentCount = decoder.getExtentPlanCount(plan);
        if (extentCount == 0) {
            externalBuffers.reopen();
            externalBuffers.clear();
            phase = PHASE_READY;
            return true;
        }

        descriptors.reopen();
        decoder.writeExtentPlanDescriptors(plan, descriptors);
        final int pathsSize = decoder.getExtentPlanPathsSize(plan);
        if (pathsSize < 0) {
            throw CairoException.critical(0).put("negative delta extent plan paths size [size=").put(pathsSize).put(']');
        }
        if (pathsSize > 0) {
            ensurePathsBuffer(pathsSize);
            final int written = decoder.writeExtentPlanPaths(plan, pathsBufAddr, pathsSize);
            if (written != pathsSize) {
                throw CairoException.critical(0)
                        .put("delta extent plan path copy mismatch [expected=").put(pathsSize)
                        .put(", written=").put(written).put(']');
            }
        }
        extractUniqueFiles(pathsBufAddr, pathsSize);

        phase = PHASE_OPENING;
        synchronized (openTask) {
            isOpenTaskInFlight = true;
            isHandedOff = false;
        }
        try {
            queue.submit(openTask);
        } catch (Throwable th) {
            synchronized (openTask) {
                isOpenTaskInFlight = false;
            }
            phase = PHASE_IDLE;
            try {
                closeFileDescriptors();
            } catch (Throwable closeErr) {
                Misc.foldCleanupFailure(th, closeErr);
            }
            throw th;
        }
        return advance();
    }

    @Override
    public @Nullable Throwable free(@Nullable Throwable failure) {
        try {
            closeFileDescriptors();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        freeDataBuffer();
        freePathsBuffer();
        descriptors.close();
        descriptors.setMemoryTracker(null);
        externalBuffers.close();
        externalBuffers.setMemoryTracker(null);
        bufferedPathMap.clear();
        directPathMap.clear();
        Misc.freeObjListAndClear(filePaths);
        Misc.freeObjListAndClear(sparePaths);
        fileDirectFlags.clear();
        fileFds.clear();
        fileLengths.clear();
        extentFileIndexes.clear();
        extentOffsets.clear();
        extentReadLens.clear();
        extentDirectFlags.clear();
        extentAlignedOffsets.clear();
        extentEndOffsets.clear();
        extentDstAddrs.clear();
        reads.clear();
        spareReads.clear();
        phase = PHASE_IDLE;
        queue = null;
        tracker = null;
        return failure;
    }

    @Override
    public @Nullable MemoryTracker getMemoryTracker() {
        return tracker;
    }

    private void closeFileDescriptors() {
        CairoException firstError = null;
        for (int i = 0, n = fileFds.size(); i < n; i++) {
            final long fd = fileFds.getQuick(i);
            if (fd != -1) {
                fileFds.setQuick(i, -1);
                if (!ff.close(fd) && firstError == null) {
                    firstError = CairoException.critical(ff.errno())
                            .put("could not close delta extent file [fd=").put(fd).put(']');
                }
            }
        }
        if (firstError != null) {
            throw firstError;
        }
    }

    private void completeRead(long count) {
        final long remaining = readState.addAndGet(-count);
        if (remaining == 0) {
            settleHandOff();
            return;
        }
        if ((int) remaining == 0) {
            wakeListener.run();
        }
    }

    private void dropQueuedReads() {
        final FileReadQueue q = queue;
        if (q == null) {
            return;
        }
        for (int i = 0, n = reads.size(); i < n; i++) {
            final FileRead read = reads.getQuick(i);
            if (read != null && q.cancel(read)) {
                readBytes -= read.getLength();
                readState.addAndGet(-READ_HOLD);
            }
        }
    }

    private void recyclePathsAndReads() {
        for (int i = 0, n = filePaths.size(); i < n; i++) {
            sparePaths.add(filePaths.getQuick(i));
        }
        filePaths.clear();
        for (int i = 0, n = reads.size(); i < n; i++) {
            final FileRead read = reads.getQuick(i);
            if (read != null) {
                spareReads.add(read);
            }
        }
        reads.clear();
    }

    private Path takePath() {
        final int n = sparePaths.size();
        if (n > 0) {
            final Path p = sparePaths.getQuick(n - 1);
            sparePaths.setPos(n - 1);
            return p;
        }
        return new Path();
    }

    private FileRead takeRead() {
        final int n = spareReads.size();
        if (n > 0) {
            final FileRead r = spareReads.getQuick(n - 1);
            spareReads.setPos(n - 1);
            return r;
        }
        return new FileRead();
    }

    private void ensurePathsBuffer(int requiredSize) {
        if (pathsBufAddr != 0 && pathsBufCap >= requiredSize) {
            return;
        }
        final long newCap = Math.max(256L, Math.max(pathsBufCap * 2L, requiredSize));
        final long newAddr = Unsafe.malloc(newCap, MemoryTag.NATIVE_TABLE_READER, tracker);
        freePathsBuffer();
        pathsBufAddr = newAddr;
        pathsBufCap = newCap;
    }

    private void extractUniqueFiles(long pathsAddr, int pathsSize) {
        recyclePathsAndReads();
        bufferedPathMap.clear();
        directPathMap.clear();
        fileDirectFlags.clear();
        fileFds.clear();
        fileLengths.clear();
        extentFileIndexes.clear();
        extentOffsets.clear();
        extentReadLens.clear();
        extentDirectFlags.clear();
        for (int i = 0; i < extentCount; i++) {
            final long base = (long) i * PartitionFrameDecoder.EXTENT_DESCRIPTOR_LONGS;
            final long pathOffLen = descriptors.get(base);
            final long fileOffset = descriptors.get(base + 1);
            final long readLen = descriptors.get(base + 2);
            final long flags = descriptors.get(base + 3);
            final int pathOff = (int) (pathOffLen >>> 32);
            final int pathLen = (int) (pathOffLen & 0xffff_ffffL);
            if (pathOff < 0 || pathLen < 0 || (long) pathOff + pathLen > pathsSize) {
                throw CairoException.critical(0)
                        .put("delta extent plan path out of bounds [pathOff=").put(pathOff)
                        .put(", pathLen=").put(pathLen)
                        .put(", pathsSize=").put(pathsSize).put(']');
            }
            final boolean isDirect = (flags & PartitionFrameDecoder.EXTENT_FLAG_DIRECT_IO) != 0;
            utf8View.of(pathsAddr + pathOff, pathsAddr + pathOff + pathLen);

            final Utf8SequenceIntHashMap pathMap = isDirect ? directPathMap : bufferedPathMap;
            final int keyIndex = pathMap.keyIndex(utf8View);
            final int fileIdx;
            if (keyIndex < 0) {
                fileIdx = pathMap.valueAt(keyIndex);
            } else {
                fileIdx = filePaths.size();
                final Path pathCopy = takePath().of(utf8View);
                filePaths.add(pathCopy);
                pathMap.putAt(keyIndex, pathCopy, fileIdx);
                fileDirectFlags.add(isDirect);
                fileFds.add(-1L);
                fileLengths.add(-1L);
            }
            extentFileIndexes.add(fileIdx);
            extentOffsets.add(fileOffset);
            extentReadLens.add(readLen);
            extentDirectFlags.add(isDirect);
        }
    }

    private void finishReads() {
        try {
            externalBuffers.reopen();
            externalBuffers.clear();
            externalBuffers.ensureCapacity((long) extentCount * PartitionFrameDecoder.EXTERNAL_BUFFER_LONGS);
            for (int i = 0; i < extentCount; i++) {
                final long fileOffset = extentOffsets.getQuick(i);
                final long endOffset = extentEndOffsets.getQuick(i);
                final long alignedOffset = extentAlignedOffsets.getQuick(i);
                final long dstAddr = extentDstAddrs.getQuick(i);
                final long validLen = endOffset - fileOffset;
                if (validLen <= 0) {
                    externalBuffers.add(0L);
                    externalBuffers.add(0L);
                    externalBuffers.add(0L);
                    externalBuffers.add(0L);
                    continue;
                }
                final FileRead read = reads.getQuick(i);
                final long bytesRead = read.getResult();
                final long required = endOffset - alignedOffset;
                if (bytesRead < required) {
                    final int fileIdx = extentFileIndexes.getQuick(i);
                    throw CairoException.critical(bytesRead < 0 ? read.getErrno() : 0)
                            .put("could not read delta extent [path=").put(filePaths.getQuick(fileIdx))
                            .put(", offset=").put(alignedOffset)
                            .put(", size=").put(read.getLength())
                            .put(", required=").put(required)
                            .put(", read=").put(bytesRead).put(']');
                }
                final long dataAddr = dstAddr + (fileOffset - alignedOffset);
                externalBuffers.add(dataAddr);
                externalBuffers.add(validLen);
                externalBuffers.add(0L);
                externalBuffers.add(0L);
            }
        } finally {
            closeFileDescriptors();
        }
    }

    private void freeDataBuffer() {
        if (dataRawAddr != 0) {
            dataRawAddr = Unsafe.free(dataRawAddr, dataRawSize, MemoryTag.NATIVE_TABLE_READER, tracker);
            dataRawSize = 0;
            alignedAddr = 0;
        }
    }

    private void freePathsBuffer() {
        if (pathsBufAddr != 0) {
            pathsBufAddr = Unsafe.free(pathsBufAddr, pathsBufCap, MemoryTag.NATIVE_TABLE_READER, tracker);
            pathsBufCap = 0;
        }
    }

    private void retainTrackerForHandOff() {
        if (retainTracker(tracker)) {
            retainedTracker = tracker;
            return;
        }
        Unsafe.releaseHeldMemory(dataRawSize, tracker);
        Unsafe.releaseHeldMemory(pathsBufCap, tracker);
        Unsafe.releaseHeldMemory(descriptors.getCapacity() * Long.BYTES, tracker);
        Unsafe.releaseHeldMemory(externalBuffers.getCapacity() * Long.BYTES, tracker);
        descriptors.setMemoryTracker(null);
        externalBuffers.setMemoryTracker(null);
        tracker = null;
    }

    private void settleHandOff() {
        final MemoryTracker retained = retainedTracker;
        retainedTracker = null;
        CairoException.rethrowCleanupFailure(releaseWithRetainedTracker(retained, null));
    }

    private void submitReads() {
        extentAlignedOffsets.clear();
        extentEndOffsets.clear();
        extentDstAddrs.clear();
        long totalBufBytes = 0;
        long maxAlignment = Long.BYTES;
        try {
            for (int i = 0; i < extentCount; i++) {
                final int fileIdx = extentFileIndexes.getQuick(i);
                final long fileLen = fileLengths.getQuick(fileIdx);
                final long fileOffset = extentOffsets.getQuick(i);
                final long readLen = extentReadLens.getQuick(i);
                final boolean isDirect = extentDirectFlags.get(i);
                final long alignment = isDirect ? Files.DIRECT_IO_ALIGNMENT : Long.BYTES;
                if (alignment > maxAlignment) {
                    maxAlignment = alignment;
                }
                if (fileOffset < 0 || readLen < 0 || fileOffset > fileLen || readLen > fileLen - fileOffset) {
                    throw CairoException.critical(0)
                            .put("delta extent out of file bounds [path=").put(filePaths.getQuick(fileIdx))
                            .put(", offset=").put(fileOffset)
                            .put(", length=").put(readLen)
                            .put(", fileLength=").put(fileLen).put(']');
                }
                final long endOffset = fileOffset + readLen;
                final long alignedOffset = isDirect ? (fileOffset & -alignment) : fileOffset;
                if (isDirect && endOffset > Long.MAX_VALUE - (alignment - 1L)) {
                    throw CairoException.critical(0)
                            .put("delta extent aligned end overflow [endOffset=").put(endOffset).put(']');
                }
                final long alignedEnd = endOffset > fileOffset
                        ? (isDirect ? ((endOffset + alignment - 1L) & -alignment) : endOffset)
                        : alignedOffset;
                final long alignedLen = alignedEnd - alignedOffset;
                extentAlignedOffsets.add(alignedOffset);
                extentEndOffsets.add(endOffset);
                neededBytes += readLen;
                if (alignedLen > 0) {
                    if (totalBufBytes > Long.MAX_VALUE - (alignment - 1L)) {
                        throw CairoException.critical(0).put("delta extent buffer size overflow");
                    }
                    totalBufBytes = (totalBufBytes + alignment - 1L) & -alignment;
                    if (alignedLen > Long.MAX_VALUE - totalBufBytes) {
                        throw CairoException.critical(0).put("delta extent buffer size overflow");
                    }
                    extentDstAddrs.add(totalBufBytes);
                    totalBufBytes += alignedLen;
                } else {
                    extentDstAddrs.add(0L);
                }
            }

            if (totalBufBytes > 0) {
                final long slack = maxAlignment > Long.BYTES ? maxAlignment : 0L;
                if (totalBufBytes > Long.MAX_VALUE - slack - 4095L) {
                    throw CairoException.critical(0).put("delta extent allocation size overflow");
                }
                final long requiredRawSize = (totalBufBytes + slack + 4095L) & -4096L;
                if (dataRawAddr == 0 || requiredRawSize > dataRawSize) {
                    freeDataBuffer();
                    dataRawAddr = Unsafe.malloc(requiredRawSize, MemoryTag.NATIVE_TABLE_READER, tracker);
                    dataRawSize = requiredRawSize;
                }
                alignedAddr = (dataRawAddr + maxAlignment - 1L) & -maxAlignment;
            } else {
                alignedAddr = 0;
            }
        } catch (Throwable th) {
            phase = PHASE_IDLE;
            freeDataBuffer();
            try {
                closeFileDescriptors();
            } catch (Throwable closeErr) {
                Misc.foldCleanupFailure(th, closeErr);
            }
            throw th;
        }

        readState.set(OWNER_HOLD);
        phase = PHASE_READING;
        readState.incrementAndGet();
        boolean isSubmitFailed = false;
        try {
            for (int i = 0, n = reads.size(); i < n; i++) {
                final FileRead oldRead = reads.getQuick(i);
                if (oldRead != null) {
                    spareReads.add(oldRead);
                }
            }
            reads.clear();
            for (int i = 0; i < extentCount; i++) {
                final long fileOffset = extentOffsets.getQuick(i);
                final long endOffset = extentEndOffsets.getQuick(i);
                if (endOffset <= fileOffset) {
                    reads.add(null);
                    continue;
                }
                final int fileIdx = extentFileIndexes.getQuick(i);
                final long fd = fileFds.getQuick(fileIdx);
                final long alignedOffset = extentAlignedOffsets.getQuick(i);
                final boolean isDirect = extentDirectFlags.get(i);
                final long alignment = isDirect ? Files.DIRECT_IO_ALIGNMENT : Long.BYTES;
                final long alignedEnd = isDirect ? ((endOffset + alignment - 1L) & -alignment) : endOffset;
                final long alignedLen = alignedEnd - alignedOffset;
                final long dstAddr = alignedAddr + extentDstAddrs.getQuick(i);
                extentDstAddrs.setQuick(i, dstAddr);
                final FileRead read = takeRead().of(fd, dstAddr, alignedLen, alignedOffset, this);
                reads.add(read);
                readBytes += alignedLen;
                readState.addAndGet(READ_HOLD);
                boolean isSubmitted = false;
                try {
                    queue.submit(read);
                    isSubmitted = true;
                } finally {
                    if (!isSubmitted) {
                        readBytes -= alignedLen;
                        reads.setQuick(i, null);
                        spareReads.add(read);
                        readState.addAndGet(-READ_HOLD);
                    }
                }
            }
        } catch (Throwable th) {
            isSubmitFailed = true;
            dropQueuedReads();
            throw th;
        } finally {
            completeRead(1L);
            if (isSubmitFailed && readState.get() == OWNER_HOLD) {
                phase = PHASE_IDLE;
                try {
                    closeFileDescriptors();
                } catch (Throwable ignored) {
                    // Preserve original submit failure; remaining cleanup runs on letGo/free.
                }
            }
        }
    }

    private final class OpenTask extends FileTask {
        @Override
        protected void complete() {
            final boolean isAlreadyHandedOff;
            final FileReadQueue q;
            synchronized (this) {
                isOpenTaskInFlight = false;
                isAlreadyHandedOff = isHandedOff;
                q = queue;
            }
            if (isAlreadyHandedOff) {
                final FileTask.ReleaseObserver observer = q != null ? q.getTaskReleaseObserver() : null;
                try {
                    settleHandOff();
                } finally {
                    if (observer != null) {
                        observer.onSettled(this);
                    }
                }
                return;
            }
            wakeListener.run();
        }

        @Override
        protected void execute() {
            try {
                for (int i = 0, n = filePaths.size(); i < n; i++) {
                    final Path path = filePaths.getQuick(i);
                    final boolean isDirect = fileDirectFlags.get(i);
                    final long fd = isDirect ? ff.openRODirect(path.$()) : ff.openRONoCache(path.$());
                    if (fd < 0) {
                        throw CairoException.critical(ff.errno())
                                .put("could not open delta extent file [path=").put(path).put(']');
                    }
                    fileFds.setQuick(i, fd);
                    final long length = ff.length(fd);
                    if (length < 0) {
                        throw CairoException.critical(ff.errno())
                                .put("could not stat delta extent file [path=").put(path).put(']');
                    }
                    fileLengths.setQuick(i, length);
                }
            } catch (Throwable th) {
                openFailure = th;
                try {
                    closeFileDescriptors();
                } catch (Throwable closeErr) {
                    Misc.foldCleanupFailure(th, closeErr);
                }
            }
        }
    }
}
