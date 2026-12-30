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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.read.FileReadPool;
import io.questdb.cairo.read.FileReadQueue;
import io.questdb.cairo.read.FileTask;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.RowRetention;
import io.questdb.griffin.engine.functions.table.ParquetFooterCache;
import io.questdb.griffin.engine.functions.table.ReadCsvFunctionFactory;
import io.questdb.griffin.engine.functions.table.ReadCsvRecordCursorFactory;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.griffin.engine.table.csv.CsvNativeDecoder;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.DirectIntList;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Parallel SIMD batch scan for external CSV/TSV files ({@code read_csv()}).
 * <p>
 * Supports both:
 * <ul>
 *     <li>{@code mmap} mode: maps the file with {@code POSIX_MADV_SEQUENTIAL}, splits chunks on exact
 *     RFC-4180 record boundaries using SIMD quote-parity + unquoted newline scanning, and exposes
 *     zero-copy {@code LAYOUT_VARCHAR_SLICE} pointers directly into the mapped file.</li>
 *     <li>Explicit {@code io} / {@code direct_io} mode: never calls {@code mmap}; opens the file
 *     asynchronously via {@link FileReadPool} (resumable {@code BatchOpen}), prefetches 4 MiB aligned
 *     chunks asynchronously, splits on exact RFC-4180 boundaries while copying only the ~100-byte
 *     boundary line between chunks, and exposes zero-copy {@code LAYOUT_VARCHAR_SLICE} pointers
 *     directly into the ref-counted aligned read buffers.</li>
 * </ul>
 */
public final class CsvMorselScan implements MorselScan {
    private static final long DEFAULT_CHUNK_BYTES = 4L << 20;
    private static final Log LOG = LogFactory.getLog(CsvMorselScan.class);
    private static final long MIN_PARALLEL_CHUNK_BYTES = 256L << 10;
    private static final int PREFETCH_DEPTH = 2;
    private static final int WAVE_MAX_CHUNKS = 32;

    private final @Nullable ObjList<PushdownFilterCondition> conditions;
    private final long dataStartOffset;
    private final byte delimiter;
    private final long estimatedRowBytes;
    private final RecordCursorFactory factory;
    private final ReadCsvRecordCursorFactory.FileIdentity fileIdentity;
    private final RecordMetadata fileMetadata;
    private final boolean hasHeader;
    private final boolean hasQuotes;
    private final ObjList<ReadChunkTask> inFlightChunks = new ObjList<>();
    private final boolean isDirectIo;
    private final boolean isExplicitIo;
    private final AtomicInteger openReaders = new AtomicInteger();
    private final ExplicitReadWait openWait = new ExplicitReadWait();
    private final Path path;
    private final DirectIntList projColTypes;
    private final DirectIntList projFileCols;
    private final RecordMetadata projectedMetadata;
    private final CopyOnWriteArrayList<CsvMorselReader> readers = new CopyOnWriteArrayList<>();
    private final ObjList<ReadyMorsel> readyMorsels = new ObjList<>();
    private final long[] waveFirstEvenNl = new long[WAVE_MAX_CHUNKS];
    private final long[] waveFirstOddNl = new long[WAVE_MAX_CHUNKS];
    private final byte[] waveParities = new byte[WAVE_MAX_CHUNKS];
    private final long[] waveRawEnds = new long[WAVE_MAX_CHUNKS];
    private final long[] waveRawStarts = new long[WAVE_MAX_CHUNKS];
    private final long[] waveReadyEnds = new long[WAVE_MAX_CHUNKS];
    private final long[] waveReadyStarts = new long[WAVE_MAX_CHUNKS];

    private long carryAddr;
    private long carryCap;
    private boolean isCarryInQuote;
    private long carryLen;
    private long chunkBytes;
    private @Nullable SqlExecutionCircuitBreaker circuitBreaker;
    private @Nullable CairoConfiguration configuration;
    private long fileSize;
    private long frontierOffset;
    private @Nullable IoCsvFile ioFile;
    private boolean isBomChecked;
    private boolean isEofSubmitted;
    private boolean isHeaderSkipped;
    private boolean isIoFileHeld;
    private boolean isOpen;
    private boolean isOpening;
    private @Nullable MappedFileOwner mappedOwner;
    private long nextDiskOffset;
    private @Nullable FileReadQueue queue;
    private long statBuf;
    private @Nullable MemoryTracker tracker;
    private int waveChunkCount;
    private int waveGeneration;
    private int waveNextReady;
    private int waveNextScan;
    private int waveReadyCount;
    private int waveRemainingScans;

    public CsvMorselScan(
            @Nullable ReadPathPolicy.ReadPath readPath,
            @Nullable CairoConfiguration configuration,
            RecordCursorFactory factory,
            Path path,
            RecordMetadata fileMetadata,
            RecordMetadata projectedMetadata,
            @Nullable ObjList<PushdownFilterCondition> conditions,
            ReadCsvRecordCursorFactory.FileIdentity fileIdentity,
            byte delimiter,
            boolean hasHeader,
            boolean hasQuotes,
            long dataStartOffset,
            long estimatedRowBytes,
            boolean isExplicitIo
    ) {
        if (readPath != null) {
            readPath.onBuild(isExplicitIo ? ReadPathPolicy.Path.EXPLICIT : ReadPathPolicy.Path.MAPPED);
        }
        this.configuration = configuration;
        this.factory = factory;
        this.fileIdentity = fileIdentity;
        this.fileMetadata = fileMetadata;
        this.projectedMetadata = projectedMetadata;
        this.conditions = conditions;
        this.delimiter = delimiter;
        this.hasHeader = hasHeader;
        this.hasQuotes = hasQuotes;
        this.dataStartOffset = dataStartOffset;
        this.estimatedRowBytes = Math.max(16L, estimatedRowBytes);
        this.isExplicitIo = isExplicitIo;
        this.isDirectIo = isExplicitIo && readPath != null && readPath.isDirectIo();

        final int projCount = projectedMetadata.getColumnCount();
        Path ownedPath = null;
        DirectIntList cols = null;
        DirectIntList types = null;
        try {
            ownedPath = new Path().of(path);
            cols = new DirectIntList(Math.max(1, projCount), MemoryTag.NATIVE_TEXT_PARSER_RSS);
            types = new DirectIntList(Math.max(1, projCount), MemoryTag.NATIVE_TEXT_PARSER_RSS);
            for (int i = 0; i < projCount; i++) {
                final String name = projectedMetadata.getColumnName(i);
                final int fileIdx = fileMetadata.getColumnIndex(name);
                if (fileIdx < 0) {
                    throw CairoException.nonCritical().put("projected CSV column not found in file schema [column=").put(name).put(']');
                }
                cols.add(fileIdx);
                types.add(projectedMetadata.getColumnType(i));
            }
        } catch (Throwable th) {
            Throwable cleanup = Misc.freeBestEffort(th, types);
            cleanup = Misc.freeBestEffort(cleanup, cols);
            Misc.freeBestEffort(cleanup, ownedPath);
            throw th;
        }
        this.path = ownedPath;
        this.projFileCols = cols;
        this.projColTypes = types;
    }

    @Override
    public long calculateSize() {
        return -1;
    }

    @Override
    public boolean canLimitRows() {
        return false;
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        if (ioFile != null) {
            try {
                ioFile.closePath();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            ioFile = null;
        }
        if (statBuf != 0) {
            Unsafe.free(statBuf, ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_TEXT_PARSER_RSS);
            statBuf = 0;
        }
        failure = Misc.freeBestEffort(failure, projFileCols);
        failure = Misc.freeBestEffort(failure, projColTypes);
        failure = Misc.freeBestEffort(failure, path);
        failure = Misc.freeObjListBestEffort(failure, conditions);
        failure = Misc.freeBestEffort(failure, factory);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public long estimateRows() {
        if (!isOpen) {
            return -1;
        }
        final long dataBytes = Math.max(0L, fileSize - dataStartOffset);
        if (dataBytes == 0) {
            return 0;
        }
        return Math.max(1L, dataBytes / estimatedRowBytes);
    }

    @Override
    public @Nullable TableScan getFrameScan() {
        return null;
    }

    @Override
    public long getMaxTimestamp() {
        if (!isOpen || fileSize <= dataStartOffset) {
            return Long.MIN_VALUE;
        }
        return Long.MAX_VALUE;
    }

    @Override
    public boolean hasMappedPages() {
        return false;
    }

    @Override
    public boolean isExplicitIo() {
        return isExplicitIo;
    }

    @Override
    public boolean isIndexed() {
        return false;
    }

    @Override
    public boolean isUsingIndex() {
        return false;
    }

    @Override
    public void limitRows(long lo, long hi) {
        throw new UnsupportedOperationException("CsvMorselScan does not support scan-level row limiting");
    }

    @Override
    public MorselReader newReader(
            CairoConfiguration configuration,
            int batchRowCount,
            @Nullable BatchLatestPredicate predicate,
            boolean isFirst
    ) {
        assert predicate == null;
        final CsvMorselReader reader = new CsvMorselReader(this, batchRowCount);
        readers.add(reader);
        return reader;
    }

    @Override
    public void open(SqlExecutionContext executionContext) throws SqlException {
        try {
            openWait.endPending();
            if (isExplicitIo) {
                openExplicit(executionContext);
            } else {
                openMapped(executionContext);
            }
        } catch (QueryPendingException e) {
            throw e;
        } catch (Throwable th) {
            final Throwable cleanup = release(th);
            if (cleanup == th) {
                throw th;
            }
            CairoException.rethrowCleanupFailure(cleanup);
        }
    }

    @Override
    public boolean openTail(SqlExecutionContext context) {
        return false;
    }

    @Override
    public void release() {
        CairoException.rethrowCleanupFailure(release(null));
    }

    @Override
    public long reportedSize() {
        return -1;
    }

    @Override
    public synchronized void rewind() {
        if (!isOpen) {
            return;
        }
        if (isExplicitIo) {
            CairoException.rethrowCleanupFailure(resetExplicitStreams(null));
            nextDiskOffset = 0;
            isBomChecked = false;
            isHeaderSkipped = !hasHeader;
            isCarryInQuote = false;
            isEofSubmitted = fileSize == 0;
            if (!isEofSubmitted) {
                submitPrefetch();
            }
        } else {
            resetMappedWave();
            frontierOffset = computeMappedDataStart();
        }
    }

    @Override
    public @Nullable RowRetention rowRetention() {
        return null;
    }

    @Override
    public boolean supportsFilteredRewind() {
        return true;
    }

    @Override
    public boolean supportsScanPrefilter() {
        return false;
    }

    @Override
    public boolean waitsAtOpen() {
        return isExplicitIo;
    }

    @Override
    public long workBound() {
        return -1;
    }

    synchronized void abortBoundaryWave(int gen) {
        if (gen == waveGeneration && waveRemainingScans > 0) {
            resetMappedWave();
            wakeReaders();
        }
    }

    synchronized void completeBoundaryChunk(int gen, int slot, byte parity, long firstEvenNl, long firstOddNl) {
        if (!isOpen || mappedOwner == null || gen != waveGeneration || waveRemainingScans <= 0) {
            return;
        }
        waveParities[slot] = parity;
        waveFirstEvenNl[slot] = firstEvenNl;
        waveFirstOddNl[slot] = firstOddNl;
        if (--waveRemainingScans > 0) {
            return;
        }
        int ready = 0;
        long activeStart = waveRawStarts[0];
        boolean isInQuote = waveParities[0] != 0;
        for (int i = 1; i < waveChunkCount; i++) {
            final long nl = isInQuote ? waveFirstOddNl[i] : waveFirstEvenNl[i];
            if (nl >= 0) {
                final long cut = waveRawStarts[i] + nl + 1;
                waveReadyStarts[ready] = activeStart;
                waveReadyEnds[ready] = cut;
                ready++;
                activeStart = cut;
            }
            isInQuote ^= (waveParities[i] != 0);
        }
        final long waveRawEnd = waveRawEnds[waveChunkCount - 1];
        final long waveEnd;
        if (waveRawEnd >= fileSize) {
            waveEnd = fileSize;
        } else {
            final long tailNl = CsvNativeDecoder.findFirstUnquotedNewline(
                    mappedOwner.addr + waveRawEnd,
                    fileSize - waveRawEnd,
                    isInQuote,
                    hasQuotes
            );
            waveEnd = tailNl < 0 ? fileSize : waveRawEnd + tailNl + 1;
        }
        if (activeStart < waveEnd) {
            waveReadyStarts[ready] = activeStart;
            waveReadyEnds[ready] = waveEnd;
            ready++;
        }
        frontierOffset = waveEnd;
        waveReadyCount = ready;
        waveNextReady = 0;
        wakeReaders();
    }

    byte getDelimiter() {
        return delimiter;
    }

    int getFileColumnCount() {
        return fileMetadata.getColumnCount();
    }

    long getProjColTypesAddr() {
        return projColTypes.getAddress();
    }

    long getProjFileColsAddr() {
        return projFileCols.getAddress();
    }

    RecordMetadata getProjectedMetadata() {
        return projectedMetadata;
    }

    boolean hasQuotes() {
        return hasQuotes;
    }

    boolean nextMorsel(CsvMorselReader reader) {
        if (isExplicitIo) {
            return nextExplicitMorsel(reader);
        }
        return nextMappedMorsel(reader);
    }

    private static long alignUp(long value, long alignment) {
        if (alignment <= 1) {
            return value;
        }
        if (value > Long.MAX_VALUE - (alignment - 1)) {
            throw CairoException.critical(0).put("CSV aligned read size overflow [value=").put(value).put(']');
        }
        return (value + alignment - 1) & -alignment;
    }

    private static long computeChunkBytes(long size, boolean isDirect) {
        long target;
        if (size <= MIN_PARALLEL_CHUNK_BYTES) {
            target = Math.max(Files.DIRECT_IO_ALIGNMENT, size);
        } else if (size < DEFAULT_CHUNK_BYTES * 4) {
            target = Math.max(MIN_PARALLEL_CHUNK_BYTES, size / 8);
        } else {
            target = DEFAULT_CHUNK_BYTES;
        }
        return alignUp(target, isDirect ? Files.DIRECT_IO_ALIGNMENT : 4096L);
    }

    private void appendCarry(long srcAddr, long len) {
        if (len <= 0) {
            return;
        }
        final long needed = carryLen + len;
        if (needed < 0) {
            throw CairoException.nonCritical().put("CSV record exceeds maximum addressable length");
        }
        if (needed > carryCap) {
            long newCap = Math.max(4096L, carryCap);
            while (newCap < needed) {
                if (newCap > Long.MAX_VALUE / 2) {
                    newCap = needed;
                    break;
                }
                newCap *= 2;
            }
            final long newAddr;
            if (carryAddr == 0) {
                newAddr = Unsafe.malloc(newCap, MemoryTag.NATIVE_TEXT_PARSER_RSS, tracker);
            } else {
                newAddr = Unsafe.realloc(carryAddr, carryCap, newCap, MemoryTag.NATIVE_TEXT_PARSER_RSS, tracker);
            }
            carryAddr = newAddr;
            carryCap = newCap;
        }
        Vect.memcpy(carryAddr + carryLen, srcAddr, len);
        carryLen = needed;
    }

    private long computeMappedDataStart() {
        if (mappedOwner == null || fileSize == 0) {
            return fileSize;
        }
        final long mapAddr = mappedOwner.addr;
        long start = 0;
        if (fileSize >= 3
                && Unsafe.getByte(mapAddr) == (byte) 0xEF
                && Unsafe.getByte(mapAddr + 1) == (byte) 0xBB
                && Unsafe.getByte(mapAddr + 2) == (byte) 0xBF) {
            start = 3;
        }
        if (!hasHeader) {
            return start;
        }
        if (hasQuotes && ReadCsvFunctionFactory.hasMalformedHeaderQuote(mapAddr, start, fileSize, delimiter)) {
            throw CairoException.nonCritical().put("unterminated quoted field in CSV header");
        }
        final long nl = CsvNativeDecoder.findFirstUnquotedNewline(mapAddr + start, fileSize - start, false, hasQuotes);
        if (nl < 0) {
            if (hasQuotes && CsvNativeDecoder.scanQuoteParity(mapAddr + start, fileSize - start) != 0) {
                throw CairoException.nonCritical().put("unterminated quoted field in CSV header");
            }
            return fileSize;
        }
        return start + nl + 1;
    }

    private ReadyMorsel detachCarryAsMorsel() {
        final long addr = carryAddr;
        final long cap = carryCap;
        final long len = carryLen;
        carryAddr = 0;
        carryCap = 0;
        carryLen = 0;
        isCarryInQuote = false;
        final RawBufferOwner owner = new RawBufferOwner(addr, cap, tracker);
        owner.acquire();
        return new ReadyMorsel(owner, addr, len);
    }

    private void freeCarry() {
        if (carryAddr != 0) {
            final long addr = carryAddr;
            final long cap = carryCap;
            carryAddr = 0;
            carryCap = 0;
            carryLen = 0;
            isCarryInQuote = false;
            Unsafe.free(addr, cap, MemoryTag.NATIVE_TEXT_PARSER_RSS, tracker);
        } else {
            carryLen = 0;
            isCarryInQuote = false;
        }
    }

    private boolean nextExplicitMorsel(CsvMorselReader reader) {
        while (true) {
            boolean isAwaitingReads = false;
            synchronized (this) {
                if (circuitBreaker != null) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
                if (!isOpen) {
                    return false;
                }
                if (readyMorsels.size() > 0) {
                    final ReadyMorsel ready = readyMorsels.getQuick(0);
                    readyMorsels.remove(0);
                    // Claim ownership on reader before submitPrefetch() so an OOM in
                    // submitPrefetch() cannot leak ready.owner.
                    reader.claimBuffer(ready.owner, ready.dataAddr, 0, ready.dataLen, true);
                    submitPrefetch();
                    return true;
                }

                submitPrefetch();

                if (inFlightChunks.size() == 0) {
                    if (carryLen > 0) {
                        if (isCarryInQuote) {
                            freeCarry();
                            throw CairoException.nonCritical().put("unterminated quoted field at EOF");
                        }
                        final ReadyMorsel carryMorsel = detachCarryAsMorsel();
                        reader.claimBuffer(carryMorsel.owner, carryMorsel.dataAddr, 0, carryMorsel.dataLen, true);
                        return true;
                    }
                    return false;
                }

                final ReadChunkTask head = inFlightChunks.getQuick(0);
                if (head.isPending()) {
                    reader.observeReads();
                    if (head.isPending()) {
                        if (TaskWait.current() != null) {
                            throw reader.suspend();
                        }
                        isAwaitingReads = true;
                    }
                }

                if (!isAwaitingReads) {
                    inFlightChunks.remove(0);
                    final AlignedChunkOwner chunkBuf;
                    final long bytesRead;
                    final boolean isLastChunk;
                    try {
                        head.checkFailure();
                        chunkBuf = head.takeChunkOwner();
                        bytesRead = head.bytesRead;
                        isLastChunk = head.isLastChunk;
                    } catch (Throwable th) {
                        head.releaseOwned();
                        throw th;
                    }

                    boolean isTransferred = false;
                    Throwable primary = null;
                    try {
                        isTransferred = processCompletedExplicitChunk(chunkBuf, bytesRead, isLastChunk);
                    } catch (Throwable th) {
                        primary = th;
                        throw th;
                    } finally {
                        if (!isTransferred) {
                            final Throwable cleanup = chunkBuf.release(primary);
                            if (primary == null) {
                                CairoException.rethrowCleanupFailure(cleanup);
                            }
                        }
                    }

                    submitPrefetch();
                }
            }
            if (isAwaitingReads) {
                // Block outside monitor so rewind(), release(), or sibling drivers never stall.
                reader.awaitReads();
            }
        }
    }

    private boolean nextMappedMorsel(CsvMorselReader reader) {
        while (true) {
            boolean isAwaitingWave = false;
            synchronized (this) {
                if (circuitBreaker != null) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
                if (!isOpen || mappedOwner == null) {
                    return false;
                }
                if (waveNextReady < waveReadyCount) {
                    final int idx = waveNextReady++;
                    final long start = waveReadyStarts[idx];
                    final long end = waveReadyEnds[idx];
                    mappedOwner.retain();
                    reader.claimBuffer(mappedOwner, mappedOwner.addr + start, 0, end - start, true);
                    return true;
                }
                if (waveNextScan < waveChunkCount) {
                    final int slot = waveNextScan++;
                    mappedOwner.retain();
                    reader.claimBoundaryScan(
                            mappedOwner,
                            waveGeneration,
                            slot,
                            mappedOwner.addr + waveRawStarts[slot],
                            waveRawEnds[slot] - waveRawStarts[slot]
                    );
                    return true;
                }
                if (waveRemainingScans > 0) {
                    reader.observeReads();
                    if (waveRemainingScans > 0) {
                        isAwaitingWave = true;
                    }
                } else {
                    if (frontierOffset >= fileSize) {
                        return false;
                    }
                    final long remainingBytes = fileSize - frontierOffset;
                    final int activeReaders = Math.max(1, openReaders.get());
                    if (!hasQuotes || activeReaders <= 1 || remainingBytes <= chunkBytes) {
                        final long mapAddr = mappedOwner.addr;
                        final long chunkStart = frontierOffset;
                        final long rawEnd = Math.min(fileSize, chunkStart + chunkBytes);
                        final long chunkEnd;
                        if (rawEnd >= fileSize) {
                            chunkEnd = fileSize;
                        } else {
                            final boolean isInQuote = hasQuotes
                                    && CsvNativeDecoder.scanQuoteParity(mapAddr + chunkStart, rawEnd - chunkStart) != 0;
                            final long nl = CsvNativeDecoder.findFirstUnquotedNewline(
                                    mapAddr + rawEnd,
                                    fileSize - rawEnd,
                                    isInQuote,
                                    hasQuotes
                            );
                            chunkEnd = nl < 0 ? fileSize : rawEnd + nl + 1;
                        }
                        frontierOffset = chunkEnd;
                        mappedOwner.retain();
                        reader.claimBuffer(mappedOwner, mapAddr + chunkStart, 0, chunkEnd - chunkStart, true);
                        return true;
                    }
                    final int maxChunks = Math.min(activeReaders, WAVE_MAX_CHUNKS);
                    long pos = frontierOffset;
                    int count = 0;
                    while (count < maxChunks && pos < fileSize) {
                        final long rawEnd = Math.min(fileSize, pos + chunkBytes);
                        waveRawStarts[count] = pos;
                        waveRawEnds[count] = rawEnd;
                        pos = rawEnd;
                        count++;
                    }
                    waveChunkCount = count;
                    waveRemainingScans = count;
                    waveNextScan = 1;
                    waveReadyCount = 0;
                    waveNextReady = 0;
                    waveGeneration++;
                    mappedOwner.retain();
                    reader.claimBoundaryScan(
                            mappedOwner,
                            waveGeneration,
                            0,
                            mappedOwner.addr + waveRawStarts[0],
                            waveRawEnds[0] - waveRawStarts[0]
                    );
                    return true;
                }
            }
            if (isAwaitingWave) {
                reader.awaitReads();
            }
        }
    }

    private void openExplicit(SqlExecutionContext executionContext) {
        if (!isOpening) {
            final SqlExecutionCircuitBreaker breaker = executionContext.getCircuitBreaker();
            breaker.statefulThrowExceptionIfTrippedTimeThrottled();
            circuitBreaker = breaker;
            tracker = executionContext.getMemoryTracker();
            configuration = executionContext.getCairoEngine().getConfiguration();
            final FileReadPool pool = executionContext.getCairoEngine().getFileReadPool();
            queue = pool.acquireQueue();
            if (ioFile == null || !ioFile.open(path, isDirectIo, queue)) {
                if (ioFile != null) {
                    ioFile.closePath();
                }
                ioFile = new IoCsvFile(configuration.getFilesFacade(), fileIdentity, openWait::wake);
                final boolean isOpened = ioFile.open(path, isDirectIo, queue);
                assert isOpened;
            }
            isIoFileHeld = true;
            isOpening = true;
        }
        final FileTask pendingOpen = ioFile.getPendingOpen();
        if (pendingOpen != null) {
            while (pendingOpen.isPending()) {
                openWait.observe();
                if (!pendingOpen.isPending()) {
                    break;
                }
                openWait.await(executionContext);
            }
        }
        ioFile.checkOpen();
        fileSize = ioFile.getFileSize();
        chunkBytes = computeChunkBytes(fileSize, isDirectIo);
        nextDiskOffset = 0;
        isBomChecked = false;
        isHeaderSkipped = !hasHeader;
        isCarryInQuote = false;
        isEofSubmitted = fileSize == 0;
        isOpen = true;
        if (!isEofSubmitted) {
            submitPrefetch();
        }
    }

    void onReaderOpened() {
        openReaders.incrementAndGet();
    }

    void onReaderReleased() {
        openReaders.decrementAndGet();
    }

    private void openMapped(SqlExecutionContext executionContext) {
        final SqlExecutionCircuitBreaker breaker = executionContext.getCircuitBreaker();
        breaker.statefulThrowExceptionIfTrippedTimeThrottled();
        circuitBreaker = breaker;
        tracker = executionContext.getMemoryTracker();
        configuration = executionContext.getCairoEngine().getConfiguration();
        final FilesFacade ff = configuration.getFilesFacade();
        if (statBuf == 0) {
            statBuf = Unsafe.malloc(ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_TEXT_PARSER_RSS);
        }
        final long fd = TableUtils.openRO(ff, path.$(), LOG);
        long addr = 0;
        long size = 0;
        try {
            size = ff.length(fd);
            if (size < 0) {
                throw CairoException.critical(ff.errno()).put("could not read CSV file size [path=").put(path).put(']');
            }
            if (!fileIdentity.matchesStat(ff, fd, path.$(), size, statBuf)) {
                throw TableReferenceOutOfDateException.of(path);
            }
            if (size > 0) {
                addr = TableUtils.mapRO(ff, fd, size, MemoryTag.MMAP_IMPORT);
                ff.madvise(addr, size, Files.POSIX_MADV_SEQUENTIAL);
                if (!fileIdentity.matchesPrefix(addr, size)) {
                    throw TableReferenceOutOfDateException.of(path);
                }
            }
        } catch (Throwable th) {
            if (addr != 0) {
                ff.munmap(addr, size, MemoryTag.MMAP_IMPORT);
            }
            ff.close(fd);
            throw th;
        }
        final MappedFileOwner owner = new MappedFileOwner(ff, fd, addr, size);
        owner.acquire();
        mappedOwner = owner;
        fileSize = size;
        chunkBytes = computeChunkBytes(size, false);
        resetMappedWave();
        frontierOffset = computeMappedDataStart();
        isOpen = true;
    }

    /**
     * Splits a completed aligned disk chunk into exact RFC-4180 record ranges,
     * keeping 99.99%+ of the chunk zero-copy while stitching only the split
     * boundary record into {@code carryAddr}.
     *
     * @return {@code true} if ownership of {@code chunkBuf} was transferred to
     * {@code readyMorsels}, {@code false} if the caller must release it
     */
    private boolean processCompletedExplicitChunk(AlignedChunkOwner chunkBuf, long bytesRead, boolean isLastChunk) {
        final long bufAddr = chunkBuf.alignedAddr;
        long offset = 0;

        if (!isBomChecked) {
            isBomChecked = true;
            if (bytesRead >= 3
                    && Unsafe.getByte(bufAddr) == (byte) 0xEF
                    && Unsafe.getByte(bufAddr + 1) == (byte) 0xBB
                    && Unsafe.getByte(bufAddr + 2) == (byte) 0xBF) {
                offset = 3;
            }
        }

        if (!isHeaderSkipped) {
            if (hasQuotes && ReadCsvFunctionFactory.hasMalformedHeaderQuote(bufAddr, offset, bytesRead, delimiter, isCarryInQuote)) {
                throw CairoException.nonCritical().put("unterminated quoted field in CSV header");
            }
            final long nl = CsvNativeDecoder.findFirstUnquotedNewline(
                    bufAddr + offset,
                    bytesRead - offset,
                    isCarryInQuote,
                    hasQuotes
            );
            if (nl < 0) {
                if (hasQuotes) {
                    final boolean hasOddQuotes = CsvNativeDecoder.scanQuoteParity(bufAddr + offset, bytesRead - offset) != 0;
                    isCarryInQuote ^= hasOddQuotes;
                    if (isLastChunk && isCarryInQuote) {
                        throw CairoException.nonCritical().put("unterminated quoted field in CSV header");
                    }
                }
                return false;
            }
            offset += nl + 1;
            isCarryInQuote = false;
            isHeaderSkipped = true;
        }

        if (offset >= bytesRead) {
            return false;
        }

        // Complete any carried partial line from the previous chunk.
        if (carryLen > 0) {
            final long nl = CsvNativeDecoder.findFirstUnquotedNewline(
                    bufAddr + offset,
                    bytesRead - offset,
                    isCarryInQuote,
                    hasQuotes
            );
            if (nl < 0) {
                // Single record spans this entire chunk as well.
                appendCarry(bufAddr + offset, bytesRead - offset);
                if (hasQuotes) {
                    final boolean hasOddQuotes = CsvNativeDecoder.scanQuoteParity(bufAddr + offset, bytesRead - offset) != 0;
                    isCarryInQuote ^= hasOddQuotes;
                }
                if (isLastChunk && carryLen > 0) {
                    if (isCarryInQuote) {
                        freeCarry();
                        throw CairoException.nonCritical().put("unterminated quoted field at EOF");
                    }
                    readyMorsels.add(detachCarryAsMorsel());
                }
                return false;
            }
            final long stitchLen = nl + 1;
            appendCarry(bufAddr + offset, stitchLen);
            offset += stitchLen;
            readyMorsels.add(detachCarryAsMorsel());
            if (offset >= bytesRead) {
                return false;
            }
        }

        // Now `offset < bytesRead` starts on an exact record boundary with `inQuote == false`.
        if (isLastChunk) {
            readyMorsels.add(new ReadyMorsel(chunkBuf, bufAddr + offset, bytesRead - offset));
            return true;
        }

        final long packed = CsvNativeDecoder.findLastUnquotedNewline(
                bufAddr + offset,
                bytesRead - offset,
                false,
                hasQuotes
        );
        if (packed < 0) {
            // No complete line in the remainder; carry all of it into the next chunk.
            appendCarry(bufAddr + offset, bytesRead - offset);
            isCarryInQuote = (packed == -2L);
            return false;
        }

        final long lastNlOff = packed >>> 1;
        final boolean isEndInQuote = (packed & 1L) != 0;
        final long completeLen = lastNlOff + 1;
        final long tailStart = offset + completeLen;
        final long tailLen = bytesRead - tailStart;
        if (tailLen > 0) {
            appendCarry(bufAddr + tailStart, tailLen);
            isCarryInQuote = isEndInQuote;
        } else {
            isCarryInQuote = false;
        }
        // Transfer `chunkBuf` directly with ZERO copies of the 4 MiB body!
        readyMorsels.add(new ReadyMorsel(chunkBuf, bufAddr + offset, completeLen));
        return true;
    }

    private synchronized @Nullable Throwable release(@Nullable Throwable failure) {
        isOpen = false;
        isOpening = false;
        resetMappedWave();
        wakeReaders();
        try {
            openWait.closePending();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        failure = resetExplicitStreams(failure);
        if (mappedOwner != null) {
            final MappedFileOwner owner = mappedOwner;
            mappedOwner = null;
            failure = owner.release(failure);
        }
        if (isIoFileHeld && ioFile != null) {
            isIoFileHeld = false;
            try {
                ioFile.release();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        if (queue != null) {
            final FileReadQueue q = queue;
            queue = null;
            failure = Misc.freeBestEffort(failure, q);
        }
        circuitBreaker = null;
        tracker = null;
        fileSize = 0;
        frontierOffset = 0;
        return failure;
    }

    private void resetMappedWave() {
        waveChunkCount = 0;
        waveNextScan = 0;
        waveRemainingScans = 0;
        waveReadyCount = 0;
        waveNextReady = 0;
        waveGeneration++;
    }

    private @Nullable Throwable resetExplicitStreams(@Nullable Throwable failure) {
        for (int i = 0, n = readyMorsels.size(); i < n; i++) {
            failure = readyMorsels.getQuick(i).owner.release(failure);
        }
        readyMorsels.clear();
        for (int i = 0, n = inFlightChunks.size(); i < n; i++) {
            failure = inFlightChunks.getQuick(i).cancelOrHandOff(queue, failure);
        }
        inFlightChunks.clear();
        try {
            freeCarry();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        return failure;
    }

    private void submitPrefetch() {
        if (!isExplicitIo || ioFile == null || queue == null) {
            return;
        }
        while (!isEofSubmitted && inFlightChunks.size() < PREFETCH_DEPTH && readyMorsels.size() < PREFETCH_DEPTH) {
            if (nextDiskOffset >= fileSize) {
                isEofSubmitted = true;
                break;
            }
            final long offset = nextDiskOffset;
            final long remaining = fileSize - offset;
            final long wantBytes = Math.min(chunkBytes, remaining);
            final long alignment = isDirectIo ? Files.DIRECT_IO_ALIGNMENT : Long.BYTES;
            final long alignedReadLen = alignUp(wantBytes, alignment);
            final boolean isLast = offset + wantBytes >= fileSize;

            final AlignedChunkOwner buf = new AlignedChunkOwner(alignedReadLen, alignment, tracker);
            buf.acquire();
            ioFile.acquire();
            final ReadChunkTask task = new ReadChunkTask(
                    configuration.getFilesFacade(),
                    ioFile,
                    buf,
                    offset,
                    alignedReadLen,
                    wantBytes,
                    isLast,
                    tracker,
                    this::wakeReaders
            );
            nextDiskOffset = offset + wantBytes;
            if (isLast) {
                isEofSubmitted = true;
            }
            inFlightChunks.add(task);
            try {
                task.submit(queue);
            } catch (Throwable th) {
                inFlightChunks.setPos(inFlightChunks.size() - 1);
                CairoException.rethrowCleanupFailure(task.releaseOnSubmitFailure(th));
                throw th;
            }
        }
    }

    private void wakeReaders() {
        for (int i = 0, n = readers.size(); i < n; i++) {
            readers.get(i).wake();
        }
    }

    /**
     * Ref-counted aligned buffer holding one disk chunk read in explicit {@code io} / {@code direct_io} mode.
     */
    private static final class AlignedChunkOwner extends BufferOwner {
        final long alignedAddr;
        private final long rawSize;
        private final @Nullable MemoryTracker tracker;
        private long rawAddr;

        AlignedChunkOwner(long readLen, long alignment, @Nullable MemoryTracker tracker) {
            final long slack = alignment > 1 ? alignment : 0;
            final long total = readLen + slack;
            final long raw = Unsafe.malloc(total, MemoryTag.NATIVE_TEXT_PARSER_RSS, tracker);
            this.rawAddr = raw;
            this.rawSize = total;
            this.alignedAddr = alignment > 1 ? ((raw + alignment - 1) & -alignment) : raw;
            this.tracker = tracker;
        }

        @Override
        public long getCapacity() {
            return rawSize;
        }

        @Override
        protected @Nullable Throwable free(@Nullable Throwable failure) {
            final long addr = rawAddr;
            if (addr != 0) {
                rawAddr = 0;
                Unsafe.free(addr, rawSize, MemoryTag.NATIVE_TEXT_PARSER_RSS, tracker);
            }
            return failure;
        }

        @Override
        protected @Nullable MemoryTracker getMemoryTracker() {
            return tracker;
        }
    }

    /**
     * Ref-counted asynchronous external CSV file opener/holder for explicit {@code io} / {@code direct_io}.
     * Follows the exact hand-off lifecycle of {@code IoParquetFile}.
     */
    private static final class IoCsvFile {
        private final FilesFacade ff;
        private final ReadCsvRecordCursorFactory.FileIdentity fileIdentity;
        private final Runnable listener;
        private final OpenTask openTask = new OpenTask();
        private final Path path = new Path();
        private @Nullable Throwable failure;
        private long fd = -1;
        private long fileSize;
        private boolean isClosing;
        private boolean isDirect;
        private boolean isHandedOff;
        private @Nullable FileReadQueue openQueue;
        private long prefixBufCap;
        private long prefixRawBuf;
        private int references;
        private long statBuf;

        IoCsvFile(FilesFacade ff, ReadCsvRecordCursorFactory.FileIdentity fileIdentity, Runnable listener) {
            this.ff = ff;
            this.fileIdentity = fileIdentity;
            this.listener = listener;
        }

        synchronized void acquire() {
            assert references > 0 && !isHandedOff : "acquiring closed CSV file";
            references++;
        }

        void checkOpen() {
            assert !openTask.isPending() : "CSV file read before open completed";
            CairoException.rethrowCleanupFailure(failure);
        }

        synchronized void closePath() {
            isClosing = true;
            if (!isHandedOff && references == 0 && openQueue == null) {
                freeScratchBuffers();
                Misc.free(path);
            }
        }

        long getFd() {
            return fd;
        }

        long getFileSize() {
            return fileSize;
        }

        @Nullable FileTask getPendingOpen() {
            return openTask.isPending() ? openTask : null;
        }

        synchronized boolean open(Path filePath, boolean isDirect, FileReadQueue queue) {
            if (isHandedOff || openQueue != null || references > 0) {
                return false;
            }
            this.path.of(filePath);
            this.isDirect = isDirect;
            this.failure = null;
            this.fileSize = 0;
            this.references = 1;
            this.openQueue = queue;
            try {
                queue.submit(openTask);
            } catch (Throwable th) {
                openQueue = null;
                references = 0;
                throw th;
            }
            return true;
        }

        void release() {
            Throwable closeFailure = null;
            synchronized (this) {
                assert references > 0;
                if (--references > 0) {
                    return;
                }
                if (openQueue != null) {
                    final FileReadQueue q = openQueue;
                    if (q.cancel(openTask)) {
                        openQueue = null;
                    } else {
                        isHandedOff = true;
                        final FileTask.ReleaseObserver observer = q.getTaskReleaseObserver();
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

        private @Nullable Throwable closeResources() {
            Throwable err = null;
            final long closed = fd;
            fd = -1;
            fileSize = 0;
            failure = null;
            if (closed != -1 && !ff.close(closed)) {
                err = CairoException.critical(ff.errno())
                        .put("could not close CSV file [path=").put(path).put(", fd=").put(closed).put(']');
            }
            if (isClosing) {
                freeScratchBuffers();
                Misc.free(path);
            }
            return err;
        }

        private void freeScratchBuffers() {
            if (statBuf != 0) {
                Unsafe.free(statBuf, ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_TEXT_PARSER_RSS);
                statBuf = 0;
            }
            if (prefixRawBuf != 0) {
                Unsafe.free(prefixRawBuf, prefixBufCap, MemoryTag.NATIVE_TEXT_PARSER_RSS);
                prefixRawBuf = 0;
                prefixBufCap = 0;
            }
        }

        private final class OpenTask extends FileTask {
            @Override
            protected void complete() {
                final FileTask.ReleaseObserver observer;
                final boolean isTaskHandedOff;
                synchronized (IoCsvFile.this) {
                    final FileReadQueue q = openQueue;
                    openQueue = null;
                    isTaskHandedOff = isHandedOff;
                    observer = isTaskHandedOff && q != null ? q.getTaskReleaseObserver() : null;
                    if (isTaskHandedOff) {
                        isHandedOff = false;
                        closeResources();
                    }
                }
                if (isTaskHandedOff) {
                    if (observer != null) {
                        observer.onSettled(this);
                    }
                } else {
                    listener.run();
                }
            }

            @Override
            protected void execute() {
                long openedFd = -1;
                try {
                    final LPSZ lpsz = path.$();
                    openedFd = isDirect ? ff.openRODirect(lpsz) : ff.openRONoCache(lpsz);
                    if (openedFd < 0) {
                        throw CairoException.critical(ff.errno())
                                .put("could not open CSV file [path=").put(path).put(']');
                    }
                    final long size = ff.length(openedFd);
                    if (size < 0) {
                        throw CairoException.critical(ff.errno())
                                .put("could not read CSV file size [path=").put(path).put(']');
                    }
                    if (statBuf == 0) {
                        statBuf = Unsafe.malloc(ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_TEXT_PARSER_RSS);
                    }
                    if (!fileIdentity.matchesStat(ff, openedFd, lpsz, size, statBuf)) {
                        throw TableReferenceOutOfDateException.of(path);
                    }
                    if (size > 0) {
                        final long wantPrefix = Math.min(size, ReadCsvRecordCursorFactory.FileIdentity.PREFIX_HASH_BYTES);
                        final long align = isDirect ? Files.DIRECT_IO_ALIGNMENT : Long.BYTES;
                        final long readLen = align > 1 ? ((wantPrefix + align - 1) & -align) : wantPrefix;
                        final long needCap = readLen + align;
                        if (prefixRawBuf == 0 || prefixBufCap < needCap) {
                            if (prefixRawBuf != 0) {
                                Unsafe.free(prefixRawBuf, prefixBufCap, MemoryTag.NATIVE_TEXT_PARSER_RSS);
                                prefixRawBuf = 0;
                                prefixBufCap = 0;
                            }
                            prefixRawBuf = Unsafe.malloc(needCap, MemoryTag.NATIVE_TEXT_PARSER_RSS);
                            prefixBufCap = needCap;
                        }
                        final long alignedPrefix = align > 1 ? ((prefixRawBuf + align - 1) & -align) : prefixRawBuf;
                        final long bytesRead = ff.read(openedFd, alignedPrefix, readLen, 0);
                        if (bytesRead < 0) {
                            throw CairoException.critical(ff.errno())
                                    .put("could not read CSV prefix [path=").put(path).put(']');
                        }
                        if (bytesRead < wantPrefix || !fileIdentity.matchesPrefix(alignedPrefix, wantPrefix)) {
                            throw TableReferenceOutOfDateException.of(path);
                        }
                    }
                    fd = openedFd;
                    fileSize = size;
                    openedFd = -1;
                } catch (Throwable th) {
                    failure = th;
                    if (openedFd != -1) {
                        ff.close(openedFd);
                    }
                }
            }
        }
    }

    /**
     * Ref-counted owner of the {@code mmap} mapping and file descriptor in {@code mmap} mode.
     */
    private static final class MappedFileOwner extends BufferOwner {
        final long addr;
        private final FilesFacade ff;
        private final long size;
        private long fd;
        private long mappedAddr;

        MappedFileOwner(FilesFacade ff, long fd, long addr, long size) {
            this.ff = ff;
            this.fd = fd;
            this.addr = addr;
            this.mappedAddr = addr;
            this.size = size;
        }

        @Override
        public long getCapacity() {
            return 0;
        }

        @Override
        public boolean isLasting() {
            return true;
        }

        @Override
        protected @Nullable Throwable free(@Nullable Throwable failure) {
            if (mappedAddr != 0) {
                final long a = mappedAddr;
                mappedAddr = 0;
                try {
                    ff.munmap(a, size, MemoryTag.MMAP_IMPORT);
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
            if (fd != -1) {
                final long f = fd;
                fd = -1;
                try {
                    ff.close(f);
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
            return failure;
        }

        @Override
        protected @Nullable MemoryTracker getMemoryTracker() {
            return null;
        }
    }

    /**
     * Ref-counted owner for a stitched boundary record buffer detached from {@code carryAddr}.
     */
    private static final class RawBufferOwner extends BufferOwner {
        private final long cap;
        private final @Nullable MemoryTracker tracker;
        private long addr;

        RawBufferOwner(long addr, long cap, @Nullable MemoryTracker tracker) {
            this.addr = addr;
            this.cap = cap;
            this.tracker = tracker;
        }

        @Override
        public long getCapacity() {
            return cap;
        }

        @Override
        protected @Nullable Throwable free(@Nullable Throwable failure) {
            final long a = addr;
            if (a != 0) {
                addr = 0;
                Unsafe.free(a, cap, MemoryTag.NATIVE_TEXT_PARSER_RSS, tracker);
            }
            return failure;
        }

        @Override
        protected @Nullable MemoryTracker getMemoryTracker() {
            return tracker;
        }
    }

    /**
     * Asynchronous aligned chunk read task running on {@link FileReadPool}.
     */
    private static final class ReadChunkTask extends FileTask {
        final long alignedReadLen;
        final long diskOffset;
        final boolean isLastChunk;
        final long wantBytes;
        private final FilesFacade ff;
        private final IoCsvFile file;
        private final Runnable listener;
        private final @Nullable MemoryTracker tracker;
        long bytesRead;
        private @Nullable AlignedChunkOwner chunkBuf;
        private @Nullable Throwable failure;
        private boolean hasRetainedTracker;
        private boolean isHandedOff;
        private @Nullable FileReadQueue submittedQueue;

        ReadChunkTask(
                FilesFacade ff,
                IoCsvFile file,
                AlignedChunkOwner chunkBuf,
                long diskOffset,
                long alignedReadLen,
                long wantBytes,
                boolean isLastChunk,
                @Nullable MemoryTracker tracker,
                Runnable listener
        ) {
            this.ff = ff;
            this.file = file;
            this.chunkBuf = chunkBuf;
            this.diskOffset = diskOffset;
            this.alignedReadLen = alignedReadLen;
            this.wantBytes = wantBytes;
            this.isLastChunk = isLastChunk;
            this.tracker = tracker;
            this.listener = listener;
        }

        @Nullable Throwable cancelOrHandOff(@Nullable FileReadQueue queue, @Nullable Throwable failure) {
            synchronized (this) {
                if (isPending()) {
                    if (queue != null && queue.cancel(this)) {
                        submittedQueue = null;
                        return releaseAllLocked(failure);
                    }
                    isHandedOff = true;
                    final FileTask.ReleaseObserver observer = queue != null ? queue.getTaskReleaseObserver() : null;
                    if (observer != null) {
                        observer.onHandOff(this);
                    }
                    return failure;
                }
                return releaseAllLocked(failure);
            }
        }

        void checkFailure() {
            CairoException.rethrowCleanupFailure(failure);
        }

        void releaseOwned() {
            CairoException.rethrowCleanupFailure(releaseAllLocked(null));
        }

        @Nullable Throwable releaseOnSubmitFailure(@Nullable Throwable failure) {
            return releaseAllLocked(failure);
        }

        void submit(FileReadQueue queue) {
            if (tracker != null && !BufferOwner.retainTracker(tracker)) {
                throw CairoException.nonCritical().put("memory tracker already closed");
            }
            hasRetainedTracker = tracker != null;
            submittedQueue = queue;
            queue.submit(this);
        }

        AlignedChunkOwner takeChunkOwner() {
            final AlignedChunkOwner buf = chunkBuf;
            assert buf != null;
            chunkBuf = null;
            file.release();
            if (hasRetainedTracker) {
                hasRetainedTracker = false;
                CairoException.rethrowCleanupFailure(BufferOwner.releaseRetainedTracker(tracker, null));
            }
            return buf;
        }

        @Override
        protected void complete() {
            final FileTask.ReleaseObserver observer;
            final boolean isTaskHandedOff;
            synchronized (this) {
                final FileReadQueue q = submittedQueue;
                submittedQueue = null;
                isTaskHandedOff = isHandedOff;
                observer = isTaskHandedOff && q != null ? q.getTaskReleaseObserver() : null;
                if (isTaskHandedOff) {
                    releaseAllLocked(null);
                }
            }
            if (isTaskHandedOff) {
                if (observer != null) {
                    observer.onSettled(this);
                }
            } else {
                listener.run();
            }
        }

        @Override
        protected void execute() {
            try {
                final AlignedChunkOwner buf = chunkBuf;
                assert buf != null;
                final long n = ff.read(file.getFd(), buf.alignedAddr, alignedReadLen, diskOffset);
                if (n < 0 || n < wantBytes) {
                    throw CairoException.critical(n < 0 ? ff.errno() : 0)
                            .put("could not read CSV chunk [offset=").put(diskOffset)
                            .put(", expected=").put(wantBytes)
                            .put(", read=").put(n).put(']');
                }
                bytesRead = Math.min(n, wantBytes);
            } catch (Throwable th) {
                failure = th;
            }
        }

        private @Nullable Throwable releaseAllLocked(@Nullable Throwable err) {
            if (chunkBuf != null) {
                final AlignedChunkOwner buf = chunkBuf;
                chunkBuf = null;
                err = buf.release(err);
                try {
                    file.release();
                } catch (Throwable th) {
                    err = Misc.foldCleanupFailure(err, th);
                }
            }
            if (hasRetainedTracker) {
                hasRetainedTracker = false;
                err = BufferOwner.releaseRetainedTracker(tracker, err);
            }
            return err;
        }
    }

    private record ReadyMorsel(BufferOwner owner, long dataAddr, long dataLen) {
    }
}
