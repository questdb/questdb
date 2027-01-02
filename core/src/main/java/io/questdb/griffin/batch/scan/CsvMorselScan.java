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

/**
 * Parallel SIMD batch scan for external CSV/TSV files ({@code read_csv()}).
 * <p>
 * Never calls {@code mmap} on untrusted external files (eliminating SIGBUS on
 * concurrent truncation or overwrite). Opens the file asynchronously via
 * {@link FileReadPool}, prefetches bounded 4 MiB chunks via {@code pread}
 * ({@code openRONoCache} or {@code openRODirect} depending on
 * {@code cairo.sql.batch.read.mode}), splits on exact RFC-4180 record boundaries
 * while stitching only boundary-spanning records, and exposes zero-copy
 * {@code LAYOUT_VARCHAR_SLICE} pointers into ref-counted chunk buffers.
 */
public final class CsvMorselScan implements MorselScan {
    private static final long DEFAULT_CHUNK_BYTES = 4L << 20;
    private static final long MAX_RECORD_BYTES = 1L << 30;
    private static final long MIN_PARALLEL_CHUNK_BYTES = 256L << 10;
    private static final int OPEN_DIRECT = 2;
    private static final int OPEN_NO_CACHE = 1;
    private static final int PREFETCH_DEPTH = 2;

    private final @Nullable ObjList<PushdownFilterCondition> conditions;
    private final long dataStartOffset;
    private final byte delimiter;
    private final boolean detectUnexpectedQuotes;
    private final long estimatedRowBytes;
    private final RecordCursorFactory factory;
    private final ReadCsvRecordCursorFactory.FileIdentity fileIdentity;
    private final RecordMetadata fileMetadata;
    private final boolean hasHeader;
    private final boolean hasQuotes;
    private final ObjList<ReadChunkTask> inFlightChunks = new ObjList<>();
    private final int openMode;
    private final ExplicitReadWait openWait = new ExplicitReadWait();
    private final Path path;
    private final DirectIntList projColTypes;
    private final DirectIntList projFileCols;
    private final RecordMetadata projectedMetadata;
    private final CopyOnWriteArrayList<CsvMorselReader> readers = new CopyOnWriteArrayList<>();
    private final ObjList<ReadyMorsel> readyMorsels = new ObjList<>();

    private long carryAddr;
    private long carryCap;
    private int carryLastByte = -1;
    private long carryLen;
    private long chunkBytes;
    private @Nullable SqlExecutionCircuitBreaker circuitBreaker;
    private @Nullable CairoConfiguration configuration;
    private long fileSize;
    private int headerLastByte = -1;
    private @Nullable IoCsvFile ioFile;
    private boolean isBomChecked;
    private boolean isCarryInQuote;
    private boolean isCarryMalformed;
    private boolean isEndVerified;
    private boolean isEofSubmitted;
    private boolean isHeaderAfterCloseCr;
    private boolean isHeaderSkipped;
    private boolean isIoFileHeld;
    private boolean isOpen;
    private boolean isOpening;
    private long nextDiskOffset;
    private @Nullable FileReadQueue queue;
    private @Nullable MemoryTracker tracker;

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
            boolean detectUnexpectedQuotes,
            long dataStartOffset,
            long estimatedRowBytes
    ) {
        if (readPath != null) {
            readPath.onBuild(ReadPathPolicy.Path.EXPLICIT);
            this.openMode = readPath.isDirectIo() ? OPEN_DIRECT : OPEN_NO_CACHE;
        } else {
            this.openMode = OPEN_NO_CACHE;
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
        this.detectUnexpectedQuotes = detectUnexpectedQuotes;
        this.dataStartOffset = dataStartOffset;
        this.estimatedRowBytes = Math.max(16L, estimatedRowBytes);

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
            openStream(executionContext);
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
        CairoException.rethrowCleanupFailure(resetStreams(null));
        nextDiskOffset = 0;
        isBomChecked = false;
        headerLastByte = -1;
        isHeaderAfterCloseCr = false;
        isHeaderSkipped = !hasHeader;
        isEndVerified = false;
        isEofSubmitted = fileSize == 0;
        if (!isEofSubmitted) {
            submitPrefetch();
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
        return true;
    }

    @Override
    public long workBound() {
        return -1;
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

    boolean isDetectUnexpectedQuotes() {
        return detectUnexpectedQuotes;
    }

    boolean nextMorsel(CsvMorselReader reader) {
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
                        if (isCarryMalformed) {
                            freeCarry();
                            throw CairoException.nonCritical().put("malformed quoted field: unexpected double quote");
                        }
                        if (isCarryInQuote) {
                            freeCarry();
                            throw CairoException.nonCritical().put("unterminated quoted field at EOF");
                        }
                        final ReadyMorsel carryMorsel = detachCarryAsMorsel();
                        reader.claimBuffer(carryMorsel.owner, carryMorsel.dataAddr, 0, carryMorsel.dataLen, true);
                        return true;
                    }
                    if (!isEndVerified) {
                        isEndVerified = true;
                        if (ioFile != null) {
                            ioFile.verifyUnchanged();
                        }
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
                        final Throwable folded = head.releaseOwned(th);
                        if (folded == th) {
                            throw th;
                        }
                        CairoException.rethrowCleanupFailure(folded);
                        throw th;
                    }

                    boolean isTransferred = false;
                    Throwable primary = null;
                    try {
                        isTransferred = processCompletedChunk(chunkBuf, bytesRead, isLastChunk);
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
        final long target;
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
        if (needed < 0 || needed > MAX_RECORD_BYTES) {
            freeCarry();
            throw CairoException.nonCritical()
                    .put("CSV record exceeds maximum supported length of ")
                    .put(MAX_RECORD_BYTES)
                    .put(" bytes");
        }
        if (needed > carryCap) {
            long newCap = Math.max(4096L, carryCap);
            while (newCap < needed) {
                if (newCap >= MAX_RECORD_BYTES / 2) {
                    newCap = MAX_RECORD_BYTES;
                    break;
                }
                newCap *= 2;
            }
            newCap = Math.min(newCap, MAX_RECORD_BYTES);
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
        carryLastByte = Unsafe.getByte(srcAddr + len - 1) & 0xFF;
    }

    private ReadyMorsel detachCarryAsMorsel() {
        final long addr = carryAddr;
        final long cap = carryCap;
        final long len = carryLen;
        carryAddr = 0;
        carryCap = 0;
        carryLen = 0;
        carryLastByte = -1;
        isCarryInQuote = false;
        isCarryMalformed = false;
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
            carryLastByte = -1;
            isCarryInQuote = false;
            isCarryMalformed = false;
            Unsafe.free(addr, cap, MemoryTag.NATIVE_TEXT_PARSER_RSS, tracker);
        } else {
            carryLen = 0;
            carryLastByte = -1;
            isCarryInQuote = false;
            isCarryMalformed = false;
        }
    }

    private boolean isDirectIo() {
        return openMode == OPEN_DIRECT;
    }

    private void openStream(SqlExecutionContext executionContext) {
        if (!isOpening) {
            final SqlExecutionCircuitBreaker breaker = executionContext.getCircuitBreaker();
            breaker.statefulThrowExceptionIfTrippedTimeThrottled();
            circuitBreaker = breaker;
            tracker = executionContext.getMemoryTracker();
            configuration = executionContext.getCairoEngine().getConfiguration();
            final FileReadPool pool = executionContext.getCairoEngine().getFileReadPool();
            queue = pool.acquireQueue();
            if (ioFile == null || !ioFile.open(path, openMode, queue)) {
                if (ioFile != null) {
                    ioFile.closePath();
                }
                ioFile = new IoCsvFile(configuration.getFilesFacade(), fileIdentity, openWait::wake);
                final boolean isOpened = ioFile.open(path, openMode, queue);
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
        chunkBytes = computeChunkBytes(fileSize, isDirectIo());
        nextDiskOffset = 0;
        isBomChecked = false;
        headerLastByte = -1;
        isHeaderAfterCloseCr = false;
        isHeaderSkipped = !hasHeader;
        isCarryInQuote = false;
        isCarryMalformed = false;
        carryLastByte = -1;
        isEndVerified = false;
        isEofSubmitted = fileSize == 0;
        isOpen = true;
        if (!isEofSubmitted) {
            submitPrefetch();
        }
    }

    /**
     * Splits a completed aligned disk chunk into exact RFC-4180 record ranges,
     * keeping 99.99%+ of the chunk zero-copy while stitching only the split
     * boundary record into {@code carryAddr}.
     *
     * @return {@code true} if ownership of {@code chunkBuf} was transferred to
     * {@code readyMorsels}, {@code false} if the caller must release it
     */
    private boolean processCompletedChunk(AlignedChunkOwner chunkBuf, long bytesRead, boolean isLastChunk) {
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
            int headerFlags = 0;
            if (hasQuotes) {
                headerFlags = ReadCsvFunctionFactory.validateHeaderChunk(
                        bufAddr,
                        offset,
                        bytesRead,
                        delimiter,
                        isCarryInQuote,
                        headerLastByte,
                        isHeaderAfterCloseCr
                );
                if ((headerFlags & ReadCsvFunctionFactory.HEADER_FLAG_MALFORMED) != 0) {
                    throw CairoException.nonCritical().put("unterminated quoted field in CSV header");
                }
            }
            final long nl = CsvNativeDecoder.findFirstUnquotedNewline(
                    bufAddr + offset,
                    bytesRead - offset,
                    isCarryInQuote,
                    hasQuotes
            );
            if (nl < 0) {
                if (hasQuotes) {
                    if (offset < bytesRead) {
                        headerLastByte = Unsafe.getByte(bufAddr + bytesRead - 1) & 0xFF;
                    }
                    isHeaderAfterCloseCr = (headerFlags & ReadCsvFunctionFactory.HEADER_FLAG_ENDED_CLOSE_CR) != 0;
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
            headerLastByte = -1;
            isHeaderAfterCloseCr = false;
            isHeaderSkipped = true;
        }

        if (offset >= bytesRead) {
            return false;
        }

        // Complete any carried partial line from the previous chunk.
        if (carryLen > 0) {
            if (isCarryMalformed) {
                freeCarry();
                throw CairoException.nonCritical().put("malformed quoted field: unexpected double quote");
            }
            final long nl = CsvNativeDecoder.findFirstUnquotedNewline(
                    bufAddr + offset,
                    bytesRead - offset,
                    isCarryInQuote,
                    hasQuotes
            );
            if (nl < 0) {
                // Single record spans this entire chunk as well; fail fast on non-RFC quotes.
                if (hasQuotes) {
                    if (!isCarryInQuote && carryLastByte == '"'
                            && !ReadCsvFunctionFactory.isValidAfterClosingQuote(Unsafe.getByte(bufAddr + offset), delimiter)) {
                        freeCarry();
                        throw CairoException.nonCritical().put("malformed quoted field: unexpected double quote");
                    }
                    if (CsvNativeDecoder.hasMalformedQuote(bufAddr + offset, bytesRead - offset, delimiter, carryLastByte, isCarryInQuote)) {
                        freeCarry();
                        throw CairoException.nonCritical().put("malformed quoted field: unexpected double quote");
                    }
                }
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
            // No complete line in the remainder; fail fast if non-RFC quote appeared and no prior rows are queued.
            final boolean isBadCarry = hasQuotes
                    && CsvNativeDecoder.hasMalformedQuote(bufAddr + offset, bytesRead - offset, delimiter, -1, false);
            if (isBadCarry && readyMorsels.size() == 0) {
                throw CairoException.nonCritical().put("malformed quoted field: unexpected double quote");
            }
            appendCarry(bufAddr + offset, bytesRead - offset);
            isCarryInQuote = (packed == -2L);
            isCarryMalformed = isBadCarry;
            return false;
        }

        final long lastNlOff = packed >>> 1;
        final boolean isEndInQuote = (packed & 1L) != 0;
        final long completeLen = lastNlOff + 1;
        final long tailStart = offset + completeLen;
        final long tailLen = bytesRead - tailStart;
        if (tailLen > 0) {
            final boolean isBadTail = hasQuotes
                    && CsvNativeDecoder.hasMalformedQuote(bufAddr + tailStart, tailLen, delimiter, -1, false);
            appendCarry(bufAddr + tailStart, tailLen);
            isCarryInQuote = isEndInQuote;
            isCarryMalformed = isBadTail;
        } else {
            isCarryInQuote = false;
            isCarryMalformed = false;
        }
        // Transfer `chunkBuf` directly with zero copies of the 4 MiB body.
        readyMorsels.add(new ReadyMorsel(chunkBuf, bufAddr + offset, completeLen));
        return true;
    }

    private synchronized @Nullable Throwable release(@Nullable Throwable failure) {
        isOpen = false;
        isOpening = false;
        wakeReaders();
        try {
            openWait.closePending();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        failure = resetStreams(failure);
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
        headerLastByte = -1;
        isHeaderAfterCloseCr = false;
        isEndVerified = false;
        return failure;
    }

    private @Nullable Throwable resetStreams(@Nullable Throwable failure) {
        for (int i = 0, n = readyMorsels.size(); i < n; i++) {
            failure = readyMorsels.getQuick(i).owner.release(failure);
        }
        readyMorsels.clear();
        for (int i = 0, n = inFlightChunks.size(); i < n; i++) {
            failure = inFlightChunks.getQuick(i).cancelOrHandOff(failure);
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
        if (ioFile == null || queue == null) {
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
            final long alignment = isDirectIo() ? Files.DIRECT_IO_ALIGNMENT : Long.BYTES;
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
     * Ref-counted aligned buffer holding one disk chunk read via {@code pread}.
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
     * Ref-counted asynchronous external CSV file opener/holder following the
     * exact hand-off lifecycle of {@code IoParquetFile}.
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
        private boolean isHandedOff;
        private int openMode;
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

        Path getPath() {
            return path;
        }

        @Nullable FileTask getPendingOpen() {
            return openTask.isPending() ? openTask : null;
        }

        synchronized boolean open(Path filePath, int openMode, FileReadQueue queue) {
            if (isHandedOff || openQueue != null || references > 0) {
                return false;
            }
            this.path.of(filePath);
            this.openMode = openMode;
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

        synchronized void verifyUnchanged() {
            if (fd == -1) {
                return;
            }
            final long currentSize = ff.length(fd);
            if (currentSize < 0) {
                throw CairoException.critical(ff.errno())
                        .put("could not read CSV file size [path=").put(path).put(']');
            }
            if (!fileIdentity.matchesOpenFdData(ff, fd, path.$(), currentSize, statBuf, openMode == OPEN_DIRECT)) {
                throw CairoException.nonCritical()
                        .put("CSV file changed while it was read [path=").put(path).put(']');
            }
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
                    openedFd = switch (openMode) {
                        case OPEN_DIRECT -> ff.openRODirect(lpsz);
                        default -> ff.openRONoCache(lpsz);
                    };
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
                        final long align = openMode == OPEN_DIRECT ? Files.DIRECT_IO_ALIGNMENT : Long.BYTES;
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

        @Nullable Throwable cancelOrHandOff(@Nullable Throwable failure) {
            synchronized (this) {
                if (submittedQueue != null) {
                    final FileReadQueue q = submittedQueue;
                    if (q.cancel(this)) {
                        submittedQueue = null;
                        return releaseAllLocked(failure);
                    }
                    isHandedOff = true;
                    final FileTask.ReleaseObserver observer = q.getTaskReleaseObserver();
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

        synchronized @Nullable Throwable releaseOwned(@Nullable Throwable failure) {
            return releaseAllLocked(failure);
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
            Throwable err = null;
            try {
                file.release();
            } catch (Throwable th) {
                err = th;
            }
            if (hasRetainedTracker) {
                hasRetainedTracker = false;
                err = BufferOwner.releaseRetainedTracker(tracker, err);
            }
            chunkBuf = null;
            if (err != null) {
                err = buf.release(err);
                CairoException.rethrowCleanupFailure(err);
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
                if (diskOffset > 0 && !file.fileIdentity.hasFullContentHash()) {
                    file.verifyUnchanged();
                }
                final long n = ff.read(file.getFd(), buf.alignedAddr, alignedReadLen, diskOffset);
                if (n < 0) {
                    throw CairoException.critical(ff.errno())
                            .put("could not read CSV chunk [offset=").put(diskOffset)
                            .put(", expected=").put(wantBytes)
                            .put(", read=").put(n).put(']');
                }
                if (n < wantBytes) {
                    throw CairoException.nonCritical()
                            .put("CSV file changed while it was read [path=").put(file.getPath())
                            .put(", offset=").put(diskOffset)
                            .put(", expected=").put(wantBytes)
                            .put(", read=").put(n).put(']');
                }
                if (isLastChunk) {
                    file.verifyUnchanged();
                }
                bytesRead = Math.min(n, wantBytes);
            } catch (Throwable th) {
                failure = th;
            }
        }

        private @Nullable Throwable releaseAllLocked(@Nullable Throwable err) {
            submittedQueue = null;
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
