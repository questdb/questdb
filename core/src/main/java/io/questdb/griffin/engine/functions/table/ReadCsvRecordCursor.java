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

package io.questdb.griffin.engine.functions.table;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.engine.table.csv.CsvNativeDecoder;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.Nullable;

/**
 * Legacy-engine {@code RecordCursor} over a CSV/TSV file powered by the same
 * Rust SIMD {@link CsvNativeDecoder} batch engine. Streams the file through a
 * bounded sliding {@code pread} window without {@code mmap} so concurrent
 * truncation or overwrite raises {@link CairoException} instead of SIGBUS.
 */
final class ReadCsvRecordCursor implements NoRandomAccessRecordCursor {
    private static final long DEFAULT_WINDOW_BYTES = 4L << 20;
    private static final Log LOG = LogFactory.getLog(ReadCsvRecordCursor.class);
    private static final long MAX_RECORD_BYTES = 1L << 30;

    private final BatchRecord batchRecord = new BatchRecord();
    private final BatchView batchView;
    private final int[] columnLayouts;
    private final byte delimiter;
    private final boolean detectUnexpectedQuotes;
    private final FilesFacade ff;
    private final int fileColumnCount;
    private final ReadCsvRecordCursorFactory.FileIdentity fileIdentity;
    private final boolean hasHeader;
    private final boolean hasQuotes;
    private final Path openPath = new Path();
    private final DirectLongList outDesc;
    private final DirectIntList projColTypes;
    private final DirectIntList projFileCols;

    private int batchRowCount;
    private long bufCompleteEnd;
    private long bufCursor;
    private long bufValidLen;
    private long buffersPtr;
    private @Nullable SqlExecutionCircuitBreaker circuitBreaker;
    private long dataStartOffset;
    private long fd = -1;
    private long fileSize;
    private boolean isBufEof;
    private boolean isEndVerified;
    private boolean isTailInQuote;
    private boolean isTailMalformed;
    private boolean isWholeFileBuffered;
    private long nextFileOffset;
    private long readBuf;
    private long readBufCap;
    private int rowInBatch;
    private @Nullable MemoryTracker tracker;

    ReadCsvRecordCursor(
            FilesFacade ff,
            RecordMetadata fileMetadata,
            RecordMetadata projectedMetadata,
            ReadCsvRecordCursorFactory.FileIdentity fileIdentity,
            byte delimiter,
            boolean hasHeader,
            boolean hasQuotes,
            boolean detectUnexpectedQuotes
    ) {
        this.ff = ff;
        this.fileColumnCount = fileMetadata.getColumnCount();
        this.fileIdentity = fileIdentity;
        this.delimiter = delimiter;
        this.hasHeader = hasHeader;
        this.hasQuotes = hasQuotes;
        this.detectUnexpectedQuotes = detectUnexpectedQuotes;

        final int projCount = projectedMetadata.getColumnCount();
        this.columnLayouts = new int[projCount];
        BatchView bv = null;
        DirectIntList cols = null;
        DirectIntList types = null;
        DirectLongList desc = null;
        try {
            bv = new BatchView(projCount);
            cols = new DirectIntList(Math.max(1, projCount), MemoryTag.NATIVE_TEXT_PARSER_RSS);
            types = new DirectIntList(Math.max(1, projCount), MemoryTag.NATIVE_TEXT_PARSER_RSS);
            final long descLen = Math.max(ParquetFooterCache.FILE_IDENTITY_LONGS, 2L + 4L * projCount);
            desc = new DirectLongList(descLen, MemoryTag.NATIVE_TEXT_PARSER_RSS);
            desc.setPos(descLen);
            for (int i = 0; i < projCount; i++) {
                final String name = projectedMetadata.getColumnName(i);
                final int fileIdx = fileMetadata.getColumnIndex(name);
                if (fileIdx < 0) {
                    throw CairoException.nonCritical().put("projected CSV column not found [column=").put(name).put(']');
                }
                final int colType = projectedMetadata.getColumnType(i);
                cols.add(fileIdx);
                types.add(colType);
                columnLayouts[i] = ColumnView.layoutOf(colType, true);
            }
        } catch (Throwable th) {
            Throwable cleanup = Misc.freeBestEffort(th, desc);
            cleanup = Misc.freeBestEffort(cleanup, types);
            cleanup = Misc.freeBestEffort(cleanup, cols);
            cleanup = Misc.freeBestEffort(cleanup, bv);
            cleanup = Misc.freeBestEffort(cleanup, openPath);
            Misc.freeBestEffort(cleanup, batchRecord);
            throw th;
        }
        this.batchView = bv;
        this.projFileCols = cols;
        this.projColTypes = types;
        this.outDesc = desc;
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(closeOpenState(null));
    }

    void destroy() {
        Throwable failure = closeOpenState(null);
        failure = Misc.freeBestEffort(failure, batchRecord);
        failure = Misc.freeBestEffort(failure, batchView);
        failure = Misc.freeBestEffort(failure, projFileCols);
        failure = Misc.freeBestEffort(failure, projColTypes);
        failure = Misc.freeBestEffort(failure, outDesc);
        failure = Misc.freeBestEffort(failure, openPath);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public Record getRecord() {
        return batchRecord;
    }

    @Override
    public boolean hasNext() {
        if (rowInBatch < batchRowCount) {
            batchRecord.setRow(rowInBatch++);
            return true;
        }
        return loadNextBatch();
    }

    public void of(LPSZ path, SqlExecutionContext executionContext) {
        CairoException.rethrowCleanupFailure(closeOpenState(null));
        final SqlExecutionCircuitBreaker breaker = executionContext.getCircuitBreaker();
        breaker.statefulThrowExceptionIfTrippedTimeThrottled();
        circuitBreaker = breaker;
        final MemoryTracker execTracker = executionContext.getMemoryTracker();
        openPath.of(path);

        final long openedFd = TableUtils.openRONoCache(ff, path, LOG);
        long buf = 0;
        long bufCap = 0;
        long size = 0;
        long firstRead = 0;
        long dataStart = 0;
        long nativeBufs = 0;
        boolean isWholeFile = true;
        boolean hasPrimedFirstChunk = false;
        try {
            size = ff.length(openedFd);
            if (size < 0) {
                throw CairoException.critical(ff.errno())
                        .put("could not read CSV file size [path=").put(path).put(']');
            }
            if (!fileIdentity.matchesStat(ff, openedFd, path, size, outDesc.getAddress())) {
                throw TableReferenceOutOfDateException.of(path);
            }
            if (size > 0) {
                final long wantFirst = Math.min(size, DEFAULT_WINDOW_BYTES);
                bufCap = wantFirst;
                buf = Unsafe.malloc(bufCap, MemoryTag.NATIVE_TEXT_PARSER_RSS, execTracker);
                firstRead = ff.read(openedFd, buf, wantFirst, 0);
                if (firstRead < 0) {
                    throw CairoException.critical(ff.errno())
                            .put("could not read CSV prefix [path=").put(path).put(']');
                }
                final long wantPrefix = Math.min(size, ReadCsvRecordCursorFactory.FileIdentity.PREFIX_HASH_BYTES);
                if (firstRead < wantPrefix || !fileIdentity.matchesPrefix(buf, firstRead)) {
                    throw TableReferenceOutOfDateException.of(path);
                }
                if (firstRead < wantFirst) {
                    throw CairoException.nonCritical()
                            .put("CSV file changed while it was read [path=").put(path)
                            .put(", offset=0, expected=").put(wantFirst)
                            .put(", read=").put(firstRead).put(']');
                }

                long pos = 0;
                if (firstRead >= 3
                        && Unsafe.getByte(buf) == (byte) 0xEF
                        && Unsafe.getByte(buf + 1) == (byte) 0xBB
                        && Unsafe.getByte(buf + 2) == (byte) 0xBF) {
                    pos = 3;
                }
                if (!hasHeader) {
                    dataStart = pos;
                    isWholeFile = size <= DEFAULT_WINDOW_BYTES;
                    hasPrimedFirstChunk = !isWholeFile && dataStart < firstRead;
                } else {
                    int headerFlags = 0;
                    if (hasQuotes) {
                        headerFlags = ReadCsvFunctionFactory.validateHeaderChunk(buf, pos, firstRead, delimiter, false, -1, false);
                        if ((headerFlags & ReadCsvFunctionFactory.HEADER_FLAG_MALFORMED) != 0) {
                            throw CairoException.nonCritical().put("unterminated quoted field in CSV header");
                        }
                    }
                    final long nl = CsvNativeDecoder.findFirstUnquotedNewline(buf + pos, firstRead - pos, false, hasQuotes);
                    if (nl >= 0) {
                        dataStart = pos + nl + 1;
                        isWholeFile = size <= DEFAULT_WINDOW_BYTES;
                        hasPrimedFirstChunk = !isWholeFile && dataStart < firstRead;
                    } else if (firstRead >= size) {
                        if (hasQuotes && CsvNativeDecoder.scanQuoteParity(buf + pos, firstRead - pos) != 0) {
                            throw CairoException.nonCritical().put("unterminated quoted field in CSV header");
                        }
                        dataStart = size;
                        isWholeFile = true;
                    } else {
                        // Header spans past the first 4 MiB window; stream through `buf` until `\n` or EOF.
                        boolean isInQuote = hasQuotes
                                && CsvNativeDecoder.scanQuoteParity(buf + pos, firstRead - pos) != 0;
                        int headerLastByte = hasQuotes && pos < firstRead
                                ? (Unsafe.getByte(buf + firstRead - 1) & 0xFF)
                                : -1;
                        boolean isHeaderAfterCloseCr = (headerFlags & ReadCsvFunctionFactory.HEADER_FLAG_ENDED_CLOSE_CR) != 0;
                        long scanOffset = firstRead;
                        dataStart = size;
                        while (scanOffset < size) {
                            breaker.statefulThrowExceptionIfTrippedTimeThrottled();
                            final long want = Math.min(bufCap, size - scanOffset);
                            final long n = ff.read(openedFd, buf, want, scanOffset);
                            if (n < 0) {
                                throw CairoException.critical(ff.errno())
                                        .put("could not read CSV chunk [offset=").put(scanOffset)
                                        .put(", expected=").put(want).put(", read=").put(n).put(']');
                            }
                            if (n < want) {
                                throw CairoException.nonCritical()
                                        .put("CSV file changed while it was read [path=").put(path)
                                        .put(", offset=").put(scanOffset)
                                        .put(", expected=").put(want).put(", read=").put(n).put(']');
                            }
                            int chunkFlags = 0;
                            if (hasQuotes) {
                                chunkFlags = ReadCsvFunctionFactory.validateHeaderChunk(
                                        buf,
                                        0,
                                        n,
                                        delimiter,
                                        isInQuote,
                                        headerLastByte,
                                        isHeaderAfterCloseCr
                                );
                                if ((chunkFlags & ReadCsvFunctionFactory.HEADER_FLAG_MALFORMED) != 0) {
                                    throw CairoException.nonCritical().put("unterminated quoted field in CSV header");
                                }
                            }
                            final long chunkNl = CsvNativeDecoder.findFirstUnquotedNewline(buf, n, isInQuote, hasQuotes);
                            if (chunkNl >= 0) {
                                dataStart = scanOffset + chunkNl + 1;
                                isInQuote = false;
                                break;
                            }
                            if (hasQuotes) {
                                if (n > 0) {
                                    headerLastByte = Unsafe.getByte(buf + n - 1) & 0xFF;
                                }
                                isHeaderAfterCloseCr = (chunkFlags & ReadCsvFunctionFactory.HEADER_FLAG_ENDED_CLOSE_CR) != 0;
                                isInQuote ^= (CsvNativeDecoder.scanQuoteParity(buf, n) != 0);
                            }
                            scanOffset += n;
                        }
                        if (dataStart == size && isInQuote) {
                            throw CairoException.nonCritical().put("unterminated quoted field in CSV header");
                        }
                        isWholeFile = false;
                    }
                }
            }
            final long allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_TEXT_PARSER_RSS, execTracker);
            nativeBufs = CsvNativeDecoder.createBatchBuffers(
                    allocator,
                    projFileCols.getAddress(),
                    projColTypes.getAddress(),
                    columnLayouts.length
            );
        } catch (Throwable th) {
            if (nativeBufs != 0) {
                CsvNativeDecoder.destroyBatchBuffers(nativeBufs);
            }
            if (buf != 0) {
                Unsafe.free(buf, bufCap, MemoryTag.NATIVE_TEXT_PARSER_RSS, execTracker);
            }
            ff.close(openedFd);
            circuitBreaker = null;
            throw th;
        }

        this.fd = openedFd;
        this.fileSize = size;
        this.tracker = execTracker;
        this.readBuf = buf;
        this.readBufCap = bufCap;
        this.buffersPtr = nativeBufs;
        this.dataStartOffset = dataStart;
        this.isWholeFileBuffered = isWholeFile;

        if (hasPrimedFirstChunk) {
            // Reuse the already-read first 4 MiB chunk on pass 1 to avoid a redundant pread.
            clearBatch();
            bufCursor = dataStart;
            bufValidLen = firstRead;
            nextFileOffset = firstRead;
            isBufEof = false;
            isEndVerified = false;
            final long sliceLen = firstRead - dataStart;
            final long packed = CsvNativeDecoder.findLastUnquotedNewline(readBuf + dataStart, sliceLen, false, hasQuotes);
            if (packed >= 0) {
                bufCompleteEnd = dataStart + (packed >>> 1) + 1;
                final long tailLen = bufValidLen - bufCompleteEnd;
                isTailInQuote = (packed & 1L) != 0;
                isTailMalformed = tailLen > 0 && hasQuotes
                        && CsvNativeDecoder.hasMalformedQuote(readBuf + bufCompleteEnd, tailLen, delimiter, -1, false);
            } else {
                bufCompleteEnd = dataStart;
                isTailInQuote = (packed == -2L);
                isTailMalformed = hasQuotes
                        && CsvNativeDecoder.hasMalformedQuote(readBuf + dataStart, sliceLen, delimiter, -1, false);
            }
        } else {
            toTop();
        }
    }

    @Override
    public long preComputedStateSize() {
        return 0;
    }

    @Override
    public long size() {
        return -1;
    }

    @Override
    public void toTop() {
        clearBatch();
        isEndVerified = false;
        isTailInQuote = false;
        isTailMalformed = false;
        if (isWholeFileBuffered) {
            bufCursor = dataStartOffset;
            bufCompleteEnd = fileSize;
            bufValidLen = fileSize;
            nextFileOffset = fileSize;
            isBufEof = true;
        } else {
            bufCursor = 0;
            bufCompleteEnd = 0;
            bufValidLen = 0;
            nextFileOffset = dataStartOffset;
            isBufEof = dataStartOffset >= fileSize;
        }
    }

    private void clearBatch() {
        batchRowCount = 0;
        rowInBatch = 0;
        batchRecord.of(null);
    }

    private @Nullable Throwable closeOpenState(@Nullable Throwable failure) {
        clearBatch();
        bufCursor = 0;
        bufCompleteEnd = 0;
        bufValidLen = 0;
        nextFileOffset = 0;
        dataStartOffset = 0;
        fileSize = 0;
        isBufEof = false;
        isEndVerified = false;
        isTailInQuote = false;
        isTailMalformed = false;
        isWholeFileBuffered = false;
        circuitBreaker = null;
        if (buffersPtr != 0) {
            final long ptr = buffersPtr;
            buffersPtr = 0;
            CsvNativeDecoder.destroyBatchBuffers(ptr);
        }
        if (readBuf != 0) {
            final long addr = readBuf;
            final long cap = readBufCap;
            final MemoryTracker tr = tracker;
            readBuf = 0;
            readBufCap = 0;
            tracker = null;
            Unsafe.free(addr, cap, MemoryTag.NATIVE_TEXT_PARSER_RSS, tr);
        } else {
            tracker = null;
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

    private boolean loadNextBatch() {
        if (circuitBreaker != null) {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        }
        if (buffersPtr == 0) {
            clearBatch();
            return false;
        }
        while (true) {
            if (bufCursor >= bufCompleteEnd) {
                if (isBufEof) {
                    if (!isEndVerified) {
                        isEndVerified = true;
                        verifyUnchanged();
                    }
                    clearBatch();
                    return false;
                }
                refillWindow();
                if (bufCursor >= bufCompleteEnd) {
                    if (isBufEof) {
                        if (!isEndVerified) {
                            isEndVerified = true;
                            verifyUnchanged();
                        }
                        clearBatch();
                        return false;
                    }
                    continue;
                }
            }
            final long descAddr = outDesc.getAddress();
            final int rows = CsvNativeDecoder.parseBatch(
                    buffersPtr,
                    readBuf,
                    bufCursor,
                    bufCompleteEnd,
                    true,
                    delimiter,
                    hasQuotes,
                    detectUnexpectedQuotes,
                    fileColumnCount,
                    BatchRuntime.BATCH_ROW_COUNT,
                    descAddr
            );
            bufCursor = Unsafe.getLong(descAddr);
            if (rows <= 0) {
                continue;
            }
            for (int i = 0, n = columnLayouts.length; i < n; i++) {
                final long base = descAddr + 16L + (long) i * 32L;
                final long dataPtr = Unsafe.getLong(base);
                final long dataLen = Unsafe.getLong(base + 8L);
                final long auxPtr = Unsafe.getLong(base + 16L);
                final long auxLen = Unsafe.getLong(base + 24L);
                final ColumnView col = batchView.getColumn(i);
                col.of(columnLayouts[i], dataPtr, dataLen, auxPtr, auxLen, null);
                col.mapIdentity(0);
            }
            batchView.clearRowIds();
            batchView.setRowCount(rows);
            batchRecord.of(batchView);
            batchRowCount = rows;
            rowInBatch = 1;
            batchRecord.setRow(0);
            return true;
        }
    }

    private void refillWindow() {
        if (isTailMalformed) {
            throw CairoException.nonCritical().put("malformed quoted field: unexpected double quote");
        }
        final long tailLen = bufValidLen - bufCompleteEnd;
        if (tailLen > 0 && bufCompleteEnd > 0) {
            Vect.memmove(readBuf, readBuf + bufCompleteEnd, tailLen);
        }
        bufCursor = 0;
        bufCompleteEnd = 0;
        bufValidLen = tailLen;

        while (bufCompleteEnd == 0 && !isBufEof) {
            if (circuitBreaker != null) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            final long remaining = fileSize - nextFileOffset;
            if (remaining <= 0) {
                isBufEof = true;
                break;
            }
            long freeSpace = readBufCap - bufValidLen;
            if (freeSpace == 0 || (freeSpace < remaining && freeSpace < (DEFAULT_WINDOW_BYTES >> 1) && readBufCap < MAX_RECORD_BYTES)) {
                if (readBufCap >= MAX_RECORD_BYTES) {
                    throw CairoException.nonCritical()
                            .put("CSV record exceeds maximum supported length of ")
                            .put(MAX_RECORD_BYTES)
                            .put(" bytes");
                }
                final long nextCap = readBufCap >= MAX_RECORD_BYTES / 2
                        ? MAX_RECORD_BYTES
                        : Math.max(readBufCap * 2, readBufCap + DEFAULT_WINDOW_BYTES);
                readBuf = Unsafe.realloc(readBuf, readBufCap, nextCap, MemoryTag.NATIVE_TEXT_PARSER_RSS, tracker);
                readBufCap = nextCap;
                freeSpace = readBufCap - bufValidLen;
            }
            final long want = Math.min(freeSpace, Math.min(DEFAULT_WINDOW_BYTES, remaining));
            if (nextFileOffset > 0 && !fileIdentity.hasFullContentHash()) {
                verifyUnchanged();
            }
            final long n = ff.read(fd, readBuf + bufValidLen, want, nextFileOffset);
            if (n < 0) {
                throw CairoException.critical(ff.errno())
                        .put("could not read CSV chunk [offset=").put(nextFileOffset)
                        .put(", expected=").put(want).put(", read=").put(n).put(']');
            }
            if (n < want) {
                throw CairoException.nonCritical()
                        .put("CSV file changed while it was read [path=").put(openPath)
                        .put(", offset=").put(nextFileOffset)
                        .put(", expected=").put(want).put(", read=").put(n).put(']');
            }
            final long newStart = bufValidLen;
            bufValidLen += n;
            nextFileOffset += n;
            if (nextFileOffset >= fileSize) {
                isBufEof = true;
                verifyUnchanged();
                bufCompleteEnd = bufValidLen;
                isTailInQuote = false;
                isTailMalformed = false;
                return;
            }

            final long packed = CsvNativeDecoder.findLastUnquotedNewline(readBuf + newStart, n, isTailInQuote, hasQuotes);
            if (packed >= 0) {
                bufCompleteEnd = newStart + (packed >>> 1) + 1;
                final long newTailLen = bufValidLen - bufCompleteEnd;
                isTailInQuote = (packed & 1L) != 0;
                isTailMalformed = newTailLen > 0 && hasQuotes
                        && CsvNativeDecoder.hasMalformedQuote(readBuf + bufCompleteEnd, newTailLen, delimiter, -1, false);
                return;
            }

            // Single record spans this entire chunk; fail fast on non-RFC quotes before growing further.
            if (hasQuotes) {
                final int prevByte = newStart > 0 ? (Unsafe.getByte(readBuf + newStart - 1) & 0xFF) : -1;
                if (!isTailInQuote && prevByte == '"'
                        && !ReadCsvFunctionFactory.isValidAfterClosingQuote(Unsafe.getByte(readBuf + newStart), delimiter)) {
                    throw CairoException.nonCritical().put("malformed quoted field: unexpected double quote");
                }
                if (CsvNativeDecoder.hasMalformedQuote(readBuf + newStart, n, delimiter, prevByte, isTailInQuote)) {
                    throw CairoException.nonCritical().put("malformed quoted field: unexpected double quote");
                }
            }
            isTailInQuote = (packed == -2L);
        }
        if (isBufEof) {
            verifyUnchanged();
            bufCompleteEnd = bufValidLen;
            isTailInQuote = false;
            isTailMalformed = false;
        }
    }

    private void verifyUnchanged() {
        if (fd == -1) {
            return;
        }
        final long currentSize = ff.length(fd);
        if (currentSize < 0) {
            throw CairoException.critical(ff.errno())
                    .put("could not read CSV file size [path=").put(openPath).put(']');
        }
        if (!fileIdentity.matchesOpenFdData(ff, fd, openPath.$(), currentSize, outDesc.getAddress())) {
            throw CairoException.nonCritical()
                    .put("CSV file changed while it was read [path=").put(openPath).put(']');
        }
    }
}
