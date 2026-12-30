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
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import org.jetbrains.annotations.Nullable;

/**
 * Legacy-engine {@code RecordCursor} over a CSV/TSV file powered by the same
 * Rust SIMD {@link CsvNativeDecoder} batch engine. Keeps the mapped file open
 * across {@link #toTop()} so rewinds observe a stable snapshot.
 */
final class ReadCsvRecordCursor implements NoRandomAccessRecordCursor {
    private static final Log LOG = LogFactory.getLog(ReadCsvRecordCursor.class);

    private final BatchRecord batchRecord = new BatchRecord();
    private final BatchView batchView;
    private final int[] columnLayouts;
    private final byte delimiter;
    private final FilesFacade ff;
    private final int fileColumnCount;
    private final ReadCsvRecordCursorFactory.FileIdentity fileIdentity;
    private final boolean hasHeader;
    private final boolean hasQuotes;
    private final DirectLongList outDesc;
    private final DirectIntList projColTypes;
    private final DirectIntList projFileCols;

    private int batchRowCount;
    private long buffersPtr;
    private @Nullable SqlExecutionCircuitBreaker circuitBreaker;
    private long cursorOffset;
    private long dataStartOffset;
    private long fd = -1;
    private long fileSize;
    private long mapAddr;
    private int rowInBatch;

    ReadCsvRecordCursor(
            FilesFacade ff,
            RecordMetadata fileMetadata,
            RecordMetadata projectedMetadata,
            ReadCsvRecordCursorFactory.FileIdentity fileIdentity,
            byte delimiter,
            boolean hasHeader,
            boolean hasQuotes
    ) {
        this.ff = ff;
        this.fileColumnCount = fileMetadata.getColumnCount();
        this.fileIdentity = fileIdentity;
        this.delimiter = delimiter;
        this.hasHeader = hasHeader;
        this.hasQuotes = hasQuotes;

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
        circuitBreaker = executionContext.getCircuitBreaker();
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        final MemoryTracker tracker = executionContext.getMemoryTracker();

        final long openedFd = TableUtils.openRO(ff, path, LOG);
        long addr = 0;
        long size = 0;
        long dataStart = 0;
        long nativeBufs = 0;
        try {
            size = ff.length(openedFd);
            if (size < 0) {
                throw CairoException.critical(ff.errno()).put("could not read CSV file size [path=").put(path).put(']');
            }
            if (!fileIdentity.matchesStat(ff, openedFd, path, size, outDesc.getAddress())) {
                throw TableReferenceOutOfDateException.of(path);
            }
            if (size > 0) {
                addr = TableUtils.mapRO(ff, openedFd, size, MemoryTag.MMAP_IMPORT);
                ff.madvise(addr, size, Files.POSIX_MADV_SEQUENTIAL);
                if (!fileIdentity.matchesPrefix(addr, size)) {
                    throw TableReferenceOutOfDateException.of(path);
                }
            }
            dataStart = computeDataStart(addr, size);
            final long allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_TEXT_PARSER_RSS, tracker);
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
            if (addr != 0) {
                ff.munmap(addr, size, MemoryTag.MMAP_IMPORT);
            }
            ff.close(openedFd);
            throw th;
        }

        this.fd = openedFd;
        this.mapAddr = addr;
        this.fileSize = size;
        this.buffersPtr = nativeBufs;
        this.dataStartOffset = dataStart;
        toTop();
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
        cursorOffset = dataStartOffset;
        rowInBatch = 0;
        batchRowCount = 0;
        batchRecord.of(null);
    }

    private @Nullable Throwable closeOpenState(@Nullable Throwable failure) {
        batchRecord.of(null);
        batchRowCount = 0;
        rowInBatch = 0;
        cursorOffset = 0;
        dataStartOffset = 0;
        circuitBreaker = null;
        if (buffersPtr != 0) {
            final long ptr = buffersPtr;
            buffersPtr = 0;
            CsvNativeDecoder.destroyBatchBuffers(ptr);
        }
        if (mapAddr != 0) {
            final long addr = mapAddr;
            final long size = fileSize;
            mapAddr = 0;
            fileSize = 0;
            try {
                ff.munmap(addr, size, MemoryTag.MMAP_IMPORT);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        } else {
            fileSize = 0;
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

    private long computeDataStart(long addr, long size) {
        if (addr == 0 || size == 0) {
            return size;
        }
        long start = 0;
        if (size >= 3
                && Unsafe.getByte(addr) == (byte) 0xEF
                && Unsafe.getByte(addr + 1) == (byte) 0xBB
                && Unsafe.getByte(addr + 2) == (byte) 0xBF) {
            start = 3;
        }
        if (!hasHeader) {
            return start;
        }
        if (hasQuotes && ReadCsvFunctionFactory.hasMalformedHeaderQuote(addr, start, size, delimiter)) {
            throw CairoException.nonCritical().put("unterminated quoted field in CSV header");
        }
        final long nl = CsvNativeDecoder.findFirstUnquotedNewline(addr + start, size - start, false, hasQuotes);
        if (nl < 0) {
            if (hasQuotes && CsvNativeDecoder.scanQuoteParity(addr + start, size - start) != 0) {
                throw CairoException.nonCritical().put("unterminated quoted field in CSV header");
            }
            return size;
        }
        return start + nl + 1;
    }

    private boolean loadNextBatch() {
        if (circuitBreaker != null) {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        }
        if (cursorOffset >= fileSize || buffersPtr == 0) {
            batchRowCount = 0;
            rowInBatch = 0;
            batchRecord.of(null);
            return false;
        }
        final long descAddr = outDesc.getAddress();
        final int rows = CsvNativeDecoder.parseBatch(
                buffersPtr,
                mapAddr,
                cursorOffset,
                fileSize,
                true,
                delimiter,
                hasQuotes,
                fileColumnCount,
                BatchRuntime.BATCH_ROW_COUNT,
                descAddr
        );
        cursorOffset = Unsafe.getLong(descAddr);
        if (rows <= 0) {
            batchRowCount = 0;
            rowInBatch = 0;
            batchRecord.of(null);
            return false;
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
