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

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.BorrowedArray;
import io.questdb.cairo.read.IoParquetFile;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.vm.MemoryCARWImpl;
import io.questdb.cairo.vm.Vm;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.table.ParquetFooterCache.CachedParquetFile;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.griffin.engine.table.parquet.ParquetFileDecoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.BinarySequence;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimals;
import io.questdb.std.DirectBinarySequence;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.FilesFacade;
import io.questdb.std.Long256;
import io.questdb.std.Long256Impl;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.DirectString;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8SplitString;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Record cursor for single-threaded read_parquet() SQL function.
 * <p>
 * Guards null column chunk pointers (e.g. row groups inside a column top) in
 * every {@link ParquetRecord} getter, returning each type's SQL NULL sentinel.
 */
public class ReadParquetRecordCursor implements NoRandomAccessRecordCursor {
    private static final long DEFAULT_GAP_BYTES = 64L << 10;
    private static final Log LOG = LogFactory.getLog(ReadParquetRecordCursor.class);
    private static final Runnable NOOP_LISTENER = () -> {
    };
    private final LongList auxPtrs = new LongList();
    private final LongList auxSizes = new LongList();
    private final DirectIntList columns;
    private final LongList dataPtrs = new LongList();
    private final LongList dataSizes = new LongList();
    private final ParquetFileDecoder decoder;
    private final ParquetFileDecoder extentsDecoder;
    private final FilesFacade ff;
    private final DirectLongList filterList;
    private final MemoryCARWImpl filterValues;
    private final Path ioPath = new Path();
    private final boolean isBinaryAsString;
    // doesn't include unsupported columns
    private final RecordMetadata metadata;
    private final @Nullable ObjList<PushdownFilterCondition> pushdownFilterConditions;
    private final ParquetRecord record;
    private final RowGroupBuffers rowGroupBuffers;
    private @Nullable CachedParquetFile cachedFile;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private int currentRowInRowGroup;
    private long filterBufEnd;
    private long gapBytes = DEFAULT_GAP_BYTES;
    private @Nullable IoParquetFile ioFile;
    private boolean isFilterListPrepared;
    // true while inside skipRows(): defeats the post-skip clamp so the skip
    // loop's switchToNextRowGroup decodes full row groups -- the skip can land
    // anywhere inside the group, and a [0, remaining) clamp would cut off the
    // rows at and after the landing position.
    private boolean isInSkipRows;
    private long maxRowsAfterSkip = RecordCursor.UNBOUNDED_ROW_COUNT;
    private @Nullable IoParquetFile.SyncRowGroupExtents rowGroupExtents;
    private int rowGroupIndex;
    private long rowGroupRowCount;
    private long rowsProducedSinceSkip;

    public ReadParquetRecordCursor(FilesFacade ff, RecordMetadata metadata, @Nullable ObjList<PushdownFilterCondition> pushdownFilterConditions) {
        this(ff, metadata, pushdownFilterConditions, false);
    }

    public ReadParquetRecordCursor(
            FilesFacade ff,
            RecordMetadata metadata,
            @Nullable ObjList<PushdownFilterCondition> pushdownFilterConditions,
            boolean isBinaryAsString
    ) {
        this.isBinaryAsString = isBinaryAsString;
        try {
            this.ff = ff;
            this.metadata = metadata;
            this.decoder = new ParquetFileDecoder();
            this.extentsDecoder = new ParquetFileDecoder();
            // keepClosed: defer the native allocation to the first reopen() in
            // of() so it lands under the per-query tracker bound there.
            this.rowGroupBuffers = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
            this.columns = new DirectIntList(32, MemoryTag.NATIVE_DEFAULT);
            this.record = new ParquetRecord(metadata.getColumnCount());
            this.pushdownFilterConditions = pushdownFilterConditions;
            if (pushdownFilterConditions != null && pushdownFilterConditions.size() > 0) {
                this.filterList = new DirectLongList(
                        (long) pushdownFilterConditions.size() * ParquetRowGroupFilter.LONGS_PER_FILTER,
                        MemoryTag.NATIVE_PARQUET_PARTITION_DECODER,
                        true
                );
                this.filterValues = new MemoryCARWImpl(
                        ParquetRowGroupFilter.FILTER_BUFFER_PAGE_SIZE,
                        ParquetRowGroupFilter.FILTER_BUFFER_MAX_PAGES,
                        MemoryTag.NATIVE_PARQUET_PARTITION_DECODER
                );
            } else {
                this.filterList = null;
                this.filterValues = null;
            }
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    /**
     * Validates that metadata columns can be projected from parquet and optionally populates column mappings.
     *
     * @param columns       if not null, will be populated with (parquetIndex, parquetType) pairs
     * @param columnMapping if not null, will be populated with the file position of each column as its column,
     *                      writer and original writer index
     * @return true if projection is possible, false otherwise
     */
    public static boolean canProjectMetadata(
            RecordMetadata metadata,
            ParquetFileDecoder decoder,
            @Nullable DirectIntList columns,
            @Nullable ColumnMapping columnMapping
    ) {
        return canProjectMetadata(metadata, decoder, columns, columnMapping, false);
    }

    public static boolean canProjectMetadata(
            RecordMetadata metadata,
            ParquetFileDecoder decoder,
            @Nullable DirectIntList columns,
            @Nullable ColumnMapping columnMapping,
            boolean isBinaryAsString
    ) {
        final ParquetFileDecoder.Metadata parquetMetadata = decoder.metadata();

        for (int i = 0; i < metadata.getColumnCount(); i++) {
            final int expectedType = metadata.getColumnType(i);
            final CharSequence columnName = metadata.getColumnName(i);
            final int parquetIndex = parquetMetadata.getColumnIndex(columnName);

            if (parquetIndex < 0) {
                return false;
            }

            final int actualType = parquetMetadata.getColumnType(parquetIndex);

            if (ColumnType.isUndefined(actualType)) {
                throw CairoException.nonCritical()
                        .put("could not decode parquet column [name=").put(columnName)
                        .put(", expected=").put(ColumnType.nameOf(expectedType))
                        .put(", actual=").put(ColumnType.nameOf(actualType))
                        .put("]");
            }

            final boolean isVarcharCoercion = expectedType == ColumnType.VARCHAR
                    && (actualType == ColumnType.SYMBOL || (isBinaryAsString && actualType == ColumnType.BINARY));
            if (!isVarcharCoercion && expectedType != actualType) {
                return false;
            }

            if (columns != null) {
                columns.add(parquetIndex);
                if (isVarcharCoercion) {
                    // Decode SYMBOL (and BINARY when binary_as_string is enabled) as VARCHAR_SLICE
                    // so that the aux format matches what ParquetRecord.getVarcharA() expects.
                    columns.add(ColumnType.VARCHAR_SLICE);
                } else {
                    int decodedType = actualType;
                    if (ColumnType.tagOf(decodedType) == ColumnType.VARCHAR) {
                        decodedType = ColumnType.VARCHAR_SLICE;
                    }
                    columns.add(decodedType);
                }
            }
            if (columnMapping != null) {
                // read_parquet() finds a column by its name. The field ids of an external file may be set
                // on some columns only, or repeat, so they do not identify its columns; the position does.
                columnMapping.addColumn(parquetIndex, parquetIndex, parquetIndex);
            }
        }

        return true;
    }

    @Override
    public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
        ParquetFileDecoder.Metadata meta = decoder.metadata();
        if (rowGroupIndex < 0) {
            counter.add(meta.getRowCount());
        } else {
            int rgCount = meta.getRowGroupCount();
            long remaining = rowGroupRowCount - currentRowInRowGroup - 1;
            counter.add(remaining);
            for (int i = rowGroupIndex + 1; i < rgCount; i++) {
                counter.add(meta.getRowGroupSize(i));
            }
        }

        // move cursor to the end
        rowGroupIndex = meta.getRowGroupCount();
        rowGroupRowCount = 0;
        currentRowInRowGroup = 0;
    }

    @Override
    public void close() {
        Throwable failure = closeOpenFile(null);
        failure = Misc.freeBestEffort(failure, rowGroupBuffers);
        failure = Misc.freeBestEffort(failure, rowGroupExtents);
        rowGroupExtents = null;
        failure = Misc.freeBestEffort(failure, columns);
        failure = Misc.freeBestEffort(failure, record);
        failure = Misc.freeBestEffort(failure, filterList);
        failure = Misc.freeBestEffort(failure, filterValues);
        failure = Misc.freeBestEffort(failure, ioPath);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public Record getRecord() {
        return record;
    }

    @Override
    public boolean hasNext() {
        // decodeRowGroup() returns the full row group size even for a clamped decode,
        // so rowGroupRowCount alone cannot bound reads: rows at and past the cap are
        // undecoded memory and the cursor must hard-stop before serving them.
        if (rowsProducedSinceSkip >= maxRowsAfterSkip) {
            return false;
        }
        if (++currentRowInRowGroup < rowGroupRowCount) {
            rowsProducedSinceSkip++;
            return true;
        }

        try {
            if (switchToNextRowGroup()) {
                rowsProducedSinceSkip++;
                return true;
            }
            return false;
        } catch (CairoException ex) {
            // A tripped circuit breaker (cancellation/timeout/remote-disconnect) must keep its
            // classification and message, not be relabeled as a corrupt-file error, so wire processors
            // that branch on isInterruption()/isCancellation() still see it rather than a read error.
            // Every breaker exception sets the interruption flag (queryCancelled/queryTimedOut/remote
            // disconnect), so isInterruption() identifies all of them; isCancellation() alone would miss
            // a timeout, which sets interruption but not cancellation. Key on isInterruption().
            // Likewise, a memory-limit breach (per-query or global RSS) is not corruption:
            // surface it unchanged so isOutOfMemory() and the limit message reach
            // the caller instead of a misleading "corrupted file" message.
            if (ex.isInterruption() || ex.isOutOfMemory()) {
                throw ex;
            }
            // Preserve the underlying decode error (e.g. the native parquet guard message) instead of
            // discarding it: read ex's message into a String before building the wrapper exception.
            final String cause = ex.getFlyweightMessage().toString();
            throw CairoException.nonCritical()
                    .put("Error reading. Parquet file is likely corrupted: ")
                    .put(cause);
        }
    }

    public void of(LPSZ path, SqlExecutionContext executionContext) throws SqlException {
        this.circuitBreaker = executionContext.getCircuitBreaker();
        // Release any previous handle before reopening
        CairoException.rethrowCleanupFailure(closeOpenFile(null));
        final CairoEngine engine = executionContext.getCairoEngine();
        final ParquetFooterCache footerCache = engine != null ? engine.getParquetFooterCache() : null;
        try {
            final CachedParquetFile snapshot = ParquetFooterCache.openSmallSnapshot(footerCache, ff, path, LOG);
            if (snapshot != null) {
                cachedFile = snapshot;
                decoder.of(cachedFile.getDecoder());
            } else {
                // File exceeds the bounded snapshot cap: stream one row group at a time via pread extents.
                ioPath.of(path);
                final IoParquetFile file = new IoParquetFile(ff, NOOP_LISTENER);
                final boolean isOpened = file.open(ioPath, false, null, footerCache);
                assert isOpened;
                ioFile = file;
                file.checkOpen();
                decoder.of(file.getDecoder());
                if (rowGroupExtents == null) {
                    rowGroupExtents = new IoParquetFile.SyncRowGroupExtents();
                }
                rowGroupExtents.setMemoryTracker(executionContext.getMemoryTracker());
                gapBytes = engine != null ? engine.getConfiguration().getBatchReadLateGapBytes() : DEFAULT_GAP_BYTES;
            }
            rowGroupBuffers.setMemoryTracker(executionContext.getMemoryTracker());
            rowGroupBuffers.reopen();
            columns.reopen();
            columns.clear();
            int n = metadata.getColumnCount();
            if (n > 0) {
                columns.setCapacity(2L * n);
                if (!canProjectMetadata(metadata, decoder, columns, null, isBinaryAsString)) {
                    // We need to recompile the factory as the Parquet metadata has changed.
                    throw TableReferenceOutOfDateException.of(path);
                }
            }
        } catch (Throwable th) {
            final Throwable cleanup = closeOpenFile(th);
            if (cleanup == th) {
                throw th;
            }
            CairoException.rethrowCleanupFailure(cleanup);
        }
        isFilterListPrepared = false;
        if (pushdownFilterConditions != null) {
            for (int i = 0, sz = pushdownFilterConditions.size(); i < sz; ++i) {
                pushdownFilterConditions.getQuick(i).init(executionContext);
            }
            isFilterListPrepared = filterList != null && ParquetRowGroupFilter.prepareFilterList(
                    decoder.metadata(),
                    pushdownFilterConditions,
                    filterList, filterValues,
                    // read_parquet() projects external files by name; resolve by name too.
                    false,
                    null,
                    isBinaryAsString
            );
            if (isFilterListPrepared) {
                filterBufEnd = filterValues.getAddress() + filterValues.getAppendOffset();
            }
        }

        toTop();
    }

    @Override
    public long preComputedStateSize() {
        return 0;
    }

    @Override
    public long size() {
        return decoder.metadata().getRowCount();
    }

    @Override
    public void skipRows(Counter rowCount, long maxRowsAfterSkip) {
        this.maxRowsAfterSkip = maxRowsAfterSkip;
        this.rowsProducedSinceSkip = 0;
        this.isInSkipRows = true;
        try {
            long toSkip = rowCount.get();

            while (toSkip > 0) {
                if (currentRowInRowGroup + 1 >= rowGroupRowCount) {
                    try {
                        if (!switchToNextRowGroup()) {
                            return;
                        }
                    } catch (CairoException ex) {
                        // A tripped circuit breaker must keep its classification and message instead of
                        // being relabeled as a corrupt-file error. Key on isInterruption(), set by every
                        // breaker exception; isCancellation() alone would miss a timeout (see hasNext).
                        if (ex.isInterruption() || ex.isOutOfMemory()) {
                            throw ex;
                        }
                        // Preserve the underlying decode error instead of discarding it (see hasNext).
                        final String cause = ex.getFlyweightMessage().toString();
                        throw CairoException.nonCritical()
                                .put("Error reading. Parquet file is likely corrupted: ")
                                .put(cause);
                    }
                    toSkip--;
                    rowCount.dec();
                    if (toSkip == 0) {
                        return;
                    }
                }

                long availableToSkip = rowGroupRowCount - currentRowInRowGroup - 1;
                long skipNow = Math.min(toSkip, availableToSkip);
                currentRowInRowGroup += (int) skipNow;
                toSkip -= skipNow;
                rowCount.dec(skipNow);
            }
        } finally {
            this.isInSkipRows = false;
        }
    }

    @Override
    public void toTop() {
        rowGroupIndex = -1;
        rowGroupRowCount = -1;
        currentRowInRowGroup = -1;
        maxRowsAfterSkip = RecordCursor.UNBOUNDED_ROW_COUNT;
        rowsProducedSinceSkip = 0;
    }

    private @Nullable Throwable closeOpenFile(@Nullable Throwable failure) {
        failure = Misc.freeBestEffort(failure, extentsDecoder);
        failure = Misc.freeBestEffort(failure, decoder);
        if (rowGroupExtents != null) {
            try {
                rowGroupExtents.releaseMemory();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        if (cachedFile != null) {
            final CachedParquetFile file = cachedFile;
            cachedFile = null;
            failure = file.release(failure);
        }
        if (ioFile != null) {
            final IoParquetFile file = ioFile;
            ioFile = null;
            try {
                file.release();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            try {
                file.closePath();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        return failure;
    }

    private long getStrAddr(int col) {
        long auxPtr = auxPtrs.get(col);
        long dataPtr = dataPtrs.get(col);
        if (auxPtr == 0 || dataPtr == 0) {
            return 0;
        }
        long dataOffset = Unsafe.getLong(auxPtr + currentRowInRowGroup * 8L);
        return dataPtr + dataOffset;
    }

    private boolean switchToNextRowGroup() {
        // Consult the breaker once per row group (and once on the first call, even for an empty file),
        // so a long sequential parquet scan stays cancellable.
        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
        dataPtrs.clear();
        dataSizes.clear();
        auxPtrs.clear();
        auxSizes.clear();
        while (++rowGroupIndex < decoder.metadata().getRowGroupCount()) {
            if (isFilterListPrepared && ParquetRowGroupFilter.canSkipRowGroup(
                    rowGroupIndex,
                    decoder,
                    filterList,
                    filterBufEnd
            )) {
                continue;
            }

            final int rowGroupSize = decoder.metadata().getRowGroupSize(rowGroupIndex);
            if (rowGroupSize < 0) {
                throw CairoException.nonCritical()
                        .put("invalid row group size [rowGroup=").put(rowGroupIndex)
                        .put(", rowGroupSize=").put(rowGroupSize)
                        .put(']');
            }
            if (rowGroupSize == 0) {
                continue;
            }
            final int decodeHi;
            if (isInSkipRows) {
                decodeHi = rowGroupSize;
            } else {
                final long remaining = maxRowsAfterSkip - rowsProducedSinceSkip;
                if (remaining <= 0) {
                    return false;
                }
                decodeHi = (int) Math.min(rowGroupSize, remaining);
            }
            final int decodedRows;
            if (ioFile != null) {
                if (columns.size() > 0) {
                    assert rowGroupExtents != null;
                    final long extentsAddr = rowGroupExtents.readRowGroup(ioFile, rowGroupIndex, columns, gapBytes);
                    extentsDecoder.ofExtents(ioFile.getDecoder(), extentsAddr, ioFile.getOpenId());
                    decodedRows = extentsDecoder.decodeRowGroup(rowGroupBuffers, columns, rowGroupIndex, 0, decodeHi);
                } else {
                    ioFile.verifyUnchanged();
                    decodedRows = decodeHi;
                }
            } else if (columns.size() > 0) {
                decodedRows = decoder.decodeRowGroup(rowGroupBuffers, columns, rowGroupIndex, 0, decodeHi);
            } else {
                decodedRows = decodeHi;
            }
            // Validate decoded row count against the row group bound before indexing decoded buffers.
            if (decodedRows < 0 || decodedRows > rowGroupSize) {
                throw CairoException.nonCritical()
                        .put("decoded row count out of bounds [rowGroup=").put(rowGroupIndex)
                        .put(", decodedRows=").put(decodedRows)
                        .put(", rowGroupSize=").put(rowGroupSize)
                        .put(']');
            }
            rowGroupRowCount = Math.min(decodedRows, decodeHi);
            if (rowGroupRowCount == 0) {
                continue;
            }

            for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                dataPtrs.add(rowGroupBuffers.getChunkDataPtr(i));
                dataSizes.add(rowGroupBuffers.getChunkDataSize(i));
                auxPtrs.add(rowGroupBuffers.getChunkAuxPtr(i));
                auxSizes.add(rowGroupBuffers.getChunkAuxSize(i));
            }
            currentRowInRowGroup = 0;
            return true;
        }
        return false;
    }

    private class ParquetRecord implements Record, QuietCloseable {
        private final ObjList<BorrowedArray> arrayBuffers;
        private final ObjList<DirectBinarySequence> bsViews;
        private final ObjList<DirectString> csViewsA;
        private final ObjList<DirectString> csViewsB;
        private final ObjList<Long256Impl> longs256A;
        private final ObjList<Long256Impl> longs256B;
        private final ObjList<Utf8SplitString> utf8ViewsA;
        private final ObjList<Utf8SplitString> utf8ViewsB;

        public ParquetRecord(int columnCount) {
            this.bsViews = new ObjList<>(columnCount);
            this.csViewsA = new ObjList<>(columnCount);
            this.csViewsB = new ObjList<>(columnCount);
            this.longs256A = new ObjList<>(columnCount);
            this.longs256B = new ObjList<>(columnCount);
            this.utf8ViewsA = new ObjList<>(columnCount);
            this.utf8ViewsB = new ObjList<>(columnCount);
            this.arrayBuffers = new ObjList<>(columnCount);
        }

        @Override
        public void close() {
            Misc.freeObjList(arrayBuffers);
        }

        @Override
        public ArrayView getArray(int col, int colType) {
            final BorrowedArray array = borrowedArray(col);
            final long auxPageAddress = auxPtrs.getQuick(col);
            if (auxPageAddress != 0) {
                final long auxPageLim = auxPageAddress + auxSizes.getQuick(col);
                final long dataPageAddress = dataPtrs.getQuick(col);
                final long dataPageLim = dataPageAddress + dataSizes.getQuick(col);
                array.of(
                        colType,
                        auxPageAddress,
                        auxPageLim,
                        dataPageAddress,
                        dataPageLim,
                        currentRowInRowGroup
                );
            } else {
                array.ofNull();
            }
            return array;
        }

        @Override
        public BinarySequence getBin(int col) {
            long auxPtr = auxPtrs.get(col);
            long dataPtr = dataPtrs.get(col);
            if (auxPtr == 0 || dataPtr == 0) {
                return null;
            }
            long dataOffset = Unsafe.getLong(auxPtr + currentRowInRowGroup * 8L);
            long len = Unsafe.getLong(dataPtr + dataOffset);
            if (len != TableUtils.NULL_LEN) {
                return bsView(col).of(dataPtr + dataOffset + 8L, len);
            }
            return null;
        }

        @Override
        public long getBinLen(int col) {
            long auxPtr = auxPtrs.get(col);
            long dataPtr = dataPtrs.get(col);
            if (auxPtr == 0 || dataPtr == 0) {
                return TableUtils.NULL_LEN;
            }
            long dataOffset = Unsafe.getLong(auxPtr + currentRowInRowGroup * 8L);
            return Unsafe.getLong(dataPtr + dataOffset);
        }

        @Override
        public boolean getBool(int col) {
            long dataPtr = dataPtrs.get(col);
            return dataPtr != 0 && Unsafe.getByte(dataPtr + currentRowInRowGroup) == 1;
        }

        @Override
        public byte getByte(int col) {
            long dataPtr = dataPtrs.get(col);
            return dataPtr != 0 ? Unsafe.getByte(dataPtr + currentRowInRowGroup) : (byte) 0;
        }

        @Override
        public char getChar(int col) {
            long dataPtr = dataPtrs.get(col);
            return dataPtr != 0 ? Unsafe.getChar(dataPtr + currentRowInRowGroup * 2L) : (char) 0;
        }

        @Override
        public void getDecimal128(int col, Decimal128 sink) {
            long dataPtr = dataPtrs.get(col);
            if (dataPtr != 0) {
                dataPtr += currentRowInRowGroup * 16L;
                sink.ofRaw(
                        Unsafe.getLong(dataPtr),
                        Unsafe.getLong(dataPtr + 8L)
                );
            } else {
                sink.ofRawNull();
            }
        }

        @Override
        public short getDecimal16(int col) {
            long dataPtr = dataPtrs.get(col);
            return dataPtr != 0 ? Unsafe.getShort(dataPtr + currentRowInRowGroup * 2L) : Decimals.DECIMAL16_NULL;
        }

        @Override
        public void getDecimal256(int col, Decimal256 sink) {
            long dataPtr = dataPtrs.get(col);
            if (dataPtr != 0) {
                dataPtr += currentRowInRowGroup * 32L;
                sink.ofRaw(
                        Unsafe.getLong(dataPtr),
                        Unsafe.getLong(dataPtr + 8L),
                        Unsafe.getLong(dataPtr + 16L),
                        Unsafe.getLong(dataPtr + 24L)
                );
            } else {
                sink.ofRawNull();
            }
        }

        @Override
        public int getDecimal32(int col) {
            long dataPtr = dataPtrs.get(col);
            return dataPtr != 0 ? Unsafe.getInt(dataPtr + currentRowInRowGroup * 4L) : Decimals.DECIMAL32_NULL;
        }

        @Override
        public long getDecimal64(int col) {
            long dataPtr = dataPtrs.get(col);
            return dataPtr != 0 ? Unsafe.getLong(dataPtr + currentRowInRowGroup * 8L) : Decimals.DECIMAL64_NULL;
        }

        @Override
        public byte getDecimal8(int col) {
            long dataPtr = dataPtrs.get(col);
            return dataPtr != 0 ? Unsafe.getByte(dataPtr + currentRowInRowGroup) : Decimals.DECIMAL8_NULL;
        }

        @Override
        public double getDouble(int col) {
            long dataPtr = dataPtrs.get(col);
            return dataPtr != 0 ? Unsafe.getDouble(dataPtr + currentRowInRowGroup * 8L) : Double.NaN;
        }

        @Override
        public float getFloat(int col) {
            long dataPtr = dataPtrs.get(col);
            return dataPtr != 0 ? Unsafe.getFloat(dataPtr + currentRowInRowGroup * 4L) : Float.NaN;
        }

        @Override
        public byte getGeoByte(int col) {
            long dataPtr = dataPtrs.get(col);
            return dataPtr != 0 ? Unsafe.getByte(dataPtr + currentRowInRowGroup) : GeoHashes.BYTE_NULL;
        }

        @Override
        public int getGeoInt(int col) {
            long dataPtr = dataPtrs.get(col);
            return dataPtr != 0 ? Unsafe.getInt(dataPtr + currentRowInRowGroup * 4L) : GeoHashes.INT_NULL;
        }

        @Override
        public long getGeoLong(int col) {
            long dataPtr = dataPtrs.get(col);
            return dataPtr != 0 ? Unsafe.getLong(dataPtr + currentRowInRowGroup * 8L) : GeoHashes.NULL;
        }

        @Override
        public short getGeoShort(int col) {
            long dataPtr = dataPtrs.get(col);
            return dataPtr != 0 ? Unsafe.getShort(dataPtr + currentRowInRowGroup * 2L) : GeoHashes.SHORT_NULL;
        }

        @Override
        public int getIPv4(int col) {
            long dataPtr = dataPtrs.get(col);
            return dataPtr != 0 ? Unsafe.getInt(dataPtr + currentRowInRowGroup * 4L) : Numbers.IPv4_NULL;
        }

        @Override
        public int getInt(int col) {
            long dataPtr = dataPtrs.get(col);
            return dataPtr != 0 ? Unsafe.getInt(dataPtr + currentRowInRowGroup * 4L) : Numbers.INT_NULL;
        }

        @Override
        public long getLong(int col) {
            long dataPtr = dataPtrs.get(col);
            return dataPtr != 0 ? Unsafe.getLong(dataPtr + currentRowInRowGroup * 8L) : Numbers.LONG_NULL;
        }

        @Override
        public long getLong128Hi(int col) {
            long dataPtr = dataPtrs.get(col);
            return dataPtr != 0 ? Unsafe.getLong(dataPtr + currentRowInRowGroup * 16L + 8) : Numbers.LONG_NULL;
        }

        @Override
        public long getLong128Lo(int col) {
            long dataPtr = dataPtrs.get(col);
            return dataPtr != 0 ? Unsafe.getLong(dataPtr + currentRowInRowGroup * 16L) : Numbers.LONG_NULL;
        }

        @Override
        public void getLong256(int col, CharSink<?> sink) {
            final long addr = getLong256Addr(col);
            if (addr != 0) {
                Numbers.appendLong256FromUnsafe(addr, sink);
            }
        }

        @Override
        public Long256 getLong256A(int col) {
            final long addr = getLong256Addr(col);
            if (addr == 0) {
                return Long256Impl.NULL_LONG256;
            }
            final Long256Impl long256 = long256A(col);
            long256.fromAddress(addr);
            return long256;
        }

        @Override
        public Long256 getLong256B(int col) {
            final long addr = getLong256Addr(col);
            if (addr == 0) {
                return Long256Impl.NULL_LONG256;
            }
            final Long256Impl long256 = long256B(col);
            long256.fromAddress(addr);
            return long256;
        }

        @Override
        public short getShort(int col) {
            long dataPtr = dataPtrs.get(col);
            return dataPtr != 0 ? Unsafe.getShort(dataPtr + currentRowInRowGroup * 2L) : (short) 0;
        }

        @Override
        public CharSequence getStrA(int col) {
            return getStr(getStrAddr(col), csViewA(col));
        }

        @Override
        public CharSequence getStrB(int col) {
            return getStr(getStrAddr(col), csViewB(col));
        }

        @Override
        public int getStrLen(int col) {
            final long addr = getStrAddr(col);
            return addr != 0 ? Unsafe.getInt(addr) : TableUtils.NULL_LEN;
        }

        @Nullable
        @Override
        public Utf8Sequence getVarcharA(int col) {
            long auxPtr = auxPtrs.get(col);
            return auxPtr != 0 ? VarcharTypeDriver.getSliceValue(auxPtr, currentRowInRowGroup, utf8ViewA(col)) : null;
        }

        @Nullable
        @Override
        public Utf8Sequence getVarcharB(int col) {
            long auxPtr = auxPtrs.get(col);
            return auxPtr != 0 ? VarcharTypeDriver.getSliceValue(auxPtr, currentRowInRowGroup, utf8ViewB(col)) : null;
        }

        @Override
        public int getVarcharSize(int col) {
            long auxPtr = auxPtrs.get(col);
            return auxPtr != 0 ? VarcharTypeDriver.getSliceValueSize(auxPtr, currentRowInRowGroup) : TableUtils.NULL_LEN;
        }

        private @NotNull BorrowedArray borrowedArray(int col) {
            BorrowedArray array = arrayBuffers.getQuiet(col);
            if (array != null) {
                return array;
            }
            arrayBuffers.extendAndSet(col, array = new BorrowedArray());
            return array;
        }

        private DirectBinarySequence bsView(int columnIndex) {
            if (bsViews.getQuiet(columnIndex) == null) {
                bsViews.extendAndSet(columnIndex, new DirectBinarySequence());
            }
            return bsViews.getQuick(columnIndex);
        }

        private DirectString csViewA(int columnIndex) {
            if (csViewsA.getQuiet(columnIndex) == null) {
                csViewsA.extendAndSet(columnIndex, new DirectString());
            }
            return csViewsA.getQuick(columnIndex);
        }

        private DirectString csViewB(int columnIndex) {
            if (csViewsB.getQuiet(columnIndex) == null) {
                csViewsB.extendAndSet(columnIndex, new DirectString());
            }
            return csViewsB.getQuick(columnIndex);
        }

        private long getLong256Addr(int col) {
            final long dataPtr = dataPtrs.get(col);
            return dataPtr != 0 ? dataPtr + (long) currentRowInRowGroup * Long256.BYTES : 0;
        }

        private DirectString getStr(long addr, DirectString view) {
            if (addr == 0) {
                return null;
            }
            final int len = Unsafe.getInt(addr);
            if (len != TableUtils.NULL_LEN) {
                return view.of(addr + Vm.STRING_LENGTH_BYTES, len);
            }
            return null;
        }

        private Long256Impl long256A(int columnIndex) {
            if (longs256A.getQuiet(columnIndex) == null) {
                longs256A.extendAndSet(columnIndex, new Long256Impl());
            }
            return longs256A.getQuick(columnIndex);
        }

        private Long256Impl long256B(int columnIndex) {
            if (longs256B.getQuiet(columnIndex) == null) {
                longs256B.extendAndSet(columnIndex, new Long256Impl());
            }
            return longs256B.getQuick(columnIndex);
        }

        private Utf8SplitString utf8ViewA(int columnIndex) {
            if (utf8ViewsA.getQuiet(columnIndex) == null) {
                utf8ViewsA.extendAndSet(columnIndex, new Utf8SplitString());
            }
            return utf8ViewsA.getQuick(columnIndex);
        }

        private Utf8SplitString utf8ViewB(int columnIndex) {
            if (utf8ViewsB.getQuiet(columnIndex) == null) {
                utf8ViewsB.extendAndSet(columnIndex, new Utf8SplitString());
            }
            return utf8ViewsB.getQuick(columnIndex);
        }
    }
}
