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

package io.questdb.cutlass.parquet;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.StringTypeDriver;
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.SymbolMapReaderImpl;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.arr.ArrayTypeDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.VirtualFunctionRecord;
import io.questdb.cairo.vm.MemoryCARWImpl;
import io.questdb.cairo.vm.api.MemoryR;
import io.questdb.griffin.PriorityMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.columns.ColumnFunction;
import io.questdb.griffin.engine.functions.columns.SymbolColumn;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.engine.groupby.MapSymbolColumn;
import io.questdb.griffin.engine.table.VirtualRecordCursorFactory;
import io.questdb.std.BoolList;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.Interval;
import io.questdb.std.Long256;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import static io.questdb.cairo.SymbolMapWriter.HEADER_SIZE;

/**
 * Materializes computed columns into native memory buffers for Parquet export.
 * Pass-through columns (simple column references) of a native page frame use its page pointers
 * directly (zero-copy); a Parquet page frame has none, so the materializer decodes its pass-through
 * columns and copies them like computed columns. Computed columns (expressions) are evaluated
 * row-by-row and written to allocated buffers.
 * <p>
 * Also supports cursor-based mode (no page frame backing) where all columns are materialized
 * from a RecordCursor. A SYMBOL column whose cursor passes a table column's symbol keys through
 * stays SYMBOL there: its buffer collects the keys, which the encoder resolves through the
 * table's symbol map. Every other SYMBOL column is written as STRING.
 */
public class HybridColumnMaterializer implements Mutable, QuietCloseable {
    private static final long DEFAULT_PAGE_SIZE = 1024 * 1024L;

    private static void addColumnData(DirectLongList columnData, MemoryCARWImpl dataBuf, MemoryCARWImpl auxBuf, int columnType) {
        columnData.add(0L); // no col top
        columnData.add(dataBuf.addressOf(0));
        columnData.add(dataBuf.getAppendOffset());
        if (auxBuf != null) {
            columnData.add(auxBuf.addressOf(0));
            // For STRING and BINARY columns, the aux buffer has N+1 entries. Discard the
            // last entry, which refers to the offset of the yet-unwritten value.
            long auxSize = auxBuf.getAppendOffset();
            if (hasOffsetAux(columnType)) {
                auxSize -= Long.BYTES;
            }
            columnData.add(auxSize);
        } else {
            columnData.add(0L);
            columnData.add(0L);
        }
        columnData.add(0L);
        columnData.add(0L);
    }

    private static void addSymbolTable(DirectLongList columnData, PageFrameCursor cursor, int baseColIdx) {
        SymbolMapReader symbolMapReader = (SymbolMapReader) cursor.getSymbolTable(baseColIdx);
        final MemoryR symbolValuesMem = symbolMapReader.getSymbolValuesColumn();
        final MemoryR symbolOffsetsMem = symbolMapReader.getSymbolOffsetsColumn();
        columnData.add(symbolValuesMem.addressOf(0));
        columnData.add(symbolValuesMem.size());
        columnData.add(symbolOffsetsMem.addressOf(HEADER_SIZE));
        columnData.add(symbolMapReader.getSymbolCount());
    }

    private static boolean hasOffsetAux(int columnType) {
        final int tag = ColumnType.tagOf(columnType);
        return tag == ColumnType.STRING || tag == ColumnType.BINARY;
    }

    private static boolean isTypePreservingParquetPassThrough(int sourceColumnType, int outputColumnType) {
        return sourceColumnType == outputColumnType
                && outputColumnType == toExportColumnType(outputColumnType);
    }

    // The layout of a pass-through SYMBOL column, with the keys from the materialization buffer
    private static void addSymbolColumnData(DirectLongList columnData, MemoryCARWImpl keyBuf, SymbolMapReader symbolMap) {
        columnData.add(0L); // no col top
        columnData.add(keyBuf.addressOf(0));
        columnData.add(keyBuf.getAppendOffset());
        final MemoryR symbolValuesMem = symbolMap.getSymbolValuesColumn();
        final MemoryR symbolOffsetsMem = symbolMap.getSymbolOffsetsColumn();
        columnData.add(symbolValuesMem.addressOf(0));
        columnData.add(symbolValuesMem.size());
        columnData.add(symbolOffsetsMem.addressOf(HEADER_SIZE));
        columnData.add(symbolMap.getSymbolCount());
    }

    /**
     * Returns the table's symbol map that resolves the keys the cursor returns for a SYMBOL column, when the column
     * passes a table column's keys through: the cursor's symbol table for the column is the table's map or a view of
     * it, or reaches it only through column references. Returns null for every other column, such as a SYMBOL that a
     * function computes, an aggregate, a cast to SYMBOL or a UNION of SYMBOL columns, and for a map without memory.
     */
    private static @Nullable SymbolMapReader findTableSymbolMap(RecordMetadata metadata, RecordCursor cursor, int columnIndex) {
        if (!ColumnType.isSymbol(metadata.getColumnType(columnIndex)) || !metadata.isSymbolTableStatic(columnIndex)) {
            return null;
        }
        SymbolTable symbolTable;
        try {
            symbolTable = cursor.getSymbolTable(columnIndex);
        } catch (UnsupportedOperationException e) {
            // a cursor that serves no symbol tables
            return null;
        }
        while (true) {
            if (symbolTable instanceof SymbolMapReader symbolMapReader) {
                return symbolMapReader.getSymbolValuesColumn() != null && symbolMapReader.getSymbolOffsetsColumn() != null
                        ? symbolMapReader
                        : null;
            }
            final SymbolMapReaderImpl viewedReader = SymbolMapReaderImpl.getViewedReader(symbolTable);
            if (viewedReader != null) {
                symbolTable = viewedReader;
                continue;
            }
            if (!(symbolTable instanceof SymbolFunction symbolFunction) || !symbolFunction.isSymbolTableStatic()) {
                return null;
            }
            if (symbolFunction instanceof MemoizerFunction memoizerFunction) {
                final Function arg = memoizerFunction.getArg();
                // a memoizer reports a static symbol table only for a SymbolFunction argument
                assert arg instanceof SymbolTable;
                symbolTable = (SymbolTable) arg;
            } else if (symbolFunction instanceof SymbolColumn symbolColumn) {
                symbolTable = symbolColumn.getSourceSymbolTable();
            } else if (symbolFunction instanceof MapSymbolColumn mapSymbolColumn) {
                symbolTable = mapSymbolColumn.getSourceSymbolTable();
            } else {
                return null;
            }
        }
    }

    private static int toExportColumnType(int columnType) {
        if (ColumnType.isSymbol(columnType)) {
            return ColumnType.STRING;
        }
        if (columnType == ColumnType.VARCHAR_SLICE) {
            return ColumnType.VARCHAR;
        }
        return columnType;
    }

    private final GenericRecordMetadata adjustedMetadata = new GenericRecordMetadata();
    // Per computed col: aux memory (for var-size) or null (for fixed-size)
    private final ObjList<MemoryCARWImpl> auxBuffers = new ObjList<>();
    // Per output col: base col index, or -1 if computed
    private final IntList baseColumnMap = new IntList();
    // Reuse pool for MemoryCARWImpl instances released by releasePinnedBuffers()
    private final ObjList<MemoryCARWImpl> bufferPool = new ObjList<>();
    // Per buffer slot: the export column type the slot holds
    private final IntList bufferTypes = new IntList();
    // Per output col: index into buffer lists, or -1 if pass-through
    private final IntList computedBufferIdx = new IntList();
    // Dense array of output column indices that are computed (not pass-through)
    private final IntList computedColumnIndices = new IntList();
    // Pre-computed per-column: Function instances (page-frame path only)
    private final ObjList<Function> computedFunctions = new ObjList<>();
    // Pre-computed per-column: isSymbol(srcType) && outputType == STRING (page-frame path only)
    private final BoolList computedIsSymbolToString = new BoolList();
    // Pre-computed per-column: adjustedMetadata.getColumnType(computedColumnIndices[k])
    private final IntList computedOutputTypes = new IntList();
    // Pre-computed per-column: the type writeColumnValue() reads the column as (cursor path)
    private final IntList computedSourceTypes = new IntList();
    // Per output col, cursor path only: the table symbol map of a SYMBOL column that the export keeps as SYMBOL, or
    // null for every other column
    private final ObjList<SymbolMapReader> cursorSymbolMaps = new ObjList<>();
    // Per computed col: data memory
    private final ObjList<MemoryCARWImpl> dataBuffers = new ObjList<>();
    private final Decimal128 decimal128A = new Decimal128();
    private final Decimal256 decimal256A = new Decimal256();
    private final HybridSymbolTableSource hybridSymbolTableSource = new HybridSymbolTableSource();
    private final ReusablePageFrameMemory pageFrameMemory = new ReusablePageFrameMemory();
    private final PageFrameMemoryRecord pageFrameRecord = new PageFrameMemoryRecord();
    // Per output col: buffer slot that holds a pass-through column copied from a Parquet frame, or -1
    private final IntList passThroughBufferIdx = new IntList();
    // Dense array of output column indices that are pass-through (page-frame path only)
    private final IntList passThroughColumnIndices = new IntList();
    // Buffers that Rust still references (pending_partitions). Freed after row group flush.
    private final ObjList<MemoryCARWImpl> pinnedAuxBuffers = new ObjList<>();
    private final ObjList<MemoryCARWImpl> pinnedDataBuffers = new ObjList<>();
    private int computedCount;
    private CairoConfiguration configuration;
    private VirtualFunctionRecord functionRecord;
    private ObjList<Function> functions;
    private int outputColumnCount;
    // A Parquet frame carries no page addresses; these decode it the way a query scan does
    private PageFrameAddressCache parquetFrameAddressCache;
    private PageFrameMemoryPool parquetFrameMemoryPool;
    private VirtualRecordCursorFactory virtualFactory;

    /**
     * Builds column data by reading rows from a RecordCursor (cursor-based path, no page frame backing).
     *
     * @param cursor     the record cursor to read from
     * @param columnData output: 7 longs per column
     * @param batchSize  max rows per batch
     * @return number of rows materialized (0 when cursor exhausted)
     */
    public long buildColumnDataFromCursor(RecordCursor cursor, DirectLongList columnData, long batchSize) {
        Record record = cursor.getRecord();
        if (!cursor.hasNext()) {
            return 0;
        }

        resetBuffers();
        long rowCount = 0;
        do {
            for (int k = 0; k < computedCount; k++) {
                int bufIdx = computedBufferIdx.getQuick(computedColumnIndices.getQuick(k));
                MemoryCARWImpl dataBuf = dataBuffers.getQuick(bufIdx);
                MemoryCARWImpl auxBuf = auxBuffers.getQuick(bufIdx);
                writeColumnValue(record, computedColumnIndices.getQuick(k), computedSourceTypes.getQuick(k), dataBuf, auxBuf);
            }
            rowCount++;
        } while (rowCount < batchSize && cursor.hasNext());

        columnData.clear();
        for (int k = 0; k < computedCount; k++) {
            final int columnIndex = computedColumnIndices.getQuick(k);
            int bufIdx = computedBufferIdx.getQuick(columnIndex);
            MemoryCARWImpl dataBuf = dataBuffers.getQuick(bufIdx);
            final SymbolMapReader symbolMap = cursorSymbolMaps.getQuick(columnIndex);
            if (symbolMap != null) {
                addSymbolColumnData(columnData, dataBuf, symbolMap);
            } else {
                addColumnData(columnData, dataBuf, auxBuffers.getQuick(bufIdx), computedOutputTypes.getQuick(k));
            }
        }
        return rowCount;
    }

    /**
     * Builds the mixed 7-longs column data array for a page frame (page-frame-backed path).
     * Pass-through columns of a native frame get their data from the page frame directly;
     * a Parquet frame has no page addresses, so this method decodes its pass-through columns
     * and copies them into materialization buffers. Computed columns get their data from
     * materialization buffers.
     *
     * @param cursor     page frame cursor for symbol tables
     * @param frame      current page frame
     * @param columnData output: 7 longs per column
     * @return number of rows in this frame
     */
    public long buildColumnDataFromPageFrame(PageFrameCursor cursor, PageFrame frame, DirectLongList columnData) {
        CopyExportRequestTask.checkRawPageFrame(frame);
        final long frameRowCount = frame.getPartitionHi() - frame.getPartitionLo();
        final boolean isParquet = frame.getFormat() == PartitionFormat.PARQUET;
        if (isParquet) {
            decodeParquetFrame(cursor, frame);
        } else {
            populatePageFrameRecord(frame);
        }
        materializeColumns(frameRowCount, isParquet);

        columnData.clear();
        for (int i = 0; i < outputColumnCount; i++) {
            final int baseColIdx = baseColumnMap.getQuick(i);
            final int adjustedType = adjustedMetadata.getColumnType(i);

            if (baseColIdx >= 0 && !isParquet) {
                // Pass-through column: read directly from page frame.
                // Var-size columns may have an empty .d file when all values are inlined into
                // the aux vector (see FwdTableReaderPageFrameCursor for the producer contract);
                // use the aux address as the column-top detector to avoid materialising live
                // rows as NULL.
                final long pageAddress = frame.getPageAddress(baseColIdx);
                final long localColTop;
                if (ColumnType.isVarSize(adjustedType)) {
                    localColTop = frame.getAuxPageAddress(baseColIdx) > 0 ? 0 : frameRowCount;
                } else {
                    localColTop = pageAddress > 0 ? 0 : frameRowCount;
                }

                columnData.add(localColTop);
                columnData.add(pageAddress);
                columnData.add(frame.getPageSize(baseColIdx));
                if (ColumnType.isSymbol(adjustedType)) {
                    addSymbolTable(columnData, cursor, baseColIdx);
                } else {
                    columnData.add(frame.getAuxPageAddress(baseColIdx));
                    columnData.add(frame.getAuxPageSize(baseColIdx));
                    columnData.add(0L);
                    columnData.add(0L);
                }
            } else {
                final int bufIdx = baseColIdx >= 0 ? passThroughBufferIdx.getQuick(i) : computedBufferIdx.getQuick(i);
                final MemoryCARWImpl dataBuf = dataBuffers.getQuick(bufIdx);
                if (ColumnType.isSymbol(adjustedType)) {
                    columnData.add(0L);
                    columnData.add(dataBuf.addressOf(0));
                    columnData.add(dataBuf.getAppendOffset());
                    addSymbolTable(columnData, cursor, baseColIdx);
                } else {
                    addColumnData(columnData, dataBuf, auxBuffers.getQuick(bufIdx), adjustedType);
                }
            }
        }
        return frameRowCount;
    }

    /**
     * Resets state for reuse: frees data/aux buffers and nulls references,
     * but retains {@code pageFrameMemory}'s native allocations (DirectLongLists).
     * Use {@link #close()} to fully release all native memory including
     * {@code pageFrameMemory}.
     */
    @Override
    public void clear() {
        releasePinnedBuffers();
        for (int i = 0, n = bufferPool.size(); i < n; i++) {
            Misc.free(bufferPool.getQuick(i));
        }
        bufferPool.clear();
        for (int i = 0, n = dataBuffers.size(); i < n; i++) {
            Misc.free(dataBuffers.getQuick(i));
        }
        dataBuffers.clear();
        for (int i = 0, n = auxBuffers.size(); i < n; i++) {
            Misc.free(auxBuffers.getQuick(i));
        }
        auxBuffers.clear();
        bufferTypes.clear();
        pageFrameMemory.clear();
        Misc.clear(parquetFrameAddressCache);
        Misc.clear(parquetFrameMemoryPool);
        baseColumnMap.clear();
        computedBufferIdx.clear();
        computedColumnIndices.clear();
        computedFunctions.clear();
        computedIsSymbolToString.clear();
        computedOutputTypes.clear();
        computedSourceTypes.clear();
        passThroughBufferIdx.clear();
        passThroughColumnIndices.clear();
        configuration = null;
        cursorSymbolMaps.clear();
        functions = null;
        functionRecord = null;
        virtualFactory = null;
        adjustedMetadata.clear();
        computedCount = 0;
        outputColumnCount = 0;
    }

    @Override
    public void close() {
        clear();
        Misc.free(pageFrameMemory);
        parquetFrameMemoryPool = Misc.free(parquetFrameMemoryPool);
        parquetFrameAddressCache = Misc.free(parquetFrameAddressCache);
        pageFrameRecord.close();
    }

    public GenericRecordMetadata getAdjustedMetadata() {
        return adjustedMetadata;
    }

    public IntList getBaseColumnMap() {
        return baseColumnMap;
    }

    /**
     * Returns the table symbol map through which the encoder resolves the keys of a SYMBOL column that a
     * cursor-based set-up keeps as SYMBOL, or null for every other column.
     */
    @TestOnly
    public @Nullable SymbolMapReader getCursorSymbolMap(int columnIndex) {
        return cursorSymbolMaps.getQuiet(columnIndex);
    }

    /**
     * Frees all pinned buffers that were being held for Rust's pending_partitions.
     * Call after a row group flush when all pinned partitions have been drained.
     */
    public void releasePinnedBuffers() {
        for (int i = 0, n = pinnedDataBuffers.size(); i < n; i++) {
            bufferPool.add(pinnedDataBuffers.getQuick(i));
        }
        pinnedDataBuffers.clear();
        for (int i = 0, n = pinnedAuxBuffers.size(); i < n; i++) {
            MemoryCARWImpl buf = pinnedAuxBuffers.getQuick(i);
            if (buf != null) {
                bufferPool.add(buf);
            }
        }
        pinnedAuxBuffers.clear();
    }

    /**
     * Sets up for cursor-based export: all columns materialized from a RecordCursor
     * (no page frame backing). This is the fallback path used when the cursor-mode
     * factory is not a {@link io.questdb.griffin.engine.table.VirtualRecordCursorFactory}
     * (e.g. join factories, aggregation factories).
     *
     * @param metadata the metadata of the cursor's records
     * @param cursor   the cursor the export reads; its symbol tables show which SYMBOL columns
     *                 pass a table's symbol keys through, and it must stay open until the export ends
     */
    public void setUp(RecordMetadata metadata, RecordCursor cursor) {
        this.outputColumnCount = metadata.getColumnCount();
        this.baseColumnMap.setPos(outputColumnCount);
        this.computedBufferIdx.setPos(outputColumnCount);
        this.functions = null;

        adjustedMetadata.clear();
        computedCount = 0;
        cursorSymbolMaps.setAll(outputColumnCount, null);

        for (int i = 0; i < outputColumnCount; i++) {
            int columnType = metadata.getColumnType(i);
            baseColumnMap.setQuick(i, -1); // all computed in full mode
            final SymbolMapReader symbolMap = findTableSymbolMap(metadata, cursor, i);
            if (symbolMap != null) {
                addTableSymbolColumn(metadata, i, metadata.getColumnMetadata(i).getParquetEncodingConfig(), symbolMap);
            } else {
                int parquetEncodingConfig = 0;
                if (columnType == toExportColumnType(columnType)) {
                    parquetEncodingConfig = metadata.getColumnMetadata(i).getParquetEncodingConfig();
                }
                addComputedColumn(metadata, i, columnType, parquetEncodingConfig);
            }
        }

        buildComputedColumnIndices();

        int tsIdx = metadata.getTimestampIndex();
        if (tsIdx >= 0) {
            adjustedMetadata.setTimestampIndex(tsIdx);
        }
    }

    /**
     * Sets up for cursor-based export of a virtual factory: all columns are materialized
     * from a RecordCursor, but true pass-through columns can still inherit parquet encoding
     * overrides when the exported type is unchanged.
     *
     * @param vf     the virtual factory of the export
     * @param cursor the factory's cursor that the export reads; its symbol tables show which SYMBOL
     *               columns pass a table's symbol keys through, and it must stay open until the export ends
     */
    public void setUpCursorBacked(VirtualRecordCursorFactory vf, RecordCursor cursor) {
        PriorityMetadata priorityMetadata = vf.getPriorityMetadata();
        ObjList<Function> vfFunctions = vf.getFunctions();
        RecordMetadata outputMeta = vf.getMetadata();
        RecordMetadata baseMeta = vf.getBaseFactory().getMetadata();
        this.outputColumnCount = outputMeta.getColumnCount();
        this.baseColumnMap.setPos(outputColumnCount);
        this.computedBufferIdx.setPos(outputColumnCount);
        this.functions = null;

        adjustedMetadata.clear();
        computedCount = 0;
        cursorSymbolMaps.setAll(outputColumnCount, null);

        for (int i = 0; i < outputColumnCount; i++) {
            int columnType = outputMeta.getColumnType(i);
            final SymbolMapReader symbolMap = findTableSymbolMap(outputMeta, cursor, i);
            int parquetEncodingConfig = 0;
            ColumnFunction cf = ColumnFunction.unwrap(vfFunctions.getQuick(i));
            if (cf != null) {
                int baseColIdx = priorityMetadata.getBaseColumnIndex(cf.getColumnIndex());
                if (baseColIdx >= 0) {
                    int sourceColumnType = baseMeta.getColumnType(baseColIdx);
                    // A kept column references a base SYMBOL column and stays SYMBOL, so its type is preserved too.
                    if (symbolMap != null || isTypePreservingParquetPassThrough(sourceColumnType, columnType)) {
                        parquetEncodingConfig = baseMeta.getColumnMetadata(baseColIdx).getParquetEncodingConfig();
                    }
                }
            }

            baseColumnMap.setQuick(i, -1); // all columns are materialized in cursor mode
            if (symbolMap != null) {
                addTableSymbolColumn(outputMeta, i, parquetEncodingConfig, symbolMap);
            } else {
                addComputedColumn(outputMeta, i, columnType, parquetEncodingConfig);
            }
        }

        buildComputedColumnIndices();

        int tsIdx = outputMeta.getTimestampIndex();
        if (tsIdx >= 0) {
            adjustedMetadata.setTimestampIndex(tsIdx);
        }
    }

    /**
     * Sets up for page-frame-backed export: classifies columns as pass-through or computed,
     * allocates buffers for computed columns only.
     * <p>
     * The caller must ensure there are no computed BINARY columns before calling this method.
     */
    public void setUpPageFrameBacked(
            VirtualRecordCursorFactory vf,
            PageFrameCursor pfc,
            SqlExecutionContext ctx
    ) throws SqlException {
        PriorityMetadata priorityMetadata = vf.getPriorityMetadata();
        this.virtualFactory = vf;
        this.functions = vf.getFunctions();
        RecordMetadata outputMeta = vf.getMetadata();
        RecordMetadata baseMeta = vf.getBaseFactory().getMetadata();
        this.outputColumnCount = outputMeta.getColumnCount();
        this.baseColumnMap.setPos(outputColumnCount);
        this.computedBufferIdx.setPos(outputColumnCount);
        this.passThroughBufferIdx.setAll(outputColumnCount, -1);
        this.passThroughColumnIndices.clear();
        this.adjustedMetadata.clear();
        this.computedCount = 0;
        this.configuration = ctx.getCairoEngine().getConfiguration();
        cursorSymbolMaps.clear();

        for (int i = 0; i < outputColumnCount; i++) {
            ColumnFunction cf = ColumnFunction.unwrap(functions.getQuick(i));
            int baseColIdx = -1;

            if (cf != null) {
                int joinSpaceIdx = cf.getColumnIndex();
                // The column index in function space includes virtualColumnReservedSlots offset.
                // For base columns, the index is >= virtualColumnReservedSlots.
                int priorityMetadataBaseIdx = priorityMetadata.getBaseColumnIndex(joinSpaceIdx);
                if (priorityMetadataBaseIdx >= 0) {
                    baseColIdx = priorityMetadataBaseIdx;
                }
            }

            int columnType = outputMeta.getColumnType(i);
            baseColumnMap.setQuick(i, baseColIdx);

            if (baseColIdx >= 0) {
                // Pass-through
                computedBufferIdx.setQuick(i, -1);
                passThroughColumnIndices.add(i);
                TableColumnMetadata passThrough;
                if (ColumnType.isSymbol(columnType)) {
                    // SYMBOL columns require the extended constructor
                    passThrough = new TableColumnMetadata(
                            outputMeta.getColumnName(i),
                            columnType,
                            IndexType.NONE,
                            0,
                            true,
                            null
                    );
                } else {
                    passThrough = new TableColumnMetadata(
                            outputMeta.getColumnName(i),
                            columnType
                    );
                }
                // Forward the per-column parquet encoding config from the source
                // metadata so that user-specified PARQUET_ENCODING(...) overrides
                // survive the hybrid pass-through path. Computed columns keep the
                // default 0 because the encoding choice does not translate when
                // the column type changes (e.g. SYMBOL -> STRING).
                passThrough.setParquetEncodingConfig(
                        baseMeta.getColumnMetadata(baseColIdx).getParquetEncodingConfig()
                );
                adjustedMetadata.add(passThrough);
            } else {
                assert ColumnType.tagOf(columnType) != ColumnType.BINARY;
                addComputedColumn(outputMeta, i, columnType);
            }
        }

        buildComputedColumnIndices();

        // Pre-compute function references and symbol-to-string flags
        computedFunctions.setPos(computedCount);
        computedIsSymbolToString.setPos(computedCount);
        for (int k = 0; k < computedCount; k++) {
            int i = computedColumnIndices.getQuick(k);
            Function func = functions.getQuick(i);
            computedFunctions.setQuick(k, func);
            computedIsSymbolToString.setQuick(k, ColumnType.isSymbol(func.getType())
                    && computedOutputTypes.getQuick(k) == ColumnType.STRING);
        }

        // Set timestamp index
        int tsIdx = outputMeta.getTimestampIndex();
        if (tsIdx >= 0) {
            adjustedMetadata.setTimestampIndex(tsIdx);
        }

        // Set up function evaluation record
        int virtualColumnReservedSlots = priorityMetadata.getVirtualColumnReservedSlots();
        functionRecord = new VirtualFunctionRecord(functions, virtualColumnReservedSlots);
        hybridSymbolTableSource.of(pfc, virtualColumnReservedSlots);
        pageFrameRecord.of(hybridSymbolTableSource);

        // Init functions with symbol table source
        Function.init(functions, hybridSymbolTableSource, ctx, null);
        functionRecord.of(pageFrameRecord);
    }

    private void addComputedColumn(RecordMetadata metadata, int i, int columnType) {
        addComputedColumn(metadata, i, columnType, 0);
    }

    private void addComputedColumn(RecordMetadata metadata, int i, int columnType, int parquetEncodingConfig) {
        int adjustedType = toExportColumnType(columnType);
        computedBufferIdx.setQuick(i, computedCount);
        allocateBuffer(adjustedType);
        computedSourceTypes.add(columnType);
        computedCount++;
        TableColumnMetadata adjustedColumn = new TableColumnMetadata(metadata.getColumnName(i), adjustedType);
        adjustedColumn.setParquetEncodingConfig(parquetEncodingConfig);
        adjustedMetadata.add(adjustedColumn);
    }

    // Keeps a SYMBOL column as SYMBOL: its buffer collects the keys, which the encoder resolves
    // through the table's symbol map, as for a pass-through SYMBOL column.
    private void addTableSymbolColumn(RecordMetadata metadata, int i, int parquetEncodingConfig, SymbolMapReader symbolMap) {
        computedBufferIdx.setQuick(i, computedCount);
        allocateBuffer(ColumnType.SYMBOL);
        // writeColumnValue() reads the keys with getInt()
        computedSourceTypes.add(ColumnType.INT);
        computedCount++;
        final TableColumnMetadata column = new TableColumnMetadata(
                metadata.getColumnName(i),
                ColumnType.SYMBOL,
                IndexType.NONE,
                0,
                true,
                null
        );
        column.setParquetEncodingConfig(parquetEncodingConfig);
        adjustedMetadata.add(column);
        cursorSymbolMaps.setQuick(i, symbolMap);
    }

    private void allocateBuffer(int columnType) {
        dataBuffers.add(obtainBuffer());
        auxBuffers.add(ColumnType.isVarSize(columnType) ? obtainBuffer() : null);
        bufferTypes.add(columnType);
    }

    private void buildComputedColumnIndices() {
        computedColumnIndices.setPos(computedCount);
        computedOutputTypes.setPos(computedCount);
        int k = 0;
        for (int i = 0; i < outputColumnCount; i++) {
            if (baseColumnMap.getQuick(i) < 0) {
                computedColumnIndices.setQuick(k, i);
                computedOutputTypes.setQuick(k, adjustedMetadata.getColumnType(i));
                k++;
            }
        }
    }

    private void decodeParquetFrame(PageFrameCursor cursor, PageFrame frame) {
        if (parquetFrameMemoryPool == null) {
            parquetFrameAddressCache = new PageFrameAddressCache();
            parquetFrameMemoryPool = new PageFrameMemoryPool(configuration);
        }
        for (int k = 0, n = passThroughColumnIndices.size(); k < n; k++) {
            final int i = passThroughColumnIndices.getQuick(k);
            if (passThroughBufferIdx.getQuick(i) < 0) {
                passThroughBufferIdx.setQuick(i, dataBuffers.size());
                allocateBuffer(adjustedMetadata.getColumnType(i));
            }
        }
        parquetFrameAddressCache.of(virtualFactory.getBaseFactory().getMetadata(), cursor);
        parquetFrameAddressCache.add(0, frame);
        parquetFrameMemoryPool.of(parquetFrameAddressCache);
        parquetFrameMemoryPool.navigateTo(0, pageFrameRecord);
    }

    private void materializeColumns(long frameRowCount, boolean isParquet) {
        resetBuffers();
        for (long row = 0; row < frameRowCount; row++) {
            pageFrameRecord.setRowIndex(row);
            virtualFactory.clearMemos();
            for (int k = 0; k < computedCount; k++) {
                int bufIdx = computedBufferIdx.getQuick(computedColumnIndices.getQuick(k));
                MemoryCARWImpl dataBuf = dataBuffers.getQuick(bufIdx);
                MemoryCARWImpl auxBuf = auxBuffers.getQuick(bufIdx);
                if (computedIsSymbolToString.get(k)) {
                    CharSequence sym = computedFunctions.getQuick(k).getSymbol(functionRecord.getInternalJoinRecord());
                    StringTypeDriver.appendValue(auxBuf, dataBuf, sym);
                } else {
                    writeComputedValue(computedFunctions.getQuick(k), functionRecord.getInternalJoinRecord(), computedOutputTypes.getQuick(k), dataBuf, auxBuf);
                }
            }
            if (isParquet) {
                for (int k = 0, n = passThroughColumnIndices.size(); k < n; k++) {
                    final int i = passThroughColumnIndices.getQuick(k);
                    final int bufIdx = passThroughBufferIdx.getQuick(i);
                    final int columnType = adjustedMetadata.getColumnType(i);
                    final int baseColIdx = baseColumnMap.getQuick(i);
                    if (ColumnType.isSymbol(columnType)) {
                        dataBuffers.getQuick(bufIdx).putInt(pageFrameRecord.getInt(baseColIdx));
                    } else {
                        writeColumnValue(pageFrameRecord, baseColIdx, columnType, dataBuffers.getQuick(bufIdx), auxBuffers.getQuick(bufIdx));
                    }
                }
            }
        }
    }

    private MemoryCARWImpl obtainBuffer() {
        int n = bufferPool.size();
        if (n > 0) {
            MemoryCARWImpl buf = bufferPool.getQuick(n - 1);
            bufferPool.setQuick(n - 1, null);
            bufferPool.setPos(n - 1);
            buf.truncate();
            return buf;
        }
        return new MemoryCARWImpl(DEFAULT_PAGE_SIZE, Integer.MAX_VALUE, MemoryTag.NATIVE_PARQUET_EXPORTER);
    }

    private void populatePageFrameRecord(PageFrame frame) {
        pageFrameMemory.of(frame);
        pageFrameRecord.init(pageFrameMemory);
        pageFrameRecord.setRowIndex(0);
    }

    private void resetBuffers() {
        for (int i = 0, n = dataBuffers.size(); i < n; i++) {
            final MemoryCARWImpl dataBuf = dataBuffers.getQuick(i);
            final MemoryCARWImpl auxBuf = auxBuffers.getQuick(i);
            final boolean hasOffsetAux = hasOffsetAux(bufferTypes.getQuick(i));
            if (dataBuf.getAppendOffset() > 0 || (auxBuf != null && auxBuf.getAppendOffset() > (hasOffsetAux ? Long.BYTES : 0))) {
                // Pin the buffer (Rust still references it via pending_partitions)
                // and allocate a fresh one for the next frame.
                pinnedDataBuffers.add(dataBuf);
                pinnedAuxBuffers.add(auxBuf);
                dataBuffers.setQuick(i, obtainBuffer());
                if (auxBuf != null) {
                    auxBuffers.setQuick(i, obtainBuffer());
                }
            } else {
                // First call or empty buffer: truncate in place.
                dataBuf.truncate();
                if (auxBuf != null) {
                    auxBuf.truncate();
                }
            }
            // Write the zero offset of the first value in a STRING or BINARY data column.
            // The appenders then append the offset of the first available byte after each
            // written value (start offset of the next, yet unwritten value).
            if (hasOffsetAux) {
                auxBuffers.getQuick(i).putLong(0);
            }
        }
    }

    private void writeColumnValue(Record record, int col, int columnType, MemoryCARWImpl dataBuf, MemoryCARWImpl auxBuf) {
        switch (ColumnType.tagOf(columnType)) {
            case ColumnType.BOOLEAN -> dataBuf.putBool(record.getBool(col));
            case ColumnType.BYTE -> dataBuf.putByte(record.getByte(col));
            case ColumnType.SHORT -> dataBuf.putShort(record.getShort(col));
            case ColumnType.CHAR -> dataBuf.putChar(record.getChar(col));
            case ColumnType.INT -> dataBuf.putInt(record.getInt(col));
            case ColumnType.LONG -> dataBuf.putLong(record.getLong(col));
            case ColumnType.DATE -> dataBuf.putLong(record.getDate(col));
            case ColumnType.TIMESTAMP -> dataBuf.putLong(record.getTimestamp(col));
            case ColumnType.FLOAT -> dataBuf.putFloat(record.getFloat(col));
            case ColumnType.DOUBLE -> dataBuf.putDouble(record.getDouble(col));
            case ColumnType.STRING -> StringTypeDriver.appendValue(auxBuf, dataBuf, record.getStrA(col));
            case ColumnType.VARCHAR, ColumnType.VARCHAR_SLICE ->
                    VarcharTypeDriver.appendValue(auxBuf, dataBuf, record.getVarcharA(col));
            case ColumnType.SYMBOL -> {
                // A SYMBOL column that the export does not keep is written as STRING
                CharSequence sym = record.getSymA(col);
                StringTypeDriver.appendValue(auxBuf, dataBuf, sym);
            }
            case ColumnType.LONG256 -> {
                Long256 val = record.getLong256A(col);
                dataBuf.putLong256(val);
            }
            case ColumnType.LONG128, ColumnType.UUID ->
                    dataBuf.putLong128(record.getLong128Lo(col), record.getLong128Hi(col));
            case ColumnType.IPv4 -> dataBuf.putInt(record.getIPv4(col));
            case ColumnType.GEOBYTE -> dataBuf.putByte(record.getGeoByte(col));
            case ColumnType.GEOSHORT -> dataBuf.putShort(record.getGeoShort(col));
            case ColumnType.GEOINT -> dataBuf.putInt(record.getGeoInt(col));
            case ColumnType.GEOLONG -> dataBuf.putLong(record.getGeoLong(col));
            case ColumnType.DECIMAL8 -> dataBuf.putByte(record.getDecimal8(col));
            case ColumnType.DECIMAL16 -> dataBuf.putShort(record.getDecimal16(col));
            case ColumnType.DECIMAL32 -> dataBuf.putInt(record.getDecimal32(col));
            case ColumnType.DECIMAL64 -> dataBuf.putLong(record.getDecimal64(col));
            case ColumnType.DECIMAL128 -> {
                record.getDecimal128(col, decimal128A);
                dataBuf.putDecimal128(decimal128A.getHigh(), decimal128A.getLow());
            }
            case ColumnType.DECIMAL256 -> {
                record.getDecimal256(col, decimal256A);
                dataBuf.putDecimal256(decimal256A.getHh(), decimal256A.getHl(), decimal256A.getLh(), decimal256A.getLl());
            }
            case ColumnType.INTERVAL -> {
                Interval iv = record.getInterval(col);
                dataBuf.putLong(iv.getLo());
                dataBuf.putLong(iv.getHi());
            }
            case ColumnType.ARRAY -> ArrayTypeDriver.appendValue(auxBuf, dataBuf, record.getArray(col, columnType));
            case ColumnType.BINARY -> auxBuf.putLong(dataBuf.putBin(record.getBin(col)));
            default ->
                    throw new UnsupportedOperationException("unsupported column type: " + ColumnType.nameOf(columnType));
        }
    }

    private void writeComputedValue(Function func, Record record, int outputType, MemoryCARWImpl dataBuf, MemoryCARWImpl auxBuf) {
        switch (ColumnType.tagOf(outputType)) {
            case ColumnType.BOOLEAN -> dataBuf.putBool(func.getBool(record));
            case ColumnType.BYTE -> dataBuf.putByte(func.getByte(record));
            case ColumnType.SHORT -> dataBuf.putShort(func.getShort(record));
            case ColumnType.CHAR -> dataBuf.putChar(func.getChar(record));
            case ColumnType.INT -> dataBuf.putInt(func.getInt(record));
            case ColumnType.LONG -> dataBuf.putLong(func.getLong(record));
            case ColumnType.DATE -> dataBuf.putLong(func.getDate(record));
            case ColumnType.TIMESTAMP -> dataBuf.putLong(func.getTimestamp(record));
            case ColumnType.FLOAT -> dataBuf.putFloat(func.getFloat(record));
            case ColumnType.DOUBLE -> dataBuf.putDouble(func.getDouble(record));
            case ColumnType.STRING -> StringTypeDriver.appendValue(auxBuf, dataBuf, func.getStrA(record));
            case ColumnType.VARCHAR -> VarcharTypeDriver.appendValue(auxBuf, dataBuf, func.getVarcharA(record));
            case ColumnType.LONG256 -> {
                Long256 val = func.getLong256A(record);
                dataBuf.putLong256(val);
            }
            case ColumnType.LONG128, ColumnType.UUID ->
                    dataBuf.putLong128(func.getLong128Lo(record), func.getLong128Hi(record));
            case ColumnType.IPv4 -> dataBuf.putInt(func.getIPv4(record));
            case ColumnType.GEOBYTE -> dataBuf.putByte(func.getGeoByte(record));
            case ColumnType.GEOSHORT -> dataBuf.putShort(func.getGeoShort(record));
            case ColumnType.GEOINT -> dataBuf.putInt(func.getGeoInt(record));
            case ColumnType.GEOLONG -> dataBuf.putLong(func.getGeoLong(record));
            case ColumnType.DECIMAL8 -> dataBuf.putByte(func.getDecimal8(record));
            case ColumnType.DECIMAL16 -> dataBuf.putShort(func.getDecimal16(record));
            case ColumnType.DECIMAL32 -> dataBuf.putInt(func.getDecimal32(record));
            case ColumnType.DECIMAL64 -> dataBuf.putLong(func.getDecimal64(record));
            case ColumnType.DECIMAL128 -> {
                func.getDecimal128(record, decimal128A);
                dataBuf.putDecimal128(decimal128A.getHigh(), decimal128A.getLow());
            }
            case ColumnType.DECIMAL256 -> {
                func.getDecimal256(record, decimal256A);
                dataBuf.putDecimal256(decimal256A.getHh(), decimal256A.getHl(), decimal256A.getLh(), decimal256A.getLl());
            }
            case ColumnType.INTERVAL -> {
                Interval iv = func.getInterval(record);
                dataBuf.putLong(iv.getLo());
                dataBuf.putLong(iv.getHi());
            }
            case ColumnType.ARRAY -> ArrayTypeDriver.appendValue(auxBuf, dataBuf, func.getArray(record));
            // determineExportMode() routes queries with computed BINARY columns to
            // TEMP_TABLE mode, so this method never encounters BINARY.
            default ->
                    throw new UnsupportedOperationException("unsupported column type: " + ColumnType.nameOf(outputType));
        }
    }

    /**
     * Routes symbol table lookups: virtual columns → null, base columns → page frame cursor.
     */
    private static class HybridSymbolTableSource implements SymbolTableSource {
        private PageFrameCursor pageFrameCursor;
        private int virtualColumnReservedSlots;

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            if (columnIndex < virtualColumnReservedSlots) {
                return null;
            }
            return pageFrameCursor.getSymbolTable(columnIndex - virtualColumnReservedSlots);
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            if (columnIndex < virtualColumnReservedSlots) {
                return null;
            }
            return pageFrameCursor.newSymbolTable(columnIndex - virtualColumnReservedSlots);
        }

        void of(PageFrameCursor pageFrameCursor, int virtualColumnReservedSlots) {
            this.pageFrameCursor = pageFrameCursor;
            this.virtualColumnReservedSlots = virtualColumnReservedSlots;
        }
    }

}
