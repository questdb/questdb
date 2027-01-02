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
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.RetainedRows;
import io.questdb.griffin.batch.RowRetention;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypeDriver;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.read.FileReadQueue;
import io.questdb.cairo.read.FileWindow;
import io.questdb.cairo.read.IoFdCache;
import io.questdb.cairo.read.IoParquetFile;
import io.questdb.cairo.read.IoPartition;
import io.questdb.cairo.read.IoTableReader;
import io.questdb.cairo.read.ParquetFile;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.ParquetColumnResolver;
import io.questdb.cairo.sql.PartitionFrameSource;
import io.questdb.cairo.sql.PartitionFrameState;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.table.ParquetFooterCache;
import io.questdb.griffin.engine.table.TablePageFrameCursor;
import io.questdb.griffin.engine.table.parquet.ParquetDecodeProgress;
import io.questdb.griffin.engine.table.parquet.ParquetFileDecoder;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.IntObjHashMap;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.CopyOnWriteArrayList;

/**
 * The rows of an {@link IoTableScan} that one consumer keeps by locator, the partition of a row and its row there: the
 * consumer keeps the locator of each row and a copy of its narrow columns, and the fetches read its wide columns back
 * from the files of the execution's snapshot as the consumer publishes the row, see {@link IoRowFetch}.
 * <p>
 * Which columns the rows locate is decided as the scan opens, for its execution, see {@link #bind}: a column of
 * variable size whose values take {@link #LOCATED_MIN_WIDTH} bytes a row or more in the files of the snapshot, or every
 * column of a consumer that keeps no copy, see {@link #isLocated}. The scan neither reads nor opens a located column
 * that the consumer does not read to choose and order its rows, see {@link #getReadColumns()}. Of a table with Parquet
 * partitions the rows locate only the columns that the scan does not read then: a value of any other costs its read-back a
 * page to read and decode, and a copy nothing but its bytes.
 * <p>
 * The read-back opens the partitions of the rows on a reader of its own, which opens the files of the located columns
 * alone and binds each partition to the snapshot as the claims of the scan's drivers do, one thread at a time, see
 * {@link IoTableScan#acquireRetained}. Its opens and reads run on the scan's queue, and the scan releases the rows
 * before it lets go of the queue and the snapshot.
 */
final class IoRetainedRows implements RetainedRows {
    /**
     * The bytes from which a consumer keeps a value by locator rather than copy it: the width of a column of fixed size,
     * or the bytes the values of a column of variable size take in its data file, a row on average. A value read back
     * in no order costs a read of its own, an aligned block past the page cache and a call through it, and a copy of a
     * narrower one costs less than that block: every type of fixed size is narrower, and the inlined values of a short
     * VARCHAR take no data at all.
     */
    static final int LOCATED_MIN_WIDTH = 64;
    /**
     * Width threshold for full scattered sorts ({@link RowRetention.Publishing#SORTED}) when memory allows: copying
     * moderate-width var-size values sequentially during the scan avoids millions of random page-aligned read-back I/Os
     * across the sorted output. Falls back to {@link #LOCATED_MIN_WIDTH} when copying would exceed a quarter of the
     * available memory budget.
     */
    static final int SORTED_LOCATED_MIN_WIDTH = 4_096;
    // the partitions the measure of the width of a column samples, spread over the snapshot
    private static final int WIDTH_SAMPLES = 4;
    // per published column, 1 where a consumer may keep it by locator: a column of variable size or of
    // LOCATED_MIN_WIDTH bytes or more, or any column of a consumer that publishes in scan order
    private final IntList candidates = new IntList();
    // per published column, the scan column it reads
    private final IntList columns = new IntList();
    private final CairoConfiguration configuration;
    private final String dbRoot;
    private final PartitionFrameSource deltaSource = new PartitionFrameSource();
    private final @Nullable IntHashSet earlyColumns;
    // an open or a read wakes them on another thread, also while the consumer takes one more
    private final CopyOnWriteArrayList<IoRowFetch> fetches = new CopyOnWriteArrayList<>();
    private final FilesFacade ff;
    // every published column is unconditionally located: the consumer keeps no copy and locates every column whatever its width
    private final boolean isEveryColumnLocated;
    private final RowRetention.Publishing publishing;
    // per published column, the column of the read-back's reader it reads in the bound execution, -1 where the consumer
    // copies it; empty before the first bind
    private final IntList locatedColumns = new IntList();
    // the located columns in Parquet files, and their types, which the row groups of the fetches map
    private final ColumnMapping locatedMapping = new ColumnMapping();
    // per column of the read-back's reader, its scan column and its table column
    private final IntList locatedScanColumns = new IntList();
    private final IntList locatedTableColumns = new IntList();
    private final IntList locatedTypes = new IntList();
    private final RecordMetadata metadata;
    private final Path path = new Path();
    // the scan columns the scan reads as it serves its rows in the bound execution: all but the skipped ones
    private final IntHashSet readColumns = new IntHashSet();
    private final IoTableReader reader;
    // reads the metadata of the Parquet partitions that the bind samples
    private final ParquetFile sampledFile;
    private final IoTableScan scan;
    // the scan columns the scan reads not as it serves its rows in the bound execution: located columns that are not early
    private final IntHashSet skippedColumns = new IntHashSet();
    // per scan column, the bytes its values take of its data file a row in the bound execution, measured where the
    // width of a column of variable size decides whether to locate it, see #measureValueBytes; -1 where unmeasured
    private final LongList valueBytes = new LongList();
    // per scan column, the rows whose values valueBytes measures
    private final LongList valueRows = new LongList();
    // the open execution of the consumer, or null
    private @Nullable SqlExecutionContext context;
    private boolean isBound;
    // see #revisit, 0 for an execution that does not
    private long maxCachedBytes;
    // the bytes a row of the columns the scan reads takes in the bound execution, see getReadRowBytes()
    private long readRowBytes = -1;
    // scratch buffer for file-identity stat calls when sampling Parquet partitions through IoFdCache
    private long statBuf;

    /**
     * The rows of {@code scan} whose published columns read the scan columns {@code columns}, every column of the scan
     * when null; see {@link RowRetention#retainRows} for {@code earlyColumns} and {@code isScanOrder}.
     */
    IoRetainedRows(IoTableScan scan, CairoConfiguration configuration, @Nullable IntList columns, @Nullable IntHashSet earlyColumns, RowRetention.Publishing publishing) {
        this.scan = scan;
        this.earlyColumns = earlyColumns;
        this.metadata = scan.getMetadata();
        this.ff = configuration.getFilesFacade();
        this.dbRoot = configuration.getDbRoot();
        this.configuration = configuration;
        this.publishing = publishing;
        final boolean isScanOrder = publishing == RowRetention.Publishing.SCAN_ORDER;
        this.sampledFile = new ParquetFile(ff);
        boolean isEveryColumnLocated = true;
        for (int i = 0, n = columns != null ? columns.size() : metadata.getColumnCount(); i < n; i++) {
            final int scanColumn = columns != null ? columns.getQuick(i) : i;
            this.columns.add(scanColumn);
            if (scanColumn < 0) {
                candidates.add(0);
                isEveryColumnLocated = false;
                continue;
            }
            final int type = metadata.getColumnType(scanColumn);
            final boolean isVarSize = ColumnType.isVarSize(type);
            final boolean isUnconditionallyLocated = isScanOrder || (!isVarSize && ColumnType.sizeOf(type) >= LOCATED_MIN_WIDTH);
            final boolean isCandidate = isUnconditionallyLocated || isVarSize;
            candidates.add(isCandidate ? 1 : 0);
            isEveryColumnLocated &= isUnconditionallyLocated;
        }
        this.isEveryColumnLocated = isEveryColumnLocated;
        this.reader = new IoTableReader(configuration, this::wakeFetches);
        this.reader.setBindLock(scan.getBindLock());
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        for (int i = 0, n = fetches.size(); i < n; i++) {
            failure = Misc.freeBestEffort(failure, fetches.get(i));
        }
        fetches.clear();
        failure = Misc.freeBestEffort(failure, reader);
        if (statBuf != 0) {
            statBuf = Unsafe.free(statBuf, ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_TABLE_READER);
        }
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, path));
    }

    @Override
    public @Nullable IntHashSet getEarlyColumns() {
        return earlyColumns;
    }

    /**
     * Whether the bound execution keeps published column {@code column} by locator, see {@link #bind}; before the scan
     * first opens, whether an execution may.
     */
    @Override
    public boolean isLocated(int column) {
        return locatedColumns.size() > 0 ? locatedColumns.getQuick(column) >= 0 : candidates.getQuick(column) != 0;
    }

    /**
     * A row read again reads its located columns from the files again.
     */
    @Override
    public boolean isRepublishCheap() {
        return false;
    }

    @Override
    public RowFetch newFetch(boolean isAppending, @Nullable ExecutionMemory memory) {
        final IoRowFetch fetch = new IoRowFetch(configuration, this, isAppending, memory);
        fetches.add(fetch);
        if (context != null) {
            fetch.open(context);
            shareCachedBytes();
        }
        return fetch;
    }

    @Override
    public void open(SqlExecutionContext executionContext) {
        context = executionContext;
        maxCachedBytes = 0;
        for (int i = 0, n = fetches.size(); i < n; i++) {
            fetches.get(i).open(executionContext);
        }
    }

    long getReadBytes() {
        long bytes = 0;
        for (int i = 0, n = fetches.size(); i < n; i++) {
            bytes += fetches.get(i).getReadBytes();
        }
        return bytes;
    }

    /**
     * Releases the consumer's execution: what each fetch holds, and the snapshot of the read-back's reader, whose
     * partitions the fetches released, but for those the reads in flight of a window released early hold.
     */
    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        if (!isBound) {
            return failure;
        }
        isBound = false;
        context = null;
        for (int i = 0, n = fetches.size(); i < n; i++) {
            failure = fetches.get(i).release(failure);
        }
        try {
            reader.clear();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        return failure;
    }

    /**
     * The fetches keep the partitions they read most recently open, whatever the order of the rows, and the row groups of
     * Parquet ones up to {@code maxCachedBytes}, see {@link IoRowFetch}.
     */
    @Override
    public void revisit(long maxCachedBytes) {
        this.maxCachedBytes = maxCachedBytes;
        shareCachedBytes();
    }

    /**
     * Takes a reference to partition {@code partitionIndex} of the read-back's reader, which starts to open the files
     * of the located columns, see {@link IoTableScan#acquireRetained}.
     */
    IoPartition acquirePartition(int partitionIndex) {
        return scan.acquireRetained(reader, partitionIndex);
    }

    /**
     * Decides which columns the execution of the scan over the snapshot of {@code tableReader} locates, see
     * {@link #isLocated}, and which the scan then reads, see {@link #getReadColumns()}, and binds the read-back's
     * reader to the snapshot. A column of variable size is located when its values take {@link #LOCATED_MIN_WIDTH}
     * bytes or more of its data file a row, which a few partitions spread over the snapshot tell by the sizes of their
     * files, unless every column is located. The scan calls it as it opens, before its drivers read.
     */
    void bind(TableReader tableReader, @Nullable SqlExecutionContext executionContext) {
        final boolean isScanOrder = publishing == RowRetention.Publishing.SCAN_ORDER;
        final boolean isLocating = earlyColumns != null || isScanOrder || !tableReader.hasParquetPartitions();
        locatedColumns.clear();
        locatedScanColumns.clear();
        locatedTableColumns.clear();
        skippedColumns.clear();
        valueBytes.setAll(metadata.getColumnCount(), -1);
        final IntList tableColumns = scan.getColumnIndexes();
        if (!isLocating || !isEveryColumnLocated) {
            measureValueBytes(tableReader, isLocating);
        }
        final int locatedMinWidth = resolveLocatedMinWidth(tableReader, executionContext, isLocating);
        for (int i = 0, n = columns.size(); i < n; i++) {
            final int scanColumn = columns.getQuick(i);
            if (scanColumn < 0) {
                locatedColumns.add(-1);
                continue;
            }
            int readerColumn = locatedScanColumns.indexOf(scanColumn, 0, locatedScanColumns.size());
            final long bytes = valueBytes.getQuick(scanColumn);
            if (readerColumn < 0 && isLocating && candidates.getQuick(i) != 0 && (bytes < 0 || bytes >= locatedMinWidth)) {
                readerColumn = locatedScanColumns.size();
                locatedScanColumns.add(scanColumn);
                locatedTableColumns.add(tableColumns.getQuick(scanColumn));
                if (earlyColumns != null && !earlyColumns.contains(scanColumn)) {
                    skippedColumns.add(scanColumn);
                }
            }
            locatedColumns.add(readerColumn);
        }
        readColumns.clear();
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (!skippedColumns.contains(i)) {
                readColumns.add(i);
            }
        }
        readRowBytes = measureReadRowBytes();
        if (locatedTableColumns.size() > 0) {
            reader.of(tableReader, locatedTableColumns, false, scan.isDirectIo(), scan.getQueue());
            TablePageFrameCursor.buildColumnMapping(locatedMapping, locatedTableColumns, tableReader.getMetadata());
            locatedTypes.clear();
            for (int i = 0, n = locatedScanColumns.size(); i < n; i++) {
                locatedTypes.add(metadata.getColumnType(locatedScanColumns.getQuick(i)));
            }
        }
        isBound = true;
    }

    int getColumnCount() {
        return columns.size();
    }

    int getColumnType(int column) {
        return metadata.getColumnType(columns.getQuick(column));
    }

    ColumnMapping getLocatedMapping() {
        return locatedMapping;
    }

    /**
     * The column of the read-back's reader that published column {@code column} reads, -1 where the consumer copies it.
     */
    int getLocatedColumn(int column) {
        return locatedColumns.getQuick(column);
    }

    /**
     * The scan columns that the scan reads as it serves its rows in the bound execution: every one but the located
     * columns that the consumer does not read to choose and order its rows, see {@link #getEarlyColumns()}, which only a
     * read-back reads.
     */
    IntHashSet getReadColumns() {
        return readColumns;
    }

    /**
     * The bytes a row of the columns the scan reads in the bound execution takes on average, see
     * {@link #getReadColumns()}: the width of a column of fixed size, and the aux entry and the bytes the values take
     * of a column of variable size, see {@link #bind}; -1 when the bind measured no width of such a column the scan
     * reads.
     */
    long getReadRowBytes() {
        return readRowBytes;
    }

    IoTableReader getReader() {
        return reader;
    }

    IoTableScan getScan() {
        return scan;
    }

    /**
     * The symbol table of published column {@code column}, the one of the snapshot's reader, or null for a column that
     * is no symbol.
     */
    @Nullable SymbolTable getSymbolTable(int column) {
        final int scanColumn = columns.getQuick(column);
        return ColumnType.isSymbol(metadata.getColumnType(scanColumn)) ? scan.getSymbolTable(scanColumn) : null;
    }

    /**
     * Whether the bound execution keeps a column by locator, which the rows the scan serves then carry row ids for.
     */
    boolean hasLocatedColumns() {
        return isBound && locatedTableColumns.size() > 0;
    }

    /**
     * Whether the scan reads every column as it serves its rows in the bound execution, see {@link #getReadColumns()}.
     */
    boolean isReadingEveryColumn() {
        return skippedColumns.size() == 0;
    }

    /**
     * A reader of the located columns in the row groups of Parquet partitions.
     */
    RowGroupReader newRowGroupReader() {
        return new RowGroupReader(configuration, metadata, locatedMapping, locatedTypes);
    }

    /**
     * Makes a storage hold the located columns of row group {@code rowGroup} of {@code partition}, which {@code resolver}
     * maps, see {@link IoTableScan#openRowGroup}.
     */
    ChunkStorage openRowGroup(FileWindow.Listener listener, IoPartition partition, int rowGroup, ParquetColumnResolver resolver) {
        return scan.openRowGroup(reader, listener, partition, rowGroup, resolver, null, -1);
    }

    private void addMeasured(int scanColumn, long bytes, long rows) {
        valueBytes.setQuick(scanColumn, valueBytes.getQuick(scanColumn) + bytes);
        valueRows.setQuick(scanColumn, valueRows.getQuick(scanColumn) + rows);
    }

    /**
     * The bytes a row of scan column {@code scanColumn} takes, by locator when {@code isLocated}: its width, for a
     * column of fixed size; the entry of its aux file, and the bytes its values take where it is not located, for one
     * of variable size, -1 where the bind measured no width of it.
     */
    private long columnBytes(int scanColumn, boolean isLocated) {
        final int type = metadata.getColumnType(scanColumn);
        if (!ColumnType.isVarSize(type)) {
            return Math.max(0, ColumnType.sizeOf(type));
        }
        final long auxBytes = ColumnType.getDriver(type).auxRowsToBytes(1);
        if (isLocated) {
            return auxBytes;
        }
        final long bytes = valueBytes.getQuick(scanColumn);
        return bytes < 0 ? -1 : auxBytes + bytes;
    }

    private static long freeBytes(@Nullable MemoryTracker tracker) {
        final long limit = Unsafe.getRssMemLimit();
        final long free = limit > 0 ? Math.max(limit - Unsafe.getRssMemUsed(), 0) : Long.MAX_VALUE;
        return tracker != null ? Math.min(Math.max(tracker.getAvailableBytes(), 0), free) : free;
    }

    private int resolveLocatedMinWidth(TableReader tableReader, @Nullable SqlExecutionContext executionContext, boolean isLocating) {
        if (publishing != RowRetention.Publishing.SORTED || !isLocating || isEveryColumnLocated) {
            return LOCATED_MIN_WIDTH;
        }
        long extraRowBytes = 0;
        for (int scanColumn = 0, n = metadata.getColumnCount(); scanColumn < n; scanColumn++) {
            final long bytes = valueBytes.getQuick(scanColumn);
            if (bytes >= LOCATED_MIN_WIDTH && bytes < SORTED_LOCATED_MIN_WIDTH) {
                extraRowBytes += bytes + 16L;
            }
        }
        if (extraRowBytes == 0) {
            return SORTED_LOCATED_MIN_WIDTH;
        }
        final long free = freeBytes(executionContext != null ? executionContext.getMemoryTracker() : null);
        if (free == Long.MAX_VALUE) {
            return SORTED_LOCATED_MIN_WIDTH;
        }
        final long rows = tableReader.size();
        return rows <= 0 || rows <= (free / 4) / extraRowBytes ? SORTED_LOCATED_MIN_WIDTH : LOCATED_MIN_WIDTH;
    }

    /**
     * The bytes a row of the columns the scan reads in the bound execution takes, see {@link #getReadRowBytes()}.
     */
    private long measureReadRowBytes() {
        long bytes = 0;
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (readColumns.contains(i)) {
                final long columnBytes = columnBytes(i, false);
                if (columnBytes < 0) {
                    return -1;
                }
                bytes += columnBytes;
            }
        }
        return bytes;
    }

    /**
     * Measures the bytes the values of each candidate column of variable size take in its files, a row on average, into
     * {@link #valueBytes}, from up to {@link #WIDTH_SAMPLES} partitions spread over the snapshot of {@code tableReader}: 0
     * for a column without data, such as the inlined values of a short VARCHAR. The rows before the top of a column do not
     * count.
     */
    private void measureValueBytes(TableReader tableReader, boolean isLocating) {
        valueRows.setAll(metadata.getColumnCount(), 0);
        for (int i = 0, n = columns.size(); i < n; i++) {
            final int scanColumn = columns.getQuick(i);
            if (scanColumn >= 0 && candidates.getQuick(i) != 0 && ColumnType.isVarSize(metadata.getColumnType(scanColumn))) {
                valueBytes.setQuick(scanColumn, 0);
            }
        }
        boolean hasUnsampledDelta = false;
        final int partitions = tableReader.getPartitionCount();
        final int samples = Math.min(partitions, WIDTH_SAMPLES);
        for (int i = 0; i < samples; i++) {
            final int partitionIndex = samples == 1 ? 0 : (int) ((long) i * (partitions - 1) / (samples - 1));
            if (tableReader.getTxFile().getPartitionHasDelta(partitionIndex)
                    || tableReader.getTxFile().isPartitionDeltaActive(partitionIndex)) {
                final long state;
                final long baseRows;
                final int kind;
                final long nameTxn;
                final int metadataSlot;
                final long pqFileSize;
                synchronized (scan.getBindLock()) {
                    state = tableReader.getOrOpenPartitionFrameState(partitionIndex);
                    if (state != 0) {
                        baseRows = PartitionFrameState.getBasePartitionRowCount(state);
                        tableReader.readPartitionFrameSource(state, deltaSource);
                        kind = deltaSource.getKind();
                        nameTxn = deltaSource.getPartitionNameTxn();
                        metadataSlot = deltaSource.getMetadataSlot();
                        pqFileSize = kind == PartitionFrameSource.PARQUET ? PartitionFrameState.getParquetFileSize(state) : 0;
                    } else {
                        baseRows = 0;
                        kind = 0;
                        nameTxn = 0;
                        metadataSlot = 0;
                        pqFileSize = 0;
                    }
                }
                if (state != 0) {
                    if (baseRows <= 0 || kind == PartitionFrameSource.REMOTE_PARQUET) {
                        hasUnsampledDelta = true;
                        continue;
                    }
                    path.of(dbRoot).concat(tableReader.getTableToken().getDirName());
                    TableUtils.setPathForNativePartition(path, tableReader.getMetadata().getTimestampType(), tableReader.getPartitionedBy(),
                            tableReader.getPartitionTimestampByIndex(partitionIndex), nameTxn);
                    if (kind == PartitionFrameSource.PARQUET) {
                        sampleParquetFile(tableReader, partitionIndex, pqFileSize, metadataSlot, true);
                    } else {
                        sampleColumnFiles(tableReader, partitionIndex, baseRows);
                    }
                    continue;
                }
            }
            final long rowCount = tableReader.getPartitionRowCountFromMetadata(partitionIndex);
            if (rowCount > 0) {
                path.of(dbRoot).concat(tableReader.getTableToken().getDirName());
                TableUtils.setPathForNativePartition(path, tableReader.getMetadata().getTimestampType(), tableReader.getPartitionedBy(),
                        tableReader.getPartitionTimestampByIndex(partitionIndex), tableReader.getTxFile().getPartitionNameTxn(partitionIndex));
                if (tableReader.getTxFile().isPartitionParquet(partitionIndex)) {
                    sampleParquetFile(tableReader, partitionIndex, tableReader.getTxFile().getPartitionParquetFileSize(partitionIndex), 0, false);
                } else {
                    sampleColumnFiles(tableReader, partitionIndex, tableReader.getFileRowCount(partitionIndex, rowCount));
                }
            }
        }
        for (int i = 0, n = valueRows.size(); i < n; i++) {
            if (valueRows.getQuick(i) > 0) {
                valueBytes.setQuick(i, valueBytes.getQuick(i) / valueRows.getQuick(i));
            } else if (hasUnsampledDelta && isLocating && valueBytes.getQuick(i) == 0) {
                // Delta-only partitions (baseRows == 0) store values in Run files whose width cannot
                // be sampled from base column files; treat candidate var-size columns as unmeasured
                // so bind() locates them via IoDeltaRowFetch.
                valueBytes.setQuick(i, -1);
            }
        }
    }

    /**
     * Adds the values of a native partition, whose directory is {@link #path}, to the measure. The aux entry of the last
     * row of a file tells where the data of its rows ends, as a data file may reserve more.
     */
    private void sampleColumnFiles(TableReader tableReader, int partitionIndex, long fileRowCount) {
        final int partitionPathLen = path.size();
        final long timestamp = tableReader.getPartitionTimestampByIndex(partitionIndex);
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (valueBytes.getQuick(i) < 0) {
                continue;
            }
            final int tableColumn = scan.getColumnIndexes().getQuick(i);
            final long top = tableReader.getColumnFileTop(timestamp, tableColumn, fileRowCount);
            if (top >= fileRowCount) {
                continue;
            }
            final long fd = ff.openRO(TableUtils.iFile(path.trimTo(partitionPathLen), tableReader.getMetadata().getColumnName(tableColumn),
                    tableReader.getColumnFileTxn(timestamp, tableColumn)));
            if (fd < 0) {
                // a partition whose aux file a read could not open tells nothing; the read-back fails on it as the scan would
                continue;
            }
            try {
                final ColumnTypeDriver driver = ColumnType.getDriver(metadata.getColumnType(i));
                addMeasured(i, Math.max(0, driver.getDataVectorSizeAtFromFd(ff, fd, fileRowCount - top - 1)), fileRowCount - top);
            } finally {
                ff.close(fd);
            }
        }
    }

    /**
     * Adds the values of a Parquet partition, whose directory is {@link #path}, to the measure, as wide as the chunks of
     * their column are. A chunk of NULL values alone, as rows before the top of a column are, does not count.
     */
    private void sampleParquetFile(TableReader tableReader, int partitionIndex, long committedSize, int metadataSlot, boolean isDelta) {
        final int partitionPathLen = path.size();
        try {
            final FileReadQueue q = scan.getQueue();
            final IoFdCache rawFdCache = q != null ? q.getFdCache() : null;
            final IoFdCache fdCache = rawFdCache != null && rawFdCache.isEnabled(ff) ? rawFdCache : null;
            if (fdCache != null && statBuf == 0) {
                statBuf = Unsafe.malloc(ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_TABLE_READER);
            }
            try {
                sampledFile.readMetadata(path, committedSize, metadataSlot, fdCache, tableReader.getTableToken().getDirName(), statBuf);
            } catch (CairoException e) {
                if (isDelta) {
                    throw e;
                }
                throw IoTableReader.missingPartitionOrRethrow(
                        ff,
                        path,
                        partitionPathLen,
                        tableReader.getTableToken().getTableName(),
                        tableReader.getMetadata().getTimestampType(),
                        tableReader.getPartitionedBy(),
                        tableReader.getPartitionTimestampByIndex(partitionIndex),
                        e
                );
            }
            final ParquetMetaFileReader file = sampledFile.getMetadata();
            final TableReaderMetadata tableMetadata = tableReader.getMetadata();
            for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                if (valueBytes.getQuick(i) < 0) {
                    continue;
                }
                final int tableColumn = scan.getColumnIndexes().getQuick(i);
                int column = file.getColumnIndexById(tableMetadata.getWriterIndex(tableColumn));
                if (column < 0) {
                    column = file.getColumnIndexById(tableMetadata.getOriginalWriterIndex(tableColumn));
                }
                for (int rowGroup = 0, m = column < 0 ? 0 : file.getRowGroupCount(); rowGroup < m; rowGroup++) {
                    final long rows = file.getRowGroupSize(rowGroup);
                    if (!file.hasChunkNullCount(rowGroup, column) || file.getChunkNullCount(rowGroup, column) < rows) {
                        addMeasured(i, file.getChunkSize(rowGroup, column), rows);
                    }
                }
            }
        } finally {
            sampledFile.close();
        }
    }

    private void shareCachedBytes() {
        for (int i = 0, n = fetches.size(); i < n; i++) {
            fetches.get(i).keepRowGroups(maxCachedBytes / n);
        }
    }

    /**
     * Wakes the fetches as an open of the read-back's reader completes, on the thread that ran it.
     */
    private void wakeFetches() {
        for (int i = 0, n = fetches.size(); i < n; i++) {
            fetches.get(i).wake();
        }
    }

    /**
     * Creates a {@link RetainedRows} implementation backed by an explicit-IO {@link IoParquetScan}
     * ({@link io.questdb.cairo.read.ChunkSource}), allowing wide Top-K and sort consumers over
     * {@code read_parquet()} with {@code read_mode(io)} or {@code read_mode(direct_io)} to scan only
     * early key/filter columns and fetch non-early columns only for surviving rows.
     */
    static ParquetFileRetainedRows forParquetScan(
            IoParquetScan scan,
            CairoConfiguration configuration,
            @Nullable IntList columns,
            @Nullable IntHashSet earlyColumns,
            @Nullable IntHashSet decidedEarlyColumns,
            RowRetention.Publishing publishing,
            @Nullable IntHashSet toldColumns
    ) {
        return new ParquetFileRetainedRows(scan, configuration, columns, earlyColumns, decidedEarlyColumns, publishing, toldColumns);
    }

    /**
     * Retained rows for an explicit-IO {@link IoParquetScan}, reading located columns back by row
     * locator ({@code Rows.toRowID(1, fileRow)}) directly from the scan's open {@link IoParquetFile}
     * via pooled {@link ChunkStorage} windows and external-mode {@link ParquetMorselDecoder}s.
     */
    static final class ParquetFileRetainedRows implements RetainedRows {
        private static final long MAX_ROW_GROUP_BYTES = 64L * 1024 * 1024;
        private final IntList candidates = new IntList();
        private final IntList columns = new IntList();
        private final CairoConfiguration configuration;
        private final @Nullable IntHashSet decidedEarlyColumns;
        private final IntHashSet decidedReadColumns = new IntHashSet();
        private final @Nullable IntHashSet earlyColumns;
        private final CopyOnWriteArrayList<ParquetFileRowFetch> fetches = new CopyOnWriteArrayList<>();
        private final IntList locatedColumns = new IntList();
        private final ColumnMapping locatedMapping = new ColumnMapping();
        private final IntList locatedScanColumns = new IntList();
        private final IntList locatedTypes = new IntList();
        private final RecordMetadata metadata;
        private final RowRetention.Publishing publishing;
        private final IntHashSet readColumns = new IntHashSet();
        private final LongList rgRowOffsets = new LongList();
        private final IoParquetScan scan;
        private final IntHashSet skippedColumns = new IntHashSet();
        private final @Nullable IntHashSet toldColumns;
        private @Nullable SqlExecutionContext context;
        private boolean isBound;
        private long maxCachedBytes;

        ParquetFileRetainedRows(
                IoParquetScan scan,
                CairoConfiguration configuration,
                @Nullable IntList columns,
                @Nullable IntHashSet earlyColumns,
                @Nullable IntHashSet decidedEarlyColumns,
                RowRetention.Publishing publishing,
                @Nullable IntHashSet toldColumns
        ) {
            this.scan = scan;
            this.configuration = configuration;
            this.metadata = scan.getMetadata();
            this.earlyColumns = earlyColumns;
            this.decidedEarlyColumns = decidedEarlyColumns;
            this.publishing = publishing;
            this.toldColumns = toldColumns;
            final int colCount = columns != null ? columns.size() : metadata.getColumnCount();
            for (int i = 0; i < colCount; i++) {
                final int scanCol = columns != null ? columns.getQuick(i) : i;
                this.columns.add(scanCol);
                final boolean isTold = toldColumns != null && toldColumns.contains(i);
                final boolean isCandidate;
                if (scanCol < 0 || isTold) {
                    isCandidate = false;
                } else if (publishing == RowRetention.Publishing.ANY_ORDER || publishing == RowRetention.Publishing.SCAN_ORDER) {
                    // Top-K and scan-order consumers keep few rows or read each row group in order;
                    // locating every pass-through non-told column skips decoding unprojected fixed and
                    // var-size columns during the full scan.
                    isCandidate = true;
                } else {
                    // Full SORTED order: locate columns not already read early, or wide variable-size columns.
                    final boolean isSkippedEarly = earlyColumns != null && !earlyColumns.contains(scanCol);
                    final int type = metadata.getColumnType(scanCol);
                    isCandidate = isSkippedEarly || ColumnType.isVarSize(type) || ColumnType.sizeOf(type) >= LOCATED_MIN_WIDTH;
                }
                candidates.add(isCandidate ? 1 : 0);
            }
        }

        @Override
        public void close() {
            Throwable failure = release(null);
            for (int i = 0, n = fetches.size(); i < n; i++) {
                failure = Misc.freeBestEffort(failure, fetches.get(i));
            }
            fetches.clear();
            CairoException.rethrowCleanupFailure(failure);
        }

        @Override
        public @Nullable IntHashSet getEarlyColumns() {
            return earlyColumns;
        }

        @Override
        public boolean isLocated(int column) {
            return locatedColumns.size() > 0 ? locatedColumns.getQuick(column) >= 0 : candidates.getQuick(column) != 0;
        }

        @Override
        public boolean isRepublishCheap() {
            return false;
        }

        @Override
        public RowFetch newFetch(boolean isAppending, @Nullable ExecutionMemory memory) {
            final ParquetFileRowFetch fetch = new ParquetFileRowFetch(this, isAppending, memory);
            fetches.add(fetch);
            if (context != null) {
                fetch.open(context);
                shareCachedBytes();
            }
            return fetch;
        }

        @Override
        public void open(SqlExecutionContext executionContext) {
            context = executionContext;
            maxCachedBytes = 0;
            for (int i = 0, n = fetches.size(); i < n; i++) {
                fetches.get(i).open(executionContext);
            }
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            if (!isBound && context == null) {
                return failure;
            }
            isBound = false;
            context = null;
            for (int i = 0, n = fetches.size(); i < n; i++) {
                failure = fetches.get(i).release(failure);
            }
            return failure;
        }

        @Override
        public void revisit(long maxCachedBytes) {
            this.maxCachedBytes = maxCachedBytes;
            shareCachedBytes();
        }

        void bind(IoParquetFile file, ColumnMapping scanMapping) {
            final ParquetFileDecoder decoder = file.getDecoder();
            final ParquetFileDecoder.Metadata meta = decoder.metadata();
            final int rgCount = meta.getRowGroupCount();
            rgRowOffsets.clear();
            long offset = 0;
            rgRowOffsets.add(0);
            for (int rg = 0; rg < rgCount; rg++) {
                offset += meta.getRowGroupSize(rg);
                rgRowOffsets.add(offset);
            }

            locatedColumns.clear();
            locatedScanColumns.clear();
            locatedMapping.clear();
            locatedTypes.clear();
            skippedColumns.clear();

            for (int i = 0, n = columns.size(); i < n; i++) {
                final int scanCol = columns.getQuick(i);
                if (scanCol < 0 || candidates.getQuick(i) == 0) {
                    locatedColumns.add(-1);
                    continue;
                }
                final boolean isEarly = earlyColumns == null || earlyColumns.contains(scanCol);
                final boolean isDecidedEarly = decidedEarlyColumns == null ? isEarly : decidedEarlyColumns.contains(scanCol);
                if (publishing == RowRetention.Publishing.SORTED && isDecidedEarly) {
                    final int type = metadata.getColumnType(scanCol);
                    if (ColumnType.isVarSize(type) && !isVarColWide(decoder, scanMapping.getColumnIndex(scanCol), rgCount, offset)) {
                        locatedColumns.add(-1);
                        continue;
                    }
                }
                int locatedIdx = locatedScanColumns.indexOf(scanCol, 0, locatedScanColumns.size());
                if (locatedIdx < 0) {
                    locatedIdx = locatedScanColumns.size();
                    locatedScanColumns.add(scanCol);
                    final int pqCol = scanMapping.getColumnIndex(scanCol);
                    locatedMapping.addColumn(pqCol, pqCol, pqCol);
                    locatedTypes.add(metadata.getColumnType(scanCol));
                    if (!isEarly) {
                        skippedColumns.add(scanCol);
                    }
                }
                locatedColumns.add(locatedIdx);
            }

            readColumns.clear();
            for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                if (!skippedColumns.contains(i)) {
                    readColumns.add(i);
                }
            }
            decidedReadColumns.clear();
            if (decidedEarlyColumns != null) {
                for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                    if (readColumns.contains(i) && decidedEarlyColumns.contains(i)) {
                        decidedReadColumns.add(i);
                    }
                }
                // A published column that is not located is copied from the scan, so the scan must read it
                // even when a dictionary filter decides the filter predicate on it.
                for (int i = 0, n = columns.size(); i < n; i++) {
                    final int scanCol = columns.getQuick(i);
                    if (scanCol >= 0 && locatedColumns.getQuick(i) < 0
                            && !(toldColumns != null && toldColumns.contains(i))
                            && readColumns.contains(scanCol)) {
                        decidedReadColumns.add(scanCol);
                    }
                }
            }
            isBound = true;
        }

        @Nullable IntHashSet getDecidedReadColumns() {
            if (decidedEarlyColumns == null) {
                return isReadingEveryColumn() ? null : readColumns;
            }
            return decidedReadColumns;
        }

        long getReadBytes() {
            long bytes = 0;
            for (int i = 0, n = fetches.size(); i < n; i++) {
                bytes += fetches.get(i).getReadBytes();
            }
            return bytes;
        }

        IntHashSet getReadColumns() {
            return readColumns;
        }

        boolean hasLocatedColumns() {
            return isBound && locatedScanColumns.size() > 0;
        }

        boolean isReadingEveryColumn() {
            return skippedColumns.size() == 0;
        }

        int findRowGroup(long fileRow) {
            final int rgCount = rgRowOffsets.size() - 1;
            int lo = 0;
            int hi = rgCount - 1;
            while (lo <= hi) {
                final int mid = (lo + hi) >>> 1;
                final long start = rgRowOffsets.getQuick(mid);
                final long end = rgRowOffsets.getQuick(mid + 1);
                if (fileRow < start) {
                    hi = mid - 1;
                } else if (fileRow >= end) {
                    lo = mid + 1;
                } else {
                    return mid;
                }
            }
            throw CairoException.critical(0).put("row locator out of bounds [row=").put(fileRow)
                    .put(", rowCount=").put(rgCount > 0 ? rgRowOffsets.getQuick(rgCount) : 0).put(']');
        }

        private static boolean isVarColWide(ParquetFileDecoder decoder, int pqCol, int rgCount, long totalRows) {
            if (pqCol < 0 || totalRows <= 0) {
                return true;
            }
            long totalChunkBytes = 0;
            for (int rg = 0; rg < rgCount; rg++) {
                totalChunkBytes += decoder.getChunkSize(rg, pqCol);
            }
            return totalChunkBytes / totalRows >= LOCATED_MIN_WIDTH;
        }

        private void shareCachedBytes() {
            final int n = fetches.size();
            if (n == 0) {
                return;
            }
            final long share = maxCachedBytes / n;
            for (int i = 0; i < n; i++) {
                fetches.get(i).keepRowGroups(share);
            }
        }

        private final class ParquetFileRowFetch implements RowFetch, FileWindow.Listener, QuietCloseable {
            private final ColumnView column = new ColumnView();
            private final FetchedRows fetched;
            private final ObjList<FetchedRowGroup> held = new ObjList<>();
            private final IntObjHashMap<FetchedRowGroup> heldByRg = new IntObjHashMap<>();
            private final ObjList<FetchedRowGroup> pending = new ObjList<>();
            private final DirectIntList selectedOfWhole = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
            private final ObjList<FetchedRowGroup> spare = new ObjList<>();
            private final ExplicitReadWait wait = new ExplicitReadWait();
            private @Nullable SqlExecutionContext fetchContext;
            private long endedUses;
            private long heldBytes;
            private long heldFetchBytes;
            private boolean isPending;
            private long maxBytes;
            private @Nullable PlanAnalysis metrics;
            private long readBytes;
            private @Nullable MemoryTracker tracker;
            private long uses;
            private long wholeBytes;

            ParquetFileRowFetch(ParquetFileRetainedRows owner, boolean isAppending, @Nullable ExecutionMemory memory) {
                this.fetched = new FetchedRows(isAppending, memory);
            }

            @Override
            public void add(ColumnView ids, long offset, int from, int count) {
                fetched.add(ids, offset, from, count);
            }

            @Override
            public void close() {
                Throwable failure = releaseResources(null);
                failure = Misc.freeBestEffort(failure, fetched);
                failure = Misc.freeObjListBestEffort(failure, spare);
                spare.clear();
                CairoException.rethrowCleanupFailure(failure);
            }

            @Override
            public void fetch(BatchView output) {
                wait.endPending();
                if (!isPending) {
                    begin();
                    isPending = true;
                }
                while (true) {
                    wait.observe();
                    if (advance()) {
                        break;
                    }
                    wait.await(fetchContext);
                }
                scan.verifyFileUnchanged();
                fetched.setOutput(output);
                gather();
                fetched.end(output);
                if (metrics != null) {
                    metrics.addMetric(PlanAnalysis.Metric.REFETCHED_ROWS, output.getRowCount());
                }
                heldFetchBytes = fetched.getCapacity();
                CairoException.rethrowCleanupFailure(endFetch(null));
            }

            @Override
            public long getHeldBytes() {
                return heldFetchBytes;
            }

            @Override
            public long getListBytes() {
                return FetchedRows.LIST_BYTES;
            }

            @Override
            public long getRowBytes() {
                return 0;
            }

            @Override
            public boolean isPending() {
                return isPending;
            }

            @Override
            public void onReadsComplete(FileWindow window) {
                wait.wake();
            }

            @Override
            public void publish(int c, ColumnView column) {
                fetched.publish(c, column);
            }

            long getReadBytes() {
                long read = readBytes;
                for (int i = 0, n = held.size(); i < n; i++) {
                    final ChunkStorage storage = held.getQuick(i).storage;
                    if (storage != null) {
                        read += storage.window.getReadBytes();
                    }
                }
                return read;
            }

            void keepRowGroups(long bytes) {
                maxBytes = Math.max(bytes, rowGroupBytes());
            }

            void open(SqlExecutionContext executionContext) {
                fetchContext = executionContext;
                metrics = PlanAnalysis.metricsOf(executionContext);
                tracker = executionContext.getMemoryTracker();
                selectedOfWhole.setMemoryTracker(tracker);
                fetched.open(tracker, null, false);
                for (int i = 0, n = columns.size(); i < n; i++) {
                    final int located = locatedColumns.getQuick(i);
                    if (located >= 0) {
                        fetched.addColumn(i, located, metadata.getColumnType(columns.getQuick(i)), null);
                    }
                }
                maxBytes = rowGroupBytes();
                heldFetchBytes = 0;
                readBytes = 0;
            }

            @Nullable Throwable release(@Nullable Throwable failure) {
                failure = releaseResources(failure);
                try {
                    fetched.release();
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
                return failure;
            }

            private boolean advance() {
                boolean isReady = true;
                for (int i = 0, n = pending.size(); i < n; i++) {
                    final FetchedRowGroup rg = pending.getQuick(i);
                    if (rg.isReady) {
                        continue;
                    }
                    makeRoom(rg.isWhole ? rg.expectedBytes - rg.bytes : 0);
                    if (rg.storage == null) {
                        if (!isReady && heldBytes >= maxBytes) {
                            return false;
                        }
                        rg.open(this);
                    }
                    isReady &= rg.advance();
                }
                return isReady;
            }

            private void begin() {
                fetched.begin();
                for (int i = 0, n = fetched.getFrameCount(); i < n; i++) {
                    int place = fetched.getPlaceLo(i);
                    final int placeHi = fetched.getPlaceHi(i);
                    while (place < placeHi) {
                        final int rg = findRowGroup(fetched.getRow(place));
                        final long rgLo = rgRowOffsets.getQuick(rg);
                        final int rgRows = (int) (rgRowOffsets.getQuick(rg + 1) - rgLo);
                        final FetchedRowGroup entry = takeRowGroup(rg, rgLo, rgRows);
                        place += entry.select(place, placeHi);
                    }
                }
            }

            private @Nullable Throwable endFetch(@Nullable Throwable failure) {
                for (int i = 0, n = pending.size(); i < n; i++) {
                    final FetchedRowGroup rg = pending.getQuick(i);
                    if (rg.isReady) {
                        rg.measure();
                    } else {
                        failure = letGo(rg, failure);
                    }
                }
                pending.clear();
                wholeBytes = 0;
                endedUses = uses;
                isPending = false;
                try {
                    makeRoom(0);
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
                return failure;
            }

            private void gather() {
                int place = 0;
                for (int i = 0, n = pending.size(); i < n; i++) {
                    place += pending.getQuick(i).read(place);
                }
            }

            private @Nullable Throwable letGo(FetchedRowGroup released, @Nullable Throwable failure) {
                final FetchedRowGroup last = held.getLast();
                held.setQuick(released.position, last);
                last.position = released.position;
                held.setPos(held.size() - 1);
                heldByRg.remove(released.rowGroup);
                spare.add(released);
                failure = released.closeStorage(failure);
                failure = released.clear(failure);
                heldBytes -= released.bytes;
                released.bytes = 0;
                return failure;
            }

            private void makeRoom(long bytes) {
                while (heldBytes + bytes >= maxBytes && held.size() > 1) {
                    FetchedRowGroup oldest = null;
                    for (int i = 0, n = held.size(); i < n; i++) {
                        final FetchedRowGroup rg = held.getQuick(i);
                        if (rg.lastUse <= endedUses && (oldest == null || rg.lastUse < oldest.lastUse)) {
                            oldest = rg;
                        }
                    }
                    if (oldest == null) {
                        return;
                    }
                    CairoException.rethrowCleanupFailure(letGo(oldest, null));
                }
            }

            private @Nullable Throwable releaseResources(@Nullable Throwable failure) {
                try {
                    wait.closePending();
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
                pending.clear();
                wholeBytes = 0;
                isPending = false;
                for (int i = held.size() - 1; i >= 0; i--) {
                    failure = letGo(held.getQuick(i), failure);
                }
                for (int i = 0, n = spare.size(); i < n; i++) {
                    failure = spare.getQuick(i).release(failure);
                }
                failure = Misc.freeBestEffort(failure, selectedOfWhole);
                fetchContext = null;
                metrics = null;
                tracker = null;
                return failure;
            }

            private long rowGroupBytes() {
                final long limit = tracker != null ? tracker.getEffectiveLimit() : 0;
                return limit > 0 ? Math.min(MAX_ROW_GROUP_BYTES, limit / 4) : MAX_ROW_GROUP_BYTES;
            }

            private FetchedRowGroup takeRowGroup(int rowGroup, long rowLo, int rowCount) {
                FetchedRowGroup taken = heldByRg.get(rowGroup);
                if (taken == null) {
                    final int spareCount = spare.size();
                    if (spareCount == 0) {
                        taken = new FetchedRowGroup();
                    } else {
                        taken = spare.getQuick(spareCount - 1);
                        spare.setPos(spareCount - 1);
                    }
                    taken.of(rowGroup, rowLo, rowCount, tracker);
                    taken.position = held.size();
                    held.add(taken);
                    heldByRg.put(rowGroup, taken);
                } else {
                    taken.returnTo();
                }
                taken.lastUse = ++uses;
                pending.add(taken);
                return taken;
            }

            private final class FetchedRowGroup implements QuietCloseable {
                private final ConvertedColumns conversions = new ConvertedColumns();
                private final ParquetMorselDecoder decoder = new ParquetMorselDecoder(
                        configuration,
                        locatedMapping,
                        locatedTypes,
                        null,
                        true
                );
                private final MorselFrame frame = new MorselFrame(metadata);
                private final ParquetDecodeProgress progress = new ParquetDecodeProgress();
                private final ParquetColumnResolver resolver = new ParquetColumnResolver(configuration);
                private final DirectLongList selected = new DirectLongList(0, MemoryTag.NATIVE_TABLE_READER, true);
                private long bytes;
                private long chunkBytes;
                private long expectedBytes;
                private boolean isReady;
                private boolean isWhole;
                private long lastUse;
                private @Nullable PageFrameMemory memory;
                private int position;
                private int rowCount;
                private int rowGroup;
                private long rowLo;
                private int selectedCount;
                private int serial;
                private @Nullable ChunkStorage storage;

                @Override
                public void close() {
                    Throwable failure = release(null);
                    failure = Misc.freeBestEffort(failure, decoder);
                    failure = Misc.freeBestEffort(failure, progress);
                    failure = Misc.freeBestEffort(failure, conversions);
                    failure = Misc.freeBestEffort(failure, selected);
                    CairoException.rethrowCleanupFailure(failure);
                }

                private boolean advance() {
                    final boolean hasRows = !isWhole;
                    isReady = storage.read(
                            resolver,
                            null,
                            true,
                            0,
                            rowCount,
                            hasRows ? selected.getAddress() : 0,
                            hasRows ? selected.size() : 0,
                            progress
                    );
                    if (isReady) {
                        if (isWhole) {
                            storage.window.resetReferenced();
                            memory = decoder.decode(frame, null, 0, rowCount, progress);
                        } else {
                            memory = decoder.decodePacked(frame, null, true, selected.getAddress(), (int) selected.size(), true, progress);
                        }
                        progress.forget();
                        if (metrics != null) {
                            metrics.addMetric(PlanAnalysis.Metric.FETCH_DECODES, 1);
                        }
                    }
                    measure();
                    if (isReady && (isWhole ? !storage.window.isReferenced() : heldBytes > maxBytes)) {
                        CairoException.rethrowCleanupFailure(closeStorage(null));
                        measure();
                    } else if (isReady && isWhole) {
                        CairoException.rethrowCleanupFailure(storage.detachDecoders(null));
                    }
                    return isReady;
                }

                private @Nullable Throwable clear(@Nullable Throwable failure) {
                    memory = null;
                    selected.close();
                    conversions.close();
                    return release(failure);
                }

                private @Nullable Throwable closeStorage(@Nullable Throwable failure) {
                    final ChunkStorage released = storage;
                    storage = null;
                    progress.forget();
                    if (released == null) {
                        return failure;
                    }
                    released.window.dropQueuedReads();
                    final long read = released.window.getReadBytes();
                    readBytes += read;
                    if (metrics != null) {
                        metrics.addMetric(PlanAnalysis.Metric.REFETCH_BYTES, read);
                        metrics.addMetric(PlanAnalysis.Metric.REFETCH_NEEDED_BYTES, released.window.getNeededBytes());
                    }
                    return released.letGo(failure);
                }

                private void measure() {
                    final long measured = (storage != null ? storage.getCapacity() : 0)
                            + decoder.getCapacity(true)
                            + conversions.getCapacity()
                            + selected.getCapacity() * Long.BYTES;
                    heldBytes += measured - bytes;
                    bytes = measured;
                }

                private void of(int rowGroup, long rowLo, int rowCount, @Nullable MemoryTracker tracker) {
                    this.rowGroup = rowGroup;
                    this.rowLo = rowLo;
                    this.rowCount = rowCount;
                    isReady = false;
                    isWhole = false;
                    selected.setMemoryTracker(tracker);
                    conversions.of(locatedScanColumns.size(), tracker);
                    decoder.setMemoryTracker(tracker);
                    resolver.of(locatedMapping, locatedTypes, null, true);
                }

                private void open(FileWindow.Listener listener) {
                    assert storage == null;
                    storage = scan.openRetainedRowGroup(listener, rowGroup, resolver);
                    progress.begin(false);
                    frame.of(storage.getDecoder(), storage.window.getRowGroup(), rowCount, 0, ++serial);
                    chunkBytes = storage.getCapacity();
                    measure();
                }

                private int read(int place) {
                    final int count = isWhole ? take(place, place + selectedCount) : selectedCount;
                    for (int i = 0, n = fetched.getColumnCount(); i < n; i++) {
                        final int located = fetched.getSourceColumn(i);
                        if (!conversions.publish(memory, isWhole ? rowCount : count, located, fetched.getType(i), column)) {
                            column.ofPage(memory, located, fetched.getType(i), true, null);
                        }
                        if (isWhole) {
                            column.mapIndexed(selectedOfWhole.getAddress());
                        } else {
                            column.mapIdentity(0);
                        }
                        fetched.bind(i, column);
                    }
                    fetched.read(place, count, true);
                    return count;
                }

                private @Nullable Throwable release(@Nullable Throwable failure) {
                    failure = closeStorage(failure);
                    try {
                        decoder.releaseQueryResources();
                    } catch (Throwable th) {
                        failure = Misc.foldCleanupFailure(failure, th);
                    }
                    return Misc.freeBestEffort(failure, resolver);
                }

                private void returnTo() {
                    if (!isWhole) {
                        expectedBytes = chunkBytes + (selected.size() > 0 ? decoder.getRowBytes() * rowCount / selected.size() : 0);
                        isWhole = wholeBytes == 0 || wholeBytes + expectedBytes <= maxBytes;
                        isReady = false;
                        selected.clear();
                        progress.begin(false);
                    }
                    if (isWhole) {
                        wholeBytes += isReady ? bytes : expectedBytes;
                    }
                }

                private int select(int place, int placeHi) {
                    selectedCount = isWhole ? take(place, placeHi) : fetched.take(place, placeHi, rowLo, rowLo + rowCount, selected);
                    return selectedCount;
                }

                private int take(int place, int placeHi) {
                    return fetched.take(place, placeHi, rowLo, rowLo + rowCount, selectedOfWhole);
                }
            }
        }
    }
}
