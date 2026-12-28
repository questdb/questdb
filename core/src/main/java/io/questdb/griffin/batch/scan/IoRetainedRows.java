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

import io.questdb.griffin.batch.ExchangeEvidence;
import io.questdb.griffin.batch.ExecutionMemory;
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
import io.questdb.cairo.read.IoPartition;
import io.questdb.cairo.read.IoTableReader;
import io.questdb.cairo.read.ParquetFile;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.ParquetColumnResolver;
import io.questdb.cairo.sql.PartitionFrameSource;
import io.questdb.cairo.sql.PartitionFrameState;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.TablePageFrameCursor;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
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
    private final boolean isScanOrder;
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
    // the bytes a copy of a row takes in the bound execution, see getCopyRowBytes()
    private long copyRowBytes = -1;
    private boolean isBound;
    // see #revisit, 0 for an execution that does not
    private long maxCachedBytes;
    // the bytes a row of the columns the scan reads takes in the bound execution, see getReadRowBytes()
    private long readRowBytes = -1;

    /**
     * The rows of {@code scan} whose published columns read the scan columns {@code columns}, every column of the scan
     * when null; see {@link RowRetention#retainRows} for {@code earlyColumns} and {@code isScanOrder}.
     */
    IoRetainedRows(IoTableScan scan, CairoConfiguration configuration, @Nullable IntList columns, @Nullable IntHashSet earlyColumns,
                   boolean isScanOrder) {
        this.scan = scan;
        this.earlyColumns = earlyColumns;
        this.metadata = scan.getMetadata();
        this.ff = configuration.getFilesFacade();
        this.dbRoot = configuration.getDbRoot();
        this.configuration = configuration;
        this.isScanOrder = isScanOrder;
        this.sampledFile = new ParquetFile(ff);
        boolean isEveryColumnLocated = true;
        for (int i = 0, n = columns != null ? columns.size() : metadata.getColumnCount(); i < n; i++) {
            final int scanColumn = columns != null ? columns.getQuick(i) : i;
            this.columns.add(scanColumn);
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
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, path));
    }

    /**
     * Known once the scan bound the execution when every column of variable size the consumer copies was measured, see
     * {@link #bind}.
     */
    @Override
    public long getCopyRowBytes() {
        return copyRowBytes;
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

    /**
     * Adds the bytes the fetches read back against the bytes their rows needed, the rows they published and the
     * partitions they opened to {@code sink}.
     */
    @Override
    public void readEvidence(ExchangeEvidence sink) {
        for (int i = 0, n = fetches.size(); i < n; i++) {
            fetches.get(i).readEvidence(sink);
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
    void bind(TableReader tableReader) {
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
        for (int i = 0, n = columns.size(); i < n; i++) {
            final int scanColumn = columns.getQuick(i);
            int readerColumn = locatedScanColumns.indexOf(scanColumn, 0, locatedScanColumns.size());
            final long bytes = valueBytes.getQuick(scanColumn);
            if (readerColumn < 0 && isLocating && candidates.getQuick(i) != 0 && (bytes < 0 || bytes >= LOCATED_MIN_WIDTH)) {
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
        copyRowBytes = 0;
        for (int i = 0, n = columns.size(); i < n; i++) {
            final long columnBytes = columnBytes(columns.getQuick(i), locatedColumns.getQuick(i) >= 0);
            // the bind measured each column of variable size it copies, as the measure decided to copy it
            assert columnBytes >= 0 : "copy of an unmeasured column";
            copyRowBytes += columnBytes;
        }
        if (locatedTableColumns.size() > 0) {
            reader.of(tableReader, locatedTableColumns, false, scan.isDirectIo(), scan.getBoundQueue());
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

    void setQueue(@Nullable FileReadQueue queue) {
        if (locatedTableColumns.size() > 0) {
            reader.setQueue(queue);
        }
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
            if (candidates.getQuick(i) != 0 && ColumnType.isVarSize(metadata.getColumnType(columns.getQuick(i)))) {
                valueBytes.setQuick(columns.getQuick(i), 0);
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
                        sampleParquetFile(tableReader, pqFileSize, metadataSlot);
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
                    sampleParquetFile(tableReader, tableReader.getTxFile().getPartitionParquetFileSize(partitionIndex), 0);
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
    private void sampleParquetFile(TableReader tableReader, long committedSize, int metadataSlot) {
        try {
            final CharSequence metaFile = metadataSlot == 0
                    ? TableUtils.PARQUET_METADATA_FILE_NAME
                    : TableUtils.PARQUET_METADATA_B_FILE_NAME;
            sampledFile.readMetadata(path.concat(metaFile).$(), committedSize);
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
}
