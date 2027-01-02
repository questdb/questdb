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

package io.questdb.cairo;

import io.questdb.MessageBus;
import io.questdb.cairo.idx.IndexBwdNullReader;
import io.questdb.cairo.idx.IndexFactory;
import io.questdb.cairo.idx.IndexFwdNullReader;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.PartitionFrameSource;
import io.questdb.cairo.sql.PartitionFrameState;
import io.questdb.cairo.sql.PartitionFrameStateFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.vm.MemoryCMRDetachedImpl;
import io.questdb.cairo.vm.MemoryCMRImpl;
import io.questdb.cairo.vm.NullMemoryCMR;
import io.questdb.cairo.vm.api.MemoryCMR;
import io.questdb.cairo.vm.api.MemoryCR;
import io.questdb.cairo.vm.api.MemoryR;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.BitSet;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf16Sink;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.io.Closeable;

import static io.questdb.cairo.TableUtils.TXN_FILE_NAME;

public class TableReader implements Closeable, SymbolTableSource {
    private static final Log LOG = LogFactory.getLog(TableReader.class);
    private static final int PARTITIONS_SLOT_OFFSET_SIZE = 1;
    private static final int PARTITIONS_SLOT_OFFSET_NAME_TXN = PARTITIONS_SLOT_OFFSET_SIZE + 1;
    private static final int PARTITIONS_SLOT_OFFSET_COLUMN_VERSION = PARTITIONS_SLOT_OFFSET_NAME_TXN + 1;
    private static final int PARTITIONS_SLOT_OFFSET_FORMAT = PARTITIONS_SLOT_OFFSET_COLUMN_VERSION + 1;
    private static final int PARTITIONS_SLOT_OFFSET_ACTIVE_COLUMNS_OPEN = PARTITIONS_SLOT_OFFSET_FORMAT + 1;
    // _cv version and parquet file size a parquet partition's indexes were last found valid at, see checkParquetIndexes()
    private static final int PARTITIONS_SLOT_OFFSET_INDEX_CHECK_CV = PARTITIONS_SLOT_OFFSET_ACTIVE_COLUMNS_OPEN + 1;
    private static final int PARTITIONS_SLOT_OFFSET_INDEX_CHECK_PARQUET_SIZE = PARTITIONS_SLOT_OFFSET_INDEX_CHECK_CV + 1;
    private static final int PARTITIONS_SLOT_SIZE = 8; // must be power of 2
    private static final int PARTITIONS_SLOT_SIZE_MSB = Numbers.msb(PARTITIONS_SLOT_SIZE);
    // Catalog id of the Delta base an open partition reads, 0 when it was opened without one. It outlives the state.
    private static final int PARTITION_STATES_SLOT_OFFSET_BASE_ID = 1;
    private static final int PARTITION_STATES_SLOT_SIZE = 2;
    // Retries that must pass with no version change before a torn live area counts as terminal rather
    // than contention. A power of 2. Far longer than any commit's publish window, yet still a short wait.
    private static final int TORN_DIAGNOSIS_WINDOW = 1 << 16;
    private final BitSet activeColumns = new BitSet();
    private final MillisecondClock clock;
    private final ColumnVersionReader columnVersionReader;
    private final CairoConfiguration configuration;
    private final int dbRootSize;
    private final FilesFacade ff;
    private final ObjList<HistoricalColumn> historicalColumns = new ObjList<>();
    private final int id;
    private final int maxOpenPartitions;
    private final MessageBus messageBus;
    private final TableReaderMetadata metadata;
    private final ParquetMetaFileReader parquetMetaReader = new ParquetMetaFileReader();
    private final int partitionBy;
    private final PartitionOverwriteControl partitionOverwriteControl;
    private final Path path;
    private final int rootLen;
    private final Object scanProfileLock = new Object();
    private final SymbolMapCachePool symbolMapCachePool;
    private final ObjList<SymbolMapReader> symbolMapReaders = new ObjList<>();
    private final int timestampType;
    private final TxReader txFile;
    private final TxnScoreboard txnScoreboard;
    private int columnCount;
    private int columnCountShl;
    private LongList columnTops;
    private ObjList<MemoryCMR> columns;
    // Guards lazy Delta partition-frame state opens/reads/destroys shared between the driver and FileReadPool workers.
    private final Object deltaStateLock = new Object();
    private boolean hasActiveColumns;
    private boolean hasParquetPartitions;
    private ObjList<IndexReader> indexes;
    // Lets a resolved count open a partition without opening its projected columns.
    private boolean isSkippingPartitionColumns;
    private @Nullable MemoryTracker memoryTracker;
    private int openPartitionCount;
    private LongList openPartitionInfo;
    private ObjList<ParquetPartitionDecoder> parquetMetaDecoders;
    private ObjList<MemoryCMR> parquetMetadataPartitions;
    private ObjList<MemoryCMR> parquetPartitions;
    private int partitionCount;
    private PartitionFrameSource explicitCheckFrameSource;
    private PartitionFrameSource partitionFrameSource;
    private PartitionFrameStateFactory partitionFrameStateFactory;
    // A reader without Delta partitions holds no list, and all its base ids are 0.
    private LongList partitionFrameStates;
    // The lowest partition with a state, so that destroyPartitionFrameStates() walks from it only,
    // e.g. on each pool return. Integer.MAX_VALUE when no state opened since the last walk.
    private int partitionFrameStatesLo = Integer.MAX_VALUE;
    private PartitionGeometry partitionGeometry;
    // Strongest scan profile under which partitions were opened during the current
    // checkout, so closeExcessPartitions(), closePartitionColumn(), and
    // closeParquetPartition() still honor DONTNEED and eviction even after
    // TableScan.releaseScan() releases its holder before a shared snapshot closes.
    private ReaderScanProfile pendingCloseProfile = ReaderScanProfile.DEFAULT;
    private long rowCount;
    // Effective per-checkout scan profile -- controls kernel page-cache hints and
    // post-checkout partition retention. Reset to DEFAULT by goPassive() on
    // every pool return so cross-checkout leaks are impossible.
    private volatile ReaderScanProfile scanProfile = ReaderScanProfile.DEFAULT;
    TableReaderSnapshot.PrivateReader privateSnapshot;
    TableReaderSnapshot sharedPartitions;
    private TableToken tableToken;
    private long tempMem8b = Unsafe.malloc(8, MemoryTag.NATIVE_TABLE_READER);
    private long txColumnVersion;
    private long txPartitionVersion;
    private long txTruncateVersion;
    private long txn = TableUtils.INITIAL_TXN;
    private boolean txnAcquired = false;
    private long txnScoreboardSeqTxn = TxnScoreboard.UNKNOWN_SEQ_TXN;

    public TableReader(
            int id,
            CairoConfiguration configuration,
            @NotNull TableToken tableToken,
            TxnScoreboardPool scoreboardFactory) {
        this(id, configuration, tableToken, scoreboardFactory, null, null);
    }

    public TableReader(
            int id,
            CairoConfiguration configuration,
            @NotNull TableToken tableToken,
            TxnScoreboardPool scoreboardPool,
            @Nullable MessageBus messageBus,
            @Nullable PartitionOverwriteControl partitionOverwriteControl
    ) {
        this(id, configuration, tableToken, scoreboardPool, null, messageBus, partitionOverwriteControl);
    }

    // Don't forget to change TableReader srcReader overload when changing this constructor.
    public TableReader(
            int id,
            CairoConfiguration configuration,
            @NotNull TableToken tableToken,
            TxnScoreboardPool scoreboardPool,
            @Nullable SymbolMapCachePool symbolMapCachePool,
            @Nullable MessageBus messageBus,
            @Nullable PartitionOverwriteControl partitionOverwriteControl
    ) {
        this.id = id;
        this.configuration = configuration;
        this.clock = configuration.getMillisecondClock();
        this.maxOpenPartitions = configuration.getInactiveReaderMaxOpenPartitions();
        this.ff = configuration.getFilesFacade();
        this.tableToken = tableToken;
        this.messageBus = messageBus;
        this.symbolMapCachePool = symbolMapCachePool;
        try {
            this.path = new Path();
            this.path.of(configuration.getDbRoot());
            this.dbRootSize = path.size();
            path.concat(tableToken.getDirName());
            this.rootLen = path.size();
            path.trimTo(rootLen);
            metadata = openMetaFile();
            timestampType = metadata.getTimestampType();
            partitionBy = metadata.getPartitionBy();
            columnVersionReader = new ColumnVersionReader().ofRO(ff, path.trimTo(rootLen).concat(TableUtils.COLUMN_VERSION_FILE_NAME).$());
            txnScoreboard = scoreboardPool.getTxnScoreboard(tableToken);
            LOG.debug()
                    .$("open [id=").$(metadata.getTableId())
                    .$(", table=").$(tableToken)
                    .I$();
            txFile = new TxReader(ff).ofRO(
                    path.trimTo(rootLen).concat(TXN_FILE_NAME).$(),
                    timestampType,
                    partitionBy
            );
            path.trimTo(rootLen);
            reloadSlow(false);
            init();

            this.partitionOverwriteControl = partitionOverwriteControl;
            if (partitionOverwriteControl != null) {
                partitionOverwriteControl.acquirePartitions(this);
            }
        } catch (Throwable e) {
            close();
            throw e;
        }
    }

    public TableReader(
            int id,
            CairoConfiguration configuration,
            TableReader srcReader,
            TxnScoreboardPool scoreboardPool,
            @Nullable MessageBus messageBus,
            @Nullable PartitionOverwriteControl partitionOverwriteControl
    ) {
        this(id, configuration, srcReader, scoreboardPool, null, messageBus, partitionOverwriteControl);
    }

    // copyOf constructor.
    public TableReader(
            int id,
            CairoConfiguration configuration,
            TableReader srcReader,
            TxnScoreboardPool scoreboardPool,
            @Nullable SymbolMapCachePool symbolMapCachePool,
            @Nullable MessageBus messageBus,
            @Nullable PartitionOverwriteControl partitionOverwriteControl
    ) {
        assert srcReader.isOpen() && srcReader.isActive();
        this.id = id;
        this.configuration = configuration;
        this.clock = configuration.getMillisecondClock();
        this.maxOpenPartitions = configuration.getInactiveReaderMaxOpenPartitions();
        this.ff = configuration.getFilesFacade();
        this.tableToken = srcReader.getTableToken();
        this.messageBus = messageBus;
        this.symbolMapCachePool = symbolMapCachePool;
        try {
            this.path = new Path();
            this.path.of(configuration.getDbRoot());
            this.dbRootSize = path.size();
            path.concat(tableToken.getDirName());
            this.rootLen = path.size();
            path.trimTo(rootLen);
            metadata = copyMeta(srcReader.metadata);
            timestampType = metadata.getTimestampType();
            partitionBy = metadata.getPartitionBy();
            columnVersionReader = new ColumnVersionReader().ofRO(ff, path.trimTo(rootLen).concat(TableUtils.COLUMN_VERSION_FILE_NAME).$());
            txnScoreboard = scoreboardPool.getTxnScoreboard(tableToken);
            LOG.debug()
                    .$("open as copy [id=").$(metadata.getTableId())
                    .$(", table=").$(tableToken)
                    .$(", srcTxn=").$(srcReader.getTxn())
                    .I$();
            txFile = new TxReader(ff).ofRO(
                    path.trimTo(rootLen).concat(TXN_FILE_NAME).$(),
                    timestampType,
                    partitionBy
            );
            path.trimTo(rootLen);
            reloadAtTxn(srcReader, false);
            txPartitionVersion = txFile.getPartitionTableVersion();
            txColumnVersion = txFile.getColumnVersion();
            txTruncateVersion = txFile.getTruncateVersion();
            init();

            this.partitionOverwriteControl = partitionOverwriteControl;
            if (partitionOverwriteControl != null) {
                partitionOverwriteControl.acquirePartitions(this);
            }
        } catch (Throwable e) {
            close();
            throw e;
        }
    }

    public static int getPrimaryColumnIndex(int base, int index) {
        return 2 + base + index * 2;
    }

    @TestOnly
    public int calculateOpenPartitionCount() {
        int openPartitionCount = 0;
        for (int partitionIndex = partitionCount - 1; partitionIndex > -1; partitionIndex--) {
            final int offset = partitionIndex * PARTITIONS_SLOT_SIZE;
            long partitionSize = openPartitionInfo.getQuick(offset + PARTITIONS_SLOT_OFFSET_SIZE);
            if (partitionSize > -1) {
                ++openPartitionCount;
            }
        }
        return openPartitionCount;
    }

    @Override
    public void close() {
        close0(true);
    }

    public void closeExcessPartitions() {
        // close all but N latest partitions
        final ReaderScanProfile effectiveProfile = effectiveCloseProfile();
        int keepOpen = effectiveProfile == ReaderScanProfile.SEQUENTIAL_EVICT ? 0 : maxOpenPartitions;
        if (PartitionBy.isPartitioned(partitionBy) && openPartitionCount > keepOpen) {
            final int originallyOpen = openPartitionCount;
            int openCount = 0;
            for (int partitionIndex = partitionCount - 1; partitionIndex > -1; partitionIndex--) {
                final int offset = partitionIndex * PARTITIONS_SLOT_SIZE;
                long partitionSize = openPartitionInfo.getQuick(offset + PARTITIONS_SLOT_OFFSET_SIZE);
                if (partitionSize > -1 && ++openCount > keepOpen) {
                    closePartition(partitionIndex);
                    if (openCount == originallyOpen) {
                        // ok, we've closed enough
                        break;
                    }
                }
            }
        }
        synchronized (scanProfileLock) {
            if (scanProfile == ReaderScanProfile.DEFAULT) {
                pendingCloseProfile = ReaderScanProfile.DEFAULT;
            }
        }
    }

    /**
     * Closes a specific partition, releasing its memory mappings.
     * This can be called when the caller is done reading a partition to free
     * page cache and reduce memory pressure.
     * <p>
     * The partition will be automatically re-opened if accessed again.
     *
     * @param partitionIndex the index of the partition to close
     */
    public void closePartitionByIndex(int partitionIndex) {
        if (getSharedPartitions() != null || partitionIndex < 0 || partitionIndex >= partitionCount) {
            return;
        }
        final int offset = partitionIndex * PARTITIONS_SLOT_SIZE;
        long partitionSize = openPartitionInfo.getQuick(offset + PARTITIONS_SLOT_OFFSET_SIZE);
        if (partitionSize > -1) {
            closePartition(partitionIndex);
        }
    }

    public void dumpRawTxPartitionInfo(LongList container) {
        txFile.dumpRawTxPartitionInfo(container);
    }

    public long floorToPartitionTimestamp(long timestamp) {
        return txFile.getPartitionTimestampByTimestamp(timestamp);
    }

    /**
     * Returns a {@link ParquetPartitionDecoder} backed by the _pm sidecar file for the given
     * partition. The decoder reads metadata from the _pm file (no parquet footer parsing)
     * and delegates data decoding to the stateless Rust decode engine.
     *
     * @param partitionIndex the partition index
     * @return the initialized ParquetPartitionDecoder
     */
    public ParquetPartitionDecoder getAndInitParquetPartitionDecoder(int partitionIndex) {
        openPartition(partitionIndex);
        return initParquetPartitionDecoder(partitionIndex);
    }

    public MemoryCR getColumn(int absoluteIndex) {
        return columns.getQuick(absoluteIndex);
    }

    public int getColumnBase(int partitionIndex) {
        return partitionIndex << columnCountShl;
    }

    public int getColumnCount() {
        return columnCount;
    }

    /**
     * The file rows of the native partition with {@code partitionTimestamp}, of {@code fileRowCount} file rows, that
     * precede the first row of the file of column {@code columnIndex}: {@code fileRowCount} when the partition has no
     * file of the column. Reads the column versions alone, so the partition need not be open.
     */
    public long getColumnFileTop(long partitionTimestamp, int columnIndex, long fileRowCount) {
        final int writerIndex = metadata.getWriterIndex(columnIndex);
        final int versionRecordIndex = columnVersionReader.getRecordIndex(partitionTimestamp, writerIndex);
        final long columnTop = versionRecordIndex > -1 ? columnVersionReader.getColumnTopByIndex(versionRecordIndex) : 0;
        // a column added after the partition was written has no version record and no file in it
        final boolean hasFile = fileRowCount - columnTop > 0
                && (versionRecordIndex > -1 || columnVersionReader.getColumnTopPartitionTimestamp(writerIndex) <= partitionTimestamp);
        return hasFile ? columnTop : fileRowCount;
    }

    /**
     * The name txn of the file of column {@code columnIndex} in the partition with {@code partitionTimestamp}.
     */
    public long getColumnFileTxn(long partitionTimestamp, int columnIndex) {
        final int writerIndex = metadata.getWriterIndex(columnIndex);
        final int versionRecordIndex = columnVersionReader.getRecordIndex(partitionTimestamp, writerIndex);
        // A record of the partition names the version of the column's files there, -1 included: the files of a
        // column from CREATE TABLE carry no column name txn. Without a record, the partition holds the column's
        // default version, as the writer resolves it too.
        return versionRecordIndex > -1
                ? columnVersionReader.getColumnNameTxnByIndex(versionRecordIndex)
                : columnVersionReader.getDefaultColumnNameTxn(writerIndex);
    }

    public long getColumnTop(int base, int columnIndex) {
        return columnTops.getQuick(base / 2 + columnIndex);
    }

    public ColumnVersionReader getColumnVersionReader() {
        return columnVersionReader;
    }

    public CairoConfiguration getConfiguration() {
        return configuration;
    }

    public long getDataVersion() {
        return txFile.getDataVersion();
    }

    /**
     * Borrowed until the partition closes; never exposes tombstones as query columns.
     */
    public HistoricalColumn getHistoricalColumn(int partitionIndex, int columnId, int type) {
        for (int i = historicalColumns.size() - 1; i >= 0; i--) {
            final HistoricalColumn column = historicalColumns.getQuick(i);
            if (column.partitionIndex() == partitionIndex && column.columnId() == columnId) {
                return column;
            }
        }
        final int writerIndex = metadata.getHistoricalWriterIndex(columnId, type);
        final long rows = openPartition(partitionIndex);
        final long partitionTimestamp = getPartitionTimestampByIndex(partitionIndex);
        final long rawTop = columnVersionReader.getColumnTop(partitionTimestamp, writerIndex);
        final long top = rawTop < 0 ? rows : Math.min(rawTop, rows);
        MemoryCMR data = null;
        MemoryCMR aux = null;
        try {
            if (top < rows) {
                final String name = metadata.getWriterColumnName(writerIndex).toString();
                final long nameTxn = columnVersionReader.getColumnNameTxn(partitionTimestamp, writerIndex);
                final long partitionNameTxn = openPartitionInfo.getQuick(partitionIndex * PARTITIONS_SLOT_SIZE + PARTITIONS_SLOT_OFFSET_NAME_TXN);
                pathGenNativePartition(partitionIndex, partitionNameTxn);
                final int partitionLen = path.size();
                TableUtils.dFile(path, name, nameTxn);
                data = openHistoricalColumnMemory();
                if (ColumnType.isVarSize(type)) {
                    TableUtils.iFile(path.trimTo(partitionLen), name, nameTxn);
                    aux = openHistoricalColumnMemory();
                }
            }
            final HistoricalColumn column = new HistoricalColumn(partitionIndex, columnId, data, aux, top);
            historicalColumns.add(column);
            return column;
        } catch (Throwable th) {
            Misc.free(data);
            Misc.free(aux);
            throw th;
        } finally {
            path.trimTo(rootLen);
        }
    }

    public IndexReader getIndexReader(int partitionIndex, int columnIndex, int direction) {
        if (txFile.getPartitionHasDelta(partitionIndex)) {
            openPartition(partitionIndex);
            if (isDeltaBaseTxnParquet(partitionIndex)) {
                checkParquetIndexes(partitionIndex, columnIndex);
            }
            final long state = getOrOpenPartitionState(partitionIndex);
            if (state == 0 || partitionFrameStateFactory == null) {
                throw CairoException.critical(0)
                        .put("cold delta partition state is unavailable [partitionIndex=")
                        .put(partitionIndex)
                        .put(']');
            }
            final IndexReader deltaReader = partitionFrameStateFactory.getIndexReader(
                    this,
                    state,
                    partitionIndex,
                    columnIndex,
                    direction
            );
            if (deltaReader == null) {
                throw CairoException.critical(0)
                        .put("cold delta index reader is unavailable [partitionIndex=")
                        .put(partitionIndex)
                        .put(", columnIndex=").put(columnIndex)
                        .put(']');
            }
            return deltaReader;
        }
        final byte partitionFormat = getPartitionFormat(partitionIndex);
        if (partitionFormat == PartitionFormat.PARQUET) {
            checkParquetIndexes(partitionIndex, columnIndex);
        }
        final int columnBase = getColumnBase(partitionIndex);
        final int index = getPrimaryColumnIndex(columnBase, columnIndex);
        final long partitionTimestamp = txFile.getPartitionTimestampByIndex(partitionIndex);
        final long columnNameTxn = columnVersionReader.getColumnNameTxn(partitionTimestamp, metadata.getWriterIndex(columnIndex));
        final long partitionTxn = txFile.getPartitionNameTxn(partitionIndex);
        final boolean isColumnAbsent;
        final long columnTop;
        if (partitionFormat == PartitionFormat.NATIVE && isColumnOpen(index, metadata.getColumnType(columnIndex))) {
            isColumnAbsent = false;
            columnTop = getColumnTop(columnBase, columnIndex);
        } else {
            long partitionSize = getPartitionRowCount(partitionIndex);
            if (partitionSize < 0) {
                partitionSize = getPartitionRowCountFromMetadata(partitionIndex);
            }
            final long fileRowCount = partitionFormat == PartitionFormat.PARQUET
                    ? partitionSize
                    : getFileRowCount(partitionIndex, partitionSize);
            columnTop = getColumnFileTop(partitionTimestamp, columnIndex, fileRowCount);
            columnTops.setQuick(columnBase / 2 + columnIndex, columnTop);
            isColumnAbsent = columnTop >= fileRowCount;
        }
        final IndexReader indexReader = getReusableIndexReader(
                indexes,
                direction == IndexReader.DIR_BACKWARD ? index : index + 1,
                columnIndex,
                isColumnAbsent
        );
        if (indexReader != null) {
            // Single choke point for refreshing the scoreboard pin on cached
            // readers. TableReader.txn advances through several paths
            // (goActive / reload / ...); setting it here covers all of them.
            indexReader.setPinnedTableTxn(txn);
            if (
                    !indexReader.isOpen()
                            || indexReader.getColumnTxn() != columnNameTxn
                            || indexReader.getPartitionTxn() != partitionTxn
            ) {
                int plen = path.size();
                try {
                    indexReader.of(
                            configuration,
                            pathGenNativePartition(partitionIndex, partitionTxn),
                            metadata.getColumnName(columnIndex),
                            columnNameTxn,
                            partitionTxn,
                            columnTop,
                            metadata,
                            columnVersionReader,
                            partitionTimestamp
                    );
                } finally {
                    path.trimTo(plen);
                }
            } else {
                indexReader.reloadConditionally();
            }
            return indexReader;
        }
        return createIndexReaderAt(index, columnBase, columnIndex, columnNameTxn, direction, partitionTxn, isColumnAbsent, columnTop);
    }

    /**
     * Returns the index reader for {@code columnIndex} in {@code partitionIndex}, opening a non-Delta
     * partition without mapping base column {@code .d}/{@code .i} files.
     */
    public IndexReader getIndexReaderMetadataOnly(int partitionIndex, int columnIndex, int direction) {
        if (sharedPartitions != null) {
            openPartition(partitionIndex);
            return getIndexReader(partitionIndex, columnIndex, direction);
        }
        if (txFile.getPartitionHasDelta(partitionIndex)) {
            return getIndexReader(partitionIndex, columnIndex, direction);
        }
        openPartitionWithoutColumns(partitionIndex);
        return getIndexReader(partitionIndex, columnIndex, direction);
    }

    /**
     * Returns the exact logical row count of a Delta partition without Java {@link #openPartition}
     * or Delta window binding (and without opening base column files for native or remote Parquet
     * bases), or {@code -1} when the partition has inexact (uncompacted dedup) windows or no Delta
     * state.
     */
    public long getExactDeltaPartitionRowCount(int partitionIndex) {
        final long state = getOrOpenPartitionState(partitionIndex);
        if (state == 0 || partitionFrameStateFactory.hasInexactRowCount(state)) {
            return -1;
        }
        return partitionFrameStateFactory.getLogicalRowCount(state);
    }

    public long getLogicalPartitionRowCount(int partitionIndex, long baseRows) {
        final long state = getOrOpenPartitionState(partitionIndex);
        return state == 0 ? baseRows : partitionFrameStateFactory.getLogicalRowCount(state);
    }

    public long getLogicalRowCount() {
        long rows = rowCount;
        if (hasAnyDelta()) {
            // Late writes land in the newest cold partitions, so the walk starts at the newest
            // partition and stops after the last of the has_delta partitions that TxReader counts.
            for (int i = partitionCount - 1, deltaCount = txFile.getPartitionDeltaCount(); i > -1 && deltaCount > 0; i--) {
                if (txFile.getPartitionHasDelta(i)) {
                    deltaCount--;
                    final long baseRows = txFile.getPartitionSize(i);
                    rows = Math.addExact(rows, getLogicalPartitionRowCount(i, baseRows) - baseRows);
                }
            }
        }
        return rows;
    }

    public long getMaxTimestamp() {
        return txFile.getMaxTimestamp();
    }

    public int getMaxUncommittedRows() {
        return metadata.getMaxUncommittedRows();
    }

    public @Nullable MemoryTracker getMemoryTracker() {
        return memoryTracker;
    }

    public TableReaderMetadata getMetadata() {
        return metadata;
    }

    public long getMetadataVersion() {
        return txFile.getMetadataVersion();
    }

    public long getMinTimestamp() {
        return txFile.getMinTimestamp();
    }

    public long getO3MaxLag() {
        return metadata.getO3MaxLag();
    }

    public int getOpenPartitionCount() {
        return openPartitionCount;
    }

    /**
     * Binds data windows on first use, before page-frame workers borrow the handle.
     */
    public long getOrOpenPartitionFrameState(int partitionIndex) {
        synchronized (deltaStateLock) {
            final long state = getOrOpenPartitionState(partitionIndex);
            if (state != 0 && !PartitionFrameState.isBound(state)) {
                partitionFrameStateFactory.bind(state);
            }
            return state;
        }
    }

    /**
     * Prepares Delta state tables on the query driver thread before {@link io.questdb.cairo.read.IoTableReader}
     * workers run asynchronously on the file read pool: initializes the state factory, pre-allocates
     * {@code partitionFrameStates}, and closes any previously mapped Delta-candidate partitions so
     * background workers never allocate reader-owned lists or invoke {@link #closePartition(int)}.
     */
    public void prepareDeltaExplicitIo() {
        synchronized (deltaStateLock) {
            if (!txFile.hasDeltaState()) {
                return;
            }
            if (partitionFrameStateFactory == null) {
                partitionFrameStateFactory = configuration.newPartitionFrameStateFactory(tableToken);
            }
            if (partitionFrameStateFactory == null) {
                return;
            }
            if (partitionFrameStates == null && partitionCount > 0) {
                partitionFrameStates = new LongList(partitionCount * PARTITION_STATES_SLOT_SIZE, 0);
                partitionFrameStates.setAll(partitionCount * PARTITION_STATES_SLOT_SIZE, 0);
            }
            for (int i = 0; i < partitionCount; i++) {
                if ((txFile.getPartitionHasDelta(i) || txFile.isPartitionDeltaActive(i))
                        && openPartitionInfo.getQuick(i * PARTITIONS_SLOT_SIZE + PARTITIONS_SLOT_OFFSET_SIZE) > -1) {
                    closePartition(i);
                }
            }
        }
    }

    /**
     * Thread-safe Delta state open + bind for explicit-IO {@code FileReadPool} workers.
     * Copies the pinned catalog physical source into the caller-owned {@code outSource}
     * without mutating {@code this.partitionFrameSource} or {@code openPartitionInfo}.
     */
    public long getOrOpenExplicitDeltaState(int partitionIndex, PartitionFrameSource outSource) {
        synchronized (deltaStateLock) {
            long state = getOpenPartitionState(partitionIndex);
            if (state == 0) {
                if (!txFile.getPartitionHasDelta(partitionIndex)) {
                    outSource.clear();
                    return 0;
                }
                if (partitionFrameStateFactory == null) {
                    partitionFrameStateFactory = configuration.newPartitionFrameStateFactory(tableToken);
                    if (partitionFrameStateFactory == null) {
                        outSource.clear();
                        return 0;
                    }
                }
                state = partitionFrameStateFactory.open(this, partitionIndex, getSeqTxn());
                try {
                    partitionFrameStateFactory.readSource(state, outSource);
                    final boolean isNative = outSource.getKind() == PartitionFrameSource.NATIVE;
                    if (!isNative && ((outSource.getKind() != PartitionFrameSource.PARQUET
                            && outSource.getKind() != PartitionFrameSource.REMOTE_PARQUET)
                            || outSource.getMetadataCommittedBytes() <= 0)) {
                        throw CairoException.critical(0).put("invalid catalog physical source [partitionIndex=").put(partitionIndex)
                                .put(", kind=").put(outSource.getKind())
                                .put(", metadataBytes=").put(outSource.getMetadataCommittedBytes()).put(']');
                    }
                    if (isNative && columnVersionReader.getVersion() < outSource.getColumnVersion()) {
                        throw CairoException.critical(0)
                                .put("native base column version is newer than reader [partitionIndex=").put(partitionIndex)
                                .put(", sourceVersion=").put(outSource.getColumnVersion())
                                .put(", readerVersion=").put(columnVersionReader.getVersion()).put(']');
                    }
                    if (partitionFrameStates == null) {
                        partitionFrameStates = new LongList(partitionCount * PARTITION_STATES_SLOT_SIZE, 0);
                        partitionFrameStates.setAll(partitionCount * PARTITION_STATES_SLOT_SIZE, 0);
                    }
                } catch (Throwable th) {
                    partitionFrameStateFactory.destroy(state);
                    throw th;
                }
                partitionFrameStates.setQuick(partitionIndex * PARTITION_STATES_SLOT_SIZE, state);
                partitionFrameStatesLo = Math.min(partitionFrameStatesLo, partitionIndex);
            } else {
                partitionFrameStateFactory.readSource(state, outSource);
            }
            if (!PartitionFrameState.isBound(state)) {
                partitionFrameStateFactory.bind(state);
            }
            return state;
        }
    }

    /**
     * Returns the already-initialized Parquet partition decoder for {@code partitionIndex}, or {@code null}
     * if the partition has no open Parquet decoder. Performs no I/O.
     */
    public @Nullable ParquetPartitionDecoder getOpenParquetPartitionDecoder(int partitionIndex) {
        return parquetMetaDecoders != null && partitionIndex >= 0 && partitionIndex < parquetMetaDecoders.size()
                ? parquetMetaDecoders.getQuick(partitionIndex)
                : null;
    }

    /**
     * Returns the open, fully initialized, currently mapped Parquet partition decoder for
     * {@code partitionIndex}, or {@code null} if the partition is closed, still opening
     * concurrently on a shared snapshot, or backed by a stale pooled decoder. Performs no I/O.
     */
    public @Nullable ParquetPartitionDecoder getReadyParquetPartitionDecoder(int partitionIndex) {
        if (partitionIndex < 0 || partitionIndex >= getPartitionCount()) {
            return null;
        }
        final TableReaderSnapshot shared = this.sharedPartitions;
        if (shared != null) {
            if (!shared.isPartitionOpen(partitionIndex)
                    || getPartitionFormat(partitionIndex) != PartitionFormat.PARQUET) {
                return null;
            }
            final ParquetPartitionDecoder decoder = parquetMetaDecoders != null && partitionIndex < parquetMetaDecoders.size()
                    ? parquetMetaDecoders.getQuick(partitionIndex)
                    : null;
            return decoder != null && decoder.metadata().isOpen() ? decoder : null;
        }
        if (getPartitionFormat(partitionIndex) != PartitionFormat.PARQUET) {
            return null;
        }
        final int offset = partitionIndex * PARTITIONS_SLOT_SIZE;
        if (openPartitionInfo.getQuick(offset + PARTITIONS_SLOT_OFFSET_SIZE) < 0
                || openPartitionInfo.getQuick(offset + PARTITIONS_SLOT_OFFSET_ACTIVE_COLUMNS_OPEN) == 0
                || parquetMetaDecoders == null
                || partitionIndex >= parquetMetaDecoders.size()) {
            return null;
        }
        final ParquetPartitionDecoder decoder = parquetMetaDecoders.getQuick(partitionIndex);
        if (decoder == null || !decoder.metadata().isOpen()) {
            return null;
        }
        final long parquetAddr = getParquetAddr(partitionIndex);
        final long parquetMetaAddr = getParquetMetadataAddr(partitionIndex);
        final long parquetMetaSize = getParquetMetadataSize(partitionIndex);
        final long parquetSize = txFile.getPartitionParquetFileSize(partitionIndex);
        if (parquetAddr == 0
                || parquetMetaAddr == 0
                || parquetMetaSize <= 0
                || parquetSize <= 0
                || decoder.getParquetAddr() != parquetAddr
                || decoder.getParquetSize() != parquetSize
                || decoder.getParquetMetaAddr() != parquetMetaAddr
                || decoder.getParquetMetaSize() != parquetMetaSize) {
            return null;
        }
        return decoder;
    }

    /**
     * Returns the open, fully initialized, currently mapped Parquet partition decoder for
     * {@code partitionIndex}, opening the partition and initializing its decoder if not yet open.
     * Returns {@code null} when the partition is out of bounds, empty, non-Parquet, remote, or
     * delta-active. Thread-safe when {@link #hasSharedPartitions()} is true.
     */
    public @Nullable ParquetPartitionDecoder openAndGetReadyParquetPartitionDecoder(int partitionIndex) {
        if (partitionIndex < 0 || partitionIndex >= getPartitionCount()) {
            return null;
        }
        if (txFile.getPartitionHasDelta(partitionIndex)
                || txFile.isPartitionRemote(partitionIndex)
                || !txFile.isPartitionParquet(partitionIndex)
                || txFile.getPartitionSize(partitionIndex) <= 0) {
            return null;
        }
        final ParquetPartitionDecoder ready = getReadyParquetPartitionDecoder(partitionIndex);
        if (ready != null) {
            return ready;
        }
        openPartition(partitionIndex);
        if (sharedPartitions == null && getPartitionFormat(partitionIndex) == PartitionFormat.PARQUET) {
            initParquetPartitionDecoder(partitionIndex);
        }
        return getReadyParquetPartitionDecoder(partitionIndex);
    }

    /**
     * Returns previously open Parquet partition's mmapped address or 0 in case of a native partition.
     */
    public long getParquetAddr(int partitionIndex) {
        final long state = getOpenPartitionState(partitionIndex);
        return state != 0 ? PartitionFrameState.getParquetAddr(state) : parquetPartitions.getQuick(partitionIndex).addressOf(0);
    }

    /**
     * Returns the extent of the selected Parquet source, including remote sources without a local mapping.
     */
    public long getParquetFileSize(int partitionIndex) {
        final long state = getOrOpenPartitionState(partitionIndex);
        if (state != 0) {
            openPartition(partitionIndex);
            return PartitionFrameState.getParquetFileSize(state);
        }
        return txFile.getPartitionParquetFileSize(partitionIndex);
    }

    public long getParquetMetadataAddr(int partitionIndex) {
        final long state = getOpenPartitionState(partitionIndex);
        if (state != 0) {
            return PartitionFrameState.getParquetMetadataAddr(state);
        }
        MemoryCMR mem = parquetMetadataPartitions.getQuick(partitionIndex);
        return mem != null && mem.isOpen() ? mem.addressOf(0) : 0;
    }

    public long getParquetMetadataSize(int partitionIndex) {
        final long state = getOpenPartitionState(partitionIndex);
        if (state != 0) {
            return PartitionFrameState.getParquetMetadataSize(state);
        }
        MemoryCMR mem = parquetMetadataPartitions.getQuick(partitionIndex);
        return mem != null && mem.isOpen() ? mem.size() : 0;
    }

    public int getPartitionCount() {
        return partitionCount;
    }

    public byte getPartitionFormat(int partitionIndex) {
        return (byte) openPartitionInfo.getQuick(partitionIndex * PARTITIONS_SLOT_SIZE + PARTITIONS_SLOT_OFFSET_FORMAT);
    }

    public byte getPartitionFormatFromMetadata(int partitionIndex) {
        if (getOrOpenPartitionState(partitionIndex) != 0) {
            return getPartitionFormat(partitionIndex);
        }
        if (txFile.isPartitionParquet(partitionIndex)) {
            return PartitionFormat.PARQUET;
        }
        return PartitionFormat.NATIVE;
    }

    @TestOnly
    public int getPartitionIndex(int columnBase) {
        return columnBase >>> columnCountShl;
    }

    public int getPartitionIndexByTimestamp(long timestamp) {
        int end = openPartitionInfo.binarySearchBlock(PARTITIONS_SLOT_SIZE_MSB, timestamp, Vect.BIN_SEARCH_SCAN_UP);
        if (end < 0) {
            // This will return -1 if searched timestamp is before the first partition
            // The caller should handle negative return values
            return (-end - 2) / PARTITIONS_SLOT_SIZE;
        }
        return end / PARTITIONS_SLOT_SIZE;
    }

    /**
     * Pretty convoluted logic to calculate upper timestamp bound of the given partition, e.g., by partition index.
     * First thing of note - the upper-bound value is inclusive, it must be a value that will be able to reside in the
     * partition.
     * <p>
     * The value of the upper bound is COMPUTED, rather than retrieved from a store. The inputs for the computation are:
     * - min timestamp of the partition - this is a stored value
     * - timestamp ceil function, which depends on the partition type. E.g., you could round any timestamp to the
     * theoretical upper bound. But we cannot use only this method because of partition splits.
     * - min timestamp of the next partition, e.g., if partition was split, we cannot use ceil function but rather
     * the min timestamp of the next partition MINUS ONE (to ensure timestamp is inclusive). However, we cannot use this
     * method only because of gaps in partitions. E.g., daily partition could have a gap for weekend.
     * - we also cannot just grab the next partition, and we need to be mindful of the partition count. To avoid
     * index-out-of-bounds errors.
     * <p>
     * To calculate the bound we will:
     * 1. check if we can access the next partition. If we cannot - it means this is the last partition, and we can
     * use the ceil function and that would be it.
     * 2. We can access the next partition - great, we get its min timestamp but, next gotcha - there could be a gap,
     * so we take a min between the ceil value and the next timestamp value.
     * <p>
     * <p>
     * Clear?
     *
     * @param partitionIndex the index of the partition in question
     * @return upper bound of the timestamp that can possibly be stored in this partition, which is an inclusive value.
     */
    public long getPartitionMaxTimestampFromMetadata(int partitionIndex) {
        int next = partitionIndex + 1;
        long minTimestampCeil = txFile.getNextLogicalPartitionTimestamp(getPartitionMinTimestampFromMetadata(partitionIndex));
        return next < getPartitionCount() ? Math.min(getPartitionMinTimestampFromMetadata(next), minTimestampCeil) - 1 : minTimestampCeil;
    }

    public long getPartitionMinTimestampFromMetadata(int partitionIndex) {
        return txFile.getPartitionTimestampByIndex(partitionIndex);
    }

    public long getPartitionRowCount(int partitionIndex) {
        return openPartitionInfo.getQuick(partitionIndex * PARTITIONS_SLOT_SIZE + PARTITIONS_SLOT_OFFSET_SIZE);
    }

    public long getPartitionRowCountFromMetadata(int partitionIndex) {
        final long state = getOrOpenPartitionState(partitionIndex);
        return state == 0 ? txFile.getPartitionSize(partitionIndex) : PartitionFrameState.getBasePartitionRowCount(state);
    }

    /**
     * Name txn of a partition, that is, which version of the directory this reader sees.
     */
    @TestOnly
    public long getPartitionNameTxnByIndex(int partitionIndex) {
        return txFile.getPartitionNameTxn(partitionIndex);
    }

    public long getPartitionTimestampByIndex(int partitionIndex) {
        return txFile.getPartitionTimestampByIndex(partitionIndex);
    }

    public int getPartitionedBy() {
        return metadata.getPartitionBy();
    }

    /**
     * Returns the rows a full scan of the partition yields. Partitions with exact
     * row counts use snapshot metadata and are not opened. Inexact partitions open
     * only the timestamp and dedup-key columns needed to resolve inexact windows.
     */
    public long getResolvedPartitionRowCount(int partitionIndex) {
        return getResolvedPartitionRowCount(partitionIndex, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
    }

    public long getResolvedPartitionRowCount(int partitionIndex, SqlExecutionCircuitBreaker circuitBreaker) {
        final long state = getOrOpenPartitionState(partitionIndex);
        if (state == 0) {
            return txFile.getPartitionSize(partitionIndex);
        }
        if (!partitionFrameStateFactory.hasInexactRowCount(state)) {
            return partitionFrameStateFactory.getLogicalRowCount(state);
        }
        openPartitionWithoutColumns(partitionIndex);
        return partitionFrameStateFactory.getResolvedRowCount(
                this,
                state,
                partitionIndex,
                circuitBreaker != null ? circuitBreaker : SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER
        );
    }

    /**
     * The rows a full scan of inexact {@code window} of the bound partition state yields, when a
     * reader resolved them before; {@code -1} otherwise.
     */
    public long getResolvedWindowRowCount(long state, int window) {
        return partitionFrameStateFactory == null ? -1 : partitionFrameStateFactory.getResolvedWindowRowCount(state, window);
    }

    public ReaderScanProfile getScanProfile() {
        return scanProfile;
    }

    public long getSeqTxn() {
        return txFile.getSeqTxn();
    }

    public SymbolMapReader getSymbolMapReader(int columnIndex) {
        return symbolMapReaders.getQuick(columnIndex);
    }

    @Override
    public StaticSymbolTable getSymbolTable(int columnIndex) {
        return getSymbolMapReader(columnIndex);
    }

    public TableToken getTableToken() {
        return tableToken;
    }

    public long getTransientRowCount() {
        return txFile.getTransientRowCount();
    }

    public PartitionGeometry getGeometry(int partitionIndex) {
        return sharedPartitions != null ? sharedPartitions.geometry(partitionIndex) : getGeometry();
    }

    public PartitionGeometry getGeometry() {
        if (partitionGeometry == null) {
            // The root is built afresh rather than trimmed out of `path`.
            try (Path root = new Path()) {
                root.of(configuration.getDbRoot()).concat(tableToken.getDirName());
                partitionGeometry = new PartitionGeometry().of(ff, txFile, root.toString(), timestampType, partitionBy, MemoryTag.NATIVE_TABLE_READER);
            }
        }
        return partitionGeometry;
    }

    /**
     * The number of file rows a partition's column files span - {@code E}, the furthest row it has ever held, live or
     * dead.
     */
    public long getPartitionPhysicalRowCount(int partitionIndex) {
        if (!txFile.isPartitionComposite(partitionIndex)) {
            return txFile.getPartitionSize(partitionIndex);
        }
        return getGeometry(partitionIndex).getE(partitionIndex);
    }

    public TxReader getTxFile() {
        return txFile;
    }

    public long getTxn() {
        return txn;
    }

    public long getTxnMetadataVersion() {
        return txFile.getMetadataVersion();
    }

    public TxnScoreboard getTxnScoreboard() {
        return txnScoreboard;
    }

    public void goActive() {
        reload();
        if (partitionOverwriteControl != null) {
            partitionOverwriteControl.acquirePartitions(this);
        }
    }

    public void goActiveAtTxn(TableReader srcReader) {
        assert srcReader.isOpen() && srcReader.isActive();
        assert tableToken.equals(srcReader.getTableToken());
        destroyPartitionFrameStates();

        // We may need to downgrade from newer txn to an older one.
        final boolean needsDowngrade = txn > srcReader.txn;
        if (needsDowngrade) {
            // Prepare for downgrade.
            if (partitionOverwriteControl != null) {
                // Mark partitions as unused before releasing txn in scoreboard
                // to avoid false positives in partition overwrite control
                partitionOverwriteControl.releasePartitions(this);
            }
            // close all latest partitions
            if (PartitionBy.isPartitioned(partitionBy)) {
                for (int partitionIndex = 0; partitionIndex < partitionCount; partitionIndex++) {
                    final int offset = partitionIndex * PARTITIONS_SLOT_SIZE;
                    long partitionSize = openPartitionInfo.getQuick(offset + PARTITIONS_SLOT_OFFSET_SIZE);
                    if (partitionSize > -1) {
                        closePartition(partitionIndex);
                    }
                }
            }
            freeSymbolMapReaders();
            freeIndexCache();
            freeColumns();
            freeParquetPartitions();
            // Remember to copy source metadata upfront - we don't need to deal with metadata transition index.
            metadata.loadFrom(srcReader.metadata);
        }
        // Copy source reader's state.
        reloadAtTxn(srcReader, true);
        if (needsDowngrade) {
            // We need to re-init txn versions and all lists.
            init();
        }
        // Reload partitions.
        reconcileOpenPartitions(txPartitionVersion, txColumnVersion, txTruncateVersion);
        // Save transaction details which impact the reloading.
        // Do not rely on txReader, it can be reloaded outside this method.
        txPartitionVersion = txFile.getPartitionTableVersion();
        txColumnVersion = txFile.getColumnVersion();
        txTruncateVersion = txFile.getTruncateVersion();

        if (partitionOverwriteControl != null) {
            partitionOverwriteControl.acquirePartitions(this);
        }
    }

    public void goPassive() {
        if (partitionFrameStateFactory != null) {
            partitionFrameStateFactory.releaseQueryMemory();
        }
        memoryTracker = null;
        if (!isActive()) {
            resetScanProfileState();
            return;
        }
        destroyPartitionFrameStates();
        if (partitionOverwriteControl != null) {
            // Mark partitions as unused before releasing txn in scoreboard
            // to avoid false positives in partition overwrite control
            partitionOverwriteControl.releasePartitions(this);
        }
        if (releaseTxn() && PartitionBy.isPartitioned(partitionBy)) {
            // check if the reader unlocks a transaction in the scoreboard to
            // house-keep the partition versions
            checkSchedulePurgeO3Partitions();
        }
        closeExcessPartitions();
        hasActiveColumns = false;
        resetAllColumnsOpenFlag();
        resetScanProfileState();
    }

    static final int OPEN_ALL_LOCAL = 1;
    static final int OPEN_ALL_NATIVE = 2;
    static final int OPEN_NONE = 0;

    /**
     * Returns whether every partition of this snapshot is a local, non-composite native partition with all active
     * columns already open, so reading frames performs no partition opens or file I/O.
     */
    public boolean hasAllNativePartitionsAndActiveColumnsOpen() {
        if (sharedPartitions != null) {
            return sharedPartitions.isAllNativeOpen();
        }
        return markAllOpenPartitionsReady() == OPEN_ALL_NATIVE;
    }

    /**
     * Returns whether every partition of this snapshot is an already-open local, non-composite, non-delta native or
     * mapped Parquet partition with active columns and Parquet decoders ready, so reading frames performs no
     * partition opens or file I/O.
     */
    public boolean hasAllLocalPartitionsOpen() {
        if (sharedPartitions != null) {
            return sharedPartitions.isAllLocalOpen();
        }
        return markAllOpenPartitionsReady() != OPEN_NONE;
    }

    /**
     * Returns whether this reader snapshot contains at least one partition with
     * visible delta rows. The transaction reader maintains the aggregate during loads.
     */
    public boolean hasAnyDelta() {
        return txFile.hasAnyDelta();
    }

    /**
     * Returns whether this snapshot has Delta catalog partitions whose local bases
     * and Runs can be read through explicit file I/O ({@code io} / {@code direct_io})
     * without mapping data files. Remote cold partitions stay on the mapped/cold path.
     */
    public boolean supportsExplicitCatalogRead() {
        if (!txFile.hasDeltaState()) {
            return false;
        }
        for (int i = 0; i < partitionCount; i++) {
            if (txFile.isPartitionRemotelyServed(i) || txFile.isPartitionRemote(i)) {
                return false;
            }
        }
        synchronized (deltaStateLock) {
            if (partitionFrameStateFactory == null) {
                partitionFrameStateFactory = configuration.newPartitionFrameStateFactory(tableToken);
            }
            if (partitionFrameStateFactory == null || !partitionFrameStateFactory.supportsExplicitIo()) {
                return false;
            }
            if (partitionFrameStates != null) {
                for (int i = partitionFrameStatesLo; i < partitionCount; i++) {
                    final long state = partitionFrameStates.getQuick(i * PARTITION_STATES_SLOT_SIZE);
                    if (state != 0) {
                        if (explicitCheckFrameSource == null) {
                            explicitCheckFrameSource = new PartitionFrameSource();
                        }
                        partitionFrameStateFactory.readSource(state, explicitCheckFrameSource);
                        if (explicitCheckFrameSource.getKind() == PartitionFrameSource.REMOTE_PARQUET) {
                            return false;
                        }
                    }
                }
            }
            return true;
        }
    }

    /**
     * Copies the pinned catalog physical source of {@code state} into {@code target}.
     */
    public void readPartitionFrameSource(long state, PartitionFrameSource target) {
        synchronized (deltaStateLock) {
            if (partitionFrameStateFactory == null || state == 0) {
                target.clear();
                return;
            }
            partitionFrameStateFactory.readSource(state, target);
        }
    }

    /**
     * Returns whether the partition state factory uses explicit I/O for {@code state}.
     */
    public boolean isPartitionFrameStateExplicitIo(long state) {
        synchronized (deltaStateLock) {
            return state != 0 && partitionFrameStateFactory != null && partitionFrameStateFactory.isExplicitIo(state);
        }
    }

    /**
     * Returns whether the partition state factory uses direct I/O for {@code state}.
     */
    public boolean isPartitionFrameStateDirectIo(long state) {
        synchronized (deltaStateLock) {
            return state != 0 && partitionFrameStateFactory != null && partitionFrameStateFactory.isDirectIo(state);
        }
    }

    /**
     * Returns whether the files of a partition of this snapshot are not all in its directory: a delta
     * catalog names them, or cold storage serves them. Only the frames of this reader find its rows.
     */
    public boolean hasCatalogPartitions() {
        if (txFile.hasDeltaState()) {
            return true;
        }
        for (int i = 0; i < partitionCount; i++) {
            if (txFile.isPartitionRemotelyServed(i)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns whether reading this snapshot may yield fewer rows than its partitions
     * declare: a dedup table with delta partitions whose windows the binding could not
     * prove duplicate-free (see {@link PartitionFrameState#isExactRowCount(long, int)}).
     * Row-count shortcuts over declared spans (cursor sizes, skips, LIMIT clamps) must
     * not be taken while this is true; every such frame must be decoded to be counted.
     * Binds the delta partition states, exactly as counting their logical rows does.
     */
    public boolean hasInexactRowCount() {
        return hasInexactRowCount(0, partitionCount);
    }

    /**
     * {@link #hasInexactRowCount()} over partitions {@code [partitionLo, partitionHi)} only. Binds only the delta
     * partition states of that range, so a cursor confined to some partitions pays no catalog open for the others.
     */
    public boolean hasInexactRowCount(int partitionLo, int partitionHi) {
        if (!hasAnyDelta()) {
            return false;
        }
        // Recent cold partitions hold uncompacted Runs while older ones are typically compacted;
        // scan newest-to-oldest so an inexact tail short-circuits before opening older partitions.
        int deltaCount = partitionLo == 0 && partitionHi == partitionCount
                ? txFile.getPartitionDeltaCount()
                : Integer.MAX_VALUE;
        for (int i = partitionHi - 1; i >= partitionLo && deltaCount > 0; i--) {
            if (txFile.getPartitionHasDelta(i)) {
                deltaCount--;
                final long state = getOrOpenPartitionState(i);
                if (state != 0 && partitionFrameStateFactory.hasInexactRowCount(state)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Returns whether any partition may be Parquet. A Delta partition counts as possibly
     * Parquet, because resolving its base format needs catalog I/O that a compile must not pay.
     */
    public boolean hasParquetPartitions() {
        return hasParquetPartitions || hasAnyDelta();
    }

    @TestOnly
    public boolean hasPartitionFrameStates() {
        return partitionFrameStates != null;
    }

    public boolean isActive() {
        return txnAcquired;
    }

    public boolean isColumnCached(int columnIndex) {
        return symbolMapReaders.getQuick(columnIndex).isCached();
    }

    public boolean isOpen() {
        return tempMem8b != 0;
    }

    @TestOnly
    public boolean isParquetMetaReaderOpen() {
        return parquetMetaReader.isOpen();
    }

    @TestOnly
    public boolean isPartitionFrameStateOpen(int partitionIndex) {
        return getOpenPartitionState(partitionIndex) != 0;
    }

    @Override
    public StaticSymbolTable newSymbolTable(int columnIndex) {
        return getSymbolMapReader(columnIndex).newSymbolTableView();
    }

    /**
     * Opens one native column required by page-frame execution even when the
     * query's active-column set did not request it. Custom native decoders use
     * this to access base columns.
     */
    public void openPageFrameColumn(int partitionIndex, int columnIndex) {
        final int offset = partitionIndex * PARTITIONS_SLOT_SIZE;
        final long partitionSize = openPartitionInfo.getQuick(offset + PARTITIONS_SLOT_OFFSET_SIZE);
        if (partitionSize < 0 || getPartitionFormat(partitionIndex) != PartitionFormat.NATIVE) {
            throw CairoException.critical(0)
                    .put("cannot open page-frame native column [partitionIndex=").put(partitionIndex)
                    .put(", columnIndex=").put(columnIndex).put(']');
        }
        final int columnBase = getColumnBase(partitionIndex);
        final int primaryIndex = getPrimaryColumnIndex(columnBase, columnIndex);
        if (isColumnOpen(primaryIndex, metadata.getColumnType(columnIndex))) {
            return;
        }
        final long fileRowCount = getFileRowCount(partitionIndex, partitionSize);
        if (columns.getQuick(primaryIndex) == NullMemoryCMR.INSTANCE
                && getColumnFileTop(getPartitionTimestampByIndex(partitionIndex), columnIndex, fileRowCount) >= fileRowCount) {
            columnTops.setQuick(columnBase / 2 + columnIndex, fileRowCount);
            return;
        }
        final long nameTxn = openPartitionInfo.getQuick(offset + PARTITIONS_SLOT_OFFSET_NAME_TXN);
        final ReaderScanProfile profile = snapshotOpenProfile();
        try {
            pathGenNativePartition(partitionIndex, nameTxn);
            reloadColumnAt(
                    partitionIndex,
                    path,
                    columns,
                    columnTops,
                    indexes,
                    columnBase,
                    columnIndex,
                    fileRowCount,
                    profile,
                    true
            );
        } catch (Throwable th) {
            closePartitionColumn(columnBase, columnIndex);
            throw th;
        } finally {
            path.trimTo(rootLen);
        }
    }

    /**
     * Opens given partition for reading. Native partitions become immediately readable
     * after this call through mapped memory. For Parquet partitions, the file is open
     * for read with fd available via {@link #getParquetAddr(int)}} call.
     *
     * @param partitionIndex partition index
     * @return partition size in rows
     */
    public long openPartition(int partitionIndex) {
        return sharedPartitions == null ? openPartitionIfNeeded(partitionIndex) : sharedPartitions.openPartition(partitionIndex);
    }

    public boolean hasSharedPartitions() {
        return sharedPartitions != null;
    }

    /**
     * Opens a native partition using caller-owned {@code workerPath} outside the snapshot lock whenever the
     * partition is a plain unopened native partition, enabling parallel partition open across batch drivers.
     */
    public long openPartitionNativeParallel(int partitionIndex, Path workerPath, int workerRootLen) {
        if (sharedPartitions != null) {
            return sharedPartitions.openPartitionNativeParallel(partitionIndex, workerPath, workerRootLen);
        }
        synchronized (this) {
            return openPartitionIfNeeded(partitionIndex);
        }
    }

    /**
     * Populates caller-owned {@code workerPath} with this table's root directory and returns its root length.
     */
    public int initWorkerPath(Path workerPath) {
        workerPath.of(configuration.getDbRoot()).concat(tableToken.getDirName());
        return workerPath.size();
    }

    boolean canOpenNativePartitionParallel(int partitionIndex) {
        return !hasAnyDelta()
                && (txFile.getPartitionCount() >= 2 || txFile.getTransientRowCount() > 0)
                && !txFile.isPartitionParquet(partitionIndex)
                && !txFile.isPartitionComposite(partitionIndex)
                && openPartitionInfo.getQuick(partitionIndex * PARTITIONS_SLOT_SIZE + PARTITIONS_SLOT_OFFSET_SIZE) == -1;
    }

    long openNativePartitionFilesParallel(int partitionIndex, Path workerPath, int workerRootLen, ReaderScanProfile profile) {
        final int offset = partitionIndex * PARTITIONS_SLOT_SIZE;
        final long partitionNameTxn = txFile.getPartitionNameTxn(partitionIndex);
        final long columnVersion = columnVersionReader.getMaxPartitionVersion(getPartitionTimestamp(partitionIndex));
        try {
            workerPath.trimTo(workerRootLen);
            formatNativePartitionDirName(partitionIndex, workerPath.slash(), partitionNameTxn);
            if (ff.exists(workerPath.$())) {
                final long partitionSize = getPartitionRowCountFromMetadata(partitionIndex);
                if (partitionSize > -1) {
                    LOG.debug()
                            .$("open partition [path=").$substr(dbRootSize, workerPath)
                            .$(", rowCount=").$(partitionSize)
                            .$(", partitionIndex=").$(partitionIndex)
                            .$(", partitionCount=").$(partitionCount)
                            .$(", format=native")
                            .I$();
                    openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_NAME_TXN, partitionNameTxn);
                    openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_COLUMN_VERSION, columnVersion);
                    openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_FORMAT, PartitionFormat.NATIVE);
                    openPartitionColumns(partitionIndex, workerPath, getColumnBase(partitionIndex), partitionSize, profile);
                }
                return partitionSize;
            }
            LOG.error().$("open partition failed, partition does not exist on the disk [path=").$(workerPath).I$();
            if (PartitionBy.isPartitioned(getPartitionedBy())) {
                CairoException exception = CairoException.critical(0).put("Partition '");
                formatErrorPartitionDirName(partitionIndex, exception.message);
                exception.put("' does not exist in table '")
                        .put(tableToken.getTableName())
                        .put("' directory. Run [ALTER TABLE ").put(tableToken.getTableName()).put(" FORCE DROP PARTITION LIST '");
                formatErrorPartitionDirName(partitionIndex, exception.message);
                exception.put("'] to repair the table or the database from the backup.");
                throw exception;
            }
            throw CairoException.critical(0).put("Table '").put(tableToken.getTableName())
                    .put("' data directory does not exist on the disk at ")
                    .put(workerPath)
                    .put(". Restore data on disk or drop the table.");
        } catch (Throwable th) {
            closePartitionColumns(getColumnBase(partitionIndex));
            openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_SIZE, -1);
            openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_ACTIVE_COLUMNS_OPEN, 0);
            throw th;
        } finally {
            workerPath.trimTo(workerRootLen);
        }
    }

    void finishNativePartitionParallel(int partitionIndex, long partitionSize) {
        if (partitionSize > -1) {
            final int offset = partitionIndex * PARTITIONS_SLOT_SIZE;
            openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_SIZE, partitionSize);
            openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_ACTIVE_COLUMNS_OPEN, 1);
            openPartitionCount++;
        }
    }

    protected void onPartitionOpened(int partitionIndex) {
    }

    public @Nullable TableReaderSnapshot getSharedPartitions() {
        return privateSnapshot != null ? privateSnapshot.snapshot : sharedPartitions;
    }

    /**
     * Lets go of a reader that a frame cursor, or a scan that reads the column files itself, took from its factory.
     */
    public void releaseFrameCursor() {
        if (privateSnapshot != null) {
            privateSnapshot.release();
        } else if (sharedPartitions != null) {
            sharedPartitions.close();
        } else {
            close();
        }
    }

    ParquetPartitionDecoder initParquetPartitionDecoder(int partitionIndex) {
        final ParquetPartitionDecoder decoder = getOrCreatePartitionDecoder(partitionIndex);
        long parquetMetaAddr = getParquetMetadataAddr(partitionIndex);
        long parquetMetaSize = getParquetMetadataSize(partitionIndex);
        long parquetAddr = getParquetAddr(partitionIndex);
        // Partition is already open (called from getAndInitParquetPartitionDecoder or TableReaderSnapshot.openPartition);
        // read size directly from the open state instead of getParquetFileSize() to avoid reentering openPartition().
        final long state = getOpenPartitionState(partitionIndex);
        long parquetSize = state != 0 ? PartitionFrameState.getParquetFileSize(state) : txFile.getPartitionParquetFileSize(partitionIndex);
        if (decoder.getParquetMetaAddr() != parquetMetaAddr || decoder.getParquetMetaSize() != parquetMetaSize) {
            final long timestamp = getPartitionTimestamp(partitionIndex);
            if (state != 0 && parquetAddr != 0) {
                parquetMetaReader.of(parquetMetaAddr, parquetMetaSize);
                try {
                    parquetMetaReader.resolveLastFooter(false);
                    decoder.of(parquetMetaReader, parquetAddr, parquetSize, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                } finally {
                    parquetMetaReader.clear();
                }
            } else if (state != 0 && partitionFrameStateFactory != null && partitionFrameStateFactory.isExplicitIo(state)) {
                if (partitionFrameSource == null) {
                    partitionFrameSource = new PartitionFrameSource();
                }
                partitionFrameStateFactory.readSource(state, partitionFrameSource);
                final boolean isRemoteBase = partitionFrameSource.getKind() == PartitionFrameSource.REMOTE_PARQUET;
                final long partitionNameTxn = partitionFrameSource.getPartitionNameTxn();
                final int metadataSlot = partitionFrameSource.getMetadataSlot();
                final boolean isRemoteSource = isRemoteBase || (txFile.isPartitionRemote(partitionIndex)
                        && partitionNameTxn == txFile.getPartitionNameTxn(partitionIndex)
                        && metadataSlot == 0 && parquetSize == txFile.getPartitionParquetFileSize(partitionIndex));
                if (!isRemoteSource) {
                    path.trimTo(rootLen);
                    try {
                        pathGenParquetPartition(partitionIndex, partitionNameTxn);
                        parquetMetaReader.of(parquetMetaAddr, parquetMetaSize);
                        try {
                            parquetMetaReader.resolveLastFooter(false);
                            decoder.ofLocalFile(
                                    parquetMetaReader,
                                    ff,
                                    path,
                                    parquetSize,
                                    partitionFrameStateFactory.isDirectIo(state),
                                    MemoryTag.NATIVE_PARQUET_PARTITION_DECODER
                            );
                        } finally {
                            parquetMetaReader.clear();
                        }
                    } finally {
                        path.trimTo(rootLen);
                    }
                } else {
                    decoder.of(parquetMetaAddr, parquetMetaSize, parquetAddr, parquetSize,
                            tableToken, partitionBy, timestampType, timestamp,
                            MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, state);
                }
            } else {
                decoder.of(parquetMetaAddr, parquetMetaSize, parquetAddr, parquetSize,
                        tableToken, partitionBy, timestampType, timestamp,
                        MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, state);
            }
            // Populate the shared Arc<JniParquetMetaReader> handle once on the TableReader's decoder so
            // worker copies created via ParquetPartitionDecoder.of(other) retain it without re-parsing _pm.
            if (decoder.metadata().isOpen()) {
                decoder.metadata().getOrCreateNativeReaderPtr();
            }
        }
        return decoder;
    }

    int markAllOpenPartitionsReady() {
        if (hasCatalogPartitions() || hasAnyDelta() || openPartitionCount != partitionCount) {
            return OPEN_NONE;
        }
        boolean isAllNative = true;
        for (int p = 0; p < partitionCount; p++) {
            final int offset = p * PARTITIONS_SLOT_SIZE;
            if (openPartitionInfo.getQuick(offset + PARTITIONS_SLOT_OFFSET_SIZE) == -1
                    || txFile.isPartitionComposite(p)) {
                return OPEN_NONE;
            }
            final long format = openPartitionInfo.getQuick(offset + PARTITIONS_SLOT_OFFSET_FORMAT);
            if (format == PartitionFormat.NATIVE) {
                if (openPartitionInfo.getQuick(offset + PARTITIONS_SLOT_OFFSET_ACTIVE_COLUMNS_OPEN) != 0) {
                    continue;
                }
                final int columnBase = getColumnBase(p);
                for (int c = 0; c < columnCount; c++) {
                    if (hasActiveColumns && !activeColumns.get(c)) {
                        continue;
                    }
                    if (!isColumnOpen(getPrimaryColumnIndex(columnBase, c), metadata.getColumnType(c))) {
                        return OPEN_NONE;
                    }
                }
                openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_ACTIVE_COLUMNS_OPEN, 1);
            } else if (format == PartitionFormat.PARQUET) {
                isAllNative = false;
                if (openPartitionInfo.getQuick(offset + PARTITIONS_SLOT_OFFSET_ACTIVE_COLUMNS_OPEN) == 0) {
                    return OPEN_NONE;
                }
                final long parquetAddr = getParquetAddr(p);
                final long parquetMetaAddr = getParquetMetadataAddr(p);
                final long parquetMetaSize = getParquetMetadataSize(p);
                final long parquetSize = txFile.getPartitionParquetFileSize(p);
                if (parquetAddr == 0 || parquetMetaAddr == 0 || parquetMetaSize <= 0 || parquetSize <= 0) {
                    return OPEN_NONE;
                }
                final ParquetPartitionDecoder decoder = parquetMetaDecoders.getQuick(p);
                if (decoder == null
                        || decoder.getParquetMetaAddr() != parquetMetaAddr
                        || decoder.getParquetMetaSize() != parquetMetaSize
                        || decoder.getParquetAddr() != parquetAddr
                        || decoder.getParquetSize() != parquetSize) {
                    return OPEN_NONE;
                }
            } else {
                return OPEN_NONE;
            }
        }
        return isAllNative ? OPEN_ALL_NATIVE : OPEN_ALL_LOCAL;
    }

    void releaseFrameCursor(Throwable primary) {
        try {
            releaseFrameCursor();
        } catch (Throwable th) {
            Misc.foldCleanupFailure(primary, th);
        }
    }

    protected long openPartitionIfNeeded(int partitionIndex) {
        final ReaderScanProfile profile = snapshotOpenProfile();
        getOrOpenPartitionState(partitionIndex);
        final long size = getPartitionRowCount(partitionIndex);
        if (size != -1) {
            final int offset = partitionIndex * PARTITIONS_SLOT_SIZE;
            if (openPartitionInfo.getQuick(offset + PARTITIONS_SLOT_OFFSET_ACTIVE_COLUMNS_OPEN) == 0) {
                openMissingColumnsInPartition(partitionIndex, offset, size, profile);
            }
            return size;
        }
        return openPartition0(partitionIndex, profile);
    }

    public void readDeltaStats(int partitionIndex, PartitionDeltaStats target) {
        final long state = getOrOpenPartitionState(partitionIndex);
        if (state == 0) {
            target.of(getPartitionRowCountFromMetadata(partitionIndex), Long.MAX_VALUE, Long.MIN_VALUE);
            target.getBaseSource().clear();
        } else {
            partitionFrameStateFactory.readStats(state, target);
            partitionFrameStateFactory.readSource(state, target.getBaseSource());
        }
    }

    public boolean reload() {
        final boolean wasActive = txnAcquired;
        if (acquireTxn()) {
            return false;
        }
        if (wasActive && partitionOverwriteControl != null) {
            // readTxnSlow() releases the old txn in the scoreboard; drop the old partition sizes first,
            // or the control flags a writer that legitimately appends once the scoreboard allows it
            partitionOverwriteControl.releasePartitions(this);
        }
        try {
            destroyPartitionFrameStates();
            reloadSlow(true);
            // partition reload will apply truncate if necessary
            // applyTruncate for non-partitioned tables only
            reconcileOpenPartitions(txPartitionVersion, txColumnVersion, txTruncateVersion);

            // Save transaction details which impact the reloading.
            // Do not rely on txReader, it can be reloaded outside this method.
            txPartitionVersion = txFile.getPartitionTableVersion();
            txColumnVersion = txFile.getColumnVersion();
            txTruncateVersion = txFile.getTruncateVersion();
            if (wasActive && partitionOverwriteControl != null) {
                partitionOverwriteControl.acquirePartitions(this);
            }

            // Useful for debugging
            // assert DebugUtils.reconcileColumnTops(PARTITIONS_SLOT_SIZE, openPartitionInfo, columnVersionReader, this);
            return true;
        } catch (Throwable e) {
            releaseTxn();
            throw e;
        }
    }

    public void setActiveColumns(@Nullable IntList columnIndexes) {
        setActiveColumns(columnIndexes, -1);
    }

    public void setActiveColumns(@Nullable IntList columnIndexes, int requiredColumnIndex) {
        resetAllColumnsOpenFlag();

        if (columnIndexes == null || columnIndexes.size() == 0) {
            hasActiveColumns = false;
            return;
        }
        activeColumns.clear();
        int distinctCount = 0;
        for (int i = 0, n = columnIndexes.size(); i < n; i++) {
            if (!activeColumns.getAndSet(columnIndexes.getQuick(i))) {
                distinctCount++;
            }
        }
        if (requiredColumnIndex > -1 && !activeColumns.getAndSet(requiredColumnIndex)) {
            distinctCount++;
        }
        // When all columns are referenced, skip per-column BitSet checks
        // in openPartitionColumns().
        hasActiveColumns = distinctCount < columnCount;
    }

    /**
     * Restricts partition column opens to at most {@code requiredColumnIndex} (or no columns at all when {@code -1}),
     * keeping {@code hasActiveColumns} enabled so covering and metadata-only index scans avoid opening base files.
     */
    public void setActiveColumnsNone(int requiredColumnIndex) {
        resetAllColumnsOpenFlag();
        activeColumns.clear();
        if (requiredColumnIndex > -1) {
            activeColumns.set(requiredColumnIndex);
        }
        hasActiveColumns = true;
    }

    public void setMemoryTracker(@Nullable MemoryTracker memoryTracker) {
        if (this.memoryTracker != memoryTracker && partitionFrameStateFactory != null) {
            partitionFrameStateFactory.releaseQueryMemory();
        }
        this.memoryTracker = memoryTracker;
    }

    /**
     * Sets the scan profile for the current checkout. See {@link ReaderScanProfile}
     * for the meaning of each value. Reset to {@link ReaderScanProfile#DEFAULT}
     * by {@link #goPassive()} on every pool return, so the profile is always
     * a per-checkout decision.
     *
     * @param profile the profile to adopt for the current checkout (non-null)
     */
    public void setScanProfile(ReaderScanProfile profile) {
        synchronized (scanProfileLock) {
            this.scanProfile = profile;
        }
    }

    public long size() {
        return rowCount;
    }

    public void updateTableToken(TableToken tableToken) {
        this.tableToken = tableToken;
        this.metadata.updateTableToken(tableToken);
    }

    private static int getColumnBits(int columnCount) {
        return Math.max(Numbers.msb(Numbers.ceilPow2(columnCount) * 2), 0);
    }

    private static boolean growColumn(MemoryCMRDetachedImpl mem1, MemoryCMRDetachedImpl mem2, int columnType, long rowCount) {
        if (rowCount > 0) {
            if (ColumnType.isVarSize(columnType)) {
                if (mem2 == null) {
                    return false;
                }

                // Extend aux memory
                ColumnTypeDriver columnTypeDriver = ColumnType.getDriver(columnType);
                long newSize = columnTypeDriver.getAuxVectorSize(rowCount);
                if (!mem2.tryChangeSize(newSize)) {
                    return false;
                }

                // Extend data memory
                long dataSize = columnTypeDriver.getDataVectorSizeAt(mem2.addressOf(0), rowCount - 1);
                if (mem1 != null) {
                    // because of dedup, the size of var data can grow or shrink
                    return mem1.tryChangeSize(dataSize);
                } else {
                    // dataSize can be 0 in case when it's a varchar column and all the values are inlined
                    // The data memory was not open, but now we need to open it. Mark the partition as not reloaded by returning false
                    return dataSize == 0;
                }
            } else {
                if (mem1 == null) {
                    return false;
                }

                return mem1.tryChangeSize(rowCount << ColumnType.pow2SizeOf(columnType));
            }
        }
        return true;
    }

    private boolean acquireTxn() {
        if (!txnAcquired) {
            try {
                final long seqTxn = txFile.getSeqTxn();
                if (txnScoreboard.acquireTxn(id, txn, seqTxn)) {
                    txnAcquired = true;
                    txnScoreboardSeqTxn = seqTxn;
                } else {
                    return false;
                }
            } catch (CairoException ex) {
                // Scoreboard can be over allocated
                LOG.critical().$("cannot lock txn in scoreboard [table=").$(tableToken)
                        .$(", txn=").$(txn)
                        .$(", error=").$safe(ex.getFlyweightMessage())
                        .I$();
                throw ex;
            }
        }

        // txFile can also be reloaded in goPassive->checkSchedulePurgeO3Partitions
        // if txFile txn doesn't match reader txn, reader has to be slow reloaded
        if (txn == txFile.getTxn()) {
            // We have to be sure the last txn is acquired in Scoreboard
            // otherwise the writer can delete partition version files
            // between reading txn file and acquiring txn in the Scoreboard.
            Unsafe.loadFence();
            return txFile.getVersion() == txFile.unsafeReadVersion();
        }
        return false;
    }

    /**
     * Fails the query when the index of {@code columnIndex} on a parquet partition does not cover the partition's
     * data. QuestDB 9.3.4 - 10.0.1 merged O3 rows into parquet partitions without resetting the column tops in
     * {@code _cv}, and built the index from that stale top: rows inside it are missing from the index (and from the
     * covered values of a covering index), and the index readers answer them as NULL. {@code PartitionCompactionScanJob}
     * repairs such a partition: it rebuilds its indexes and zeroes the stale tops.
     * <p>
     * Lazy and per partition: runs on the first index use of the partition, checks every indexed column of it, and
     * remembers a clean result against the {@code _cv} version and the parquet file size. Only the {@code _pm}
     * statistics are read - a column must hold nothing but NULLs inside its top.
     */
    private void checkParquetIndexes(int partitionIndex, int columnIndex) {
        final int offset = partitionIndex * PARTITIONS_SLOT_SIZE;
        final long columnVersion = columnVersionReader.getVersion();
        final long parquetFileSize = txFile.getPartitionParquetFileSize(partitionIndex);
        if (openPartitionInfo.getQuick(offset + PARTITIONS_SLOT_OFFSET_INDEX_CHECK_CV) == columnVersion
                && openPartitionInfo.getQuick(offset + PARTITIONS_SLOT_OFFSET_INDEX_CHECK_PARQUET_SIZE) == parquetFileSize) {
            return;
        }

        final long partitionTimestamp = txFile.getPartitionTimestampByIndex(partitionIndex);
        long partitionRowCount = getPartitionRowCount(partitionIndex);
        if (partitionRowCount < 0) {
            partitionRowCount = getPartitionRowCountFromMetadata(partitionIndex);
        }
        boolean allValid = true;
        parquetMetaReader.of(getParquetMetadataAddr(partitionIndex), getParquetMetadataSize(partitionIndex));
        try {
            if (!parquetMetaReader.resolveFooter(parquetFileSize)) {
                throw CairoException.critical(0).put("invalid _pm file: failed to resolve footer [table=")
                        .put(tableToken.getTableName()).put(", parquetFileSize=").put(parquetFileSize).put(']');
            }
            for (int i = 0; i < columnCount; i++) {
                if (!metadata.isColumnIndexed(i)) {
                    continue;
                }
                int staleColumnIndex = hasDataInsideColumnTop(partitionTimestamp, partitionRowCount, i) ? i : -1;
                final IntList coveredWriterIndices = metadata.getColumnMetadata(i).getCoveringColumnIndices();
                if (coveredWriterIndices != null) {
                    for (int c = 0, n = coveredWriterIndices.size(); c < n && staleColumnIndex < 0; c++) {
                        final int coveredColumnIndex = getColumnIndexByWriterIndex(coveredWriterIndices.getQuick(c));
                        if (coveredColumnIndex > -1 && hasDataInsideColumnTop(partitionTimestamp, partitionRowCount, coveredColumnIndex)) {
                            staleColumnIndex = coveredColumnIndex;
                        }
                    }
                }
                if (staleColumnIndex > -1) {
                    if (i == columnIndex) {
                        final CairoException e = CairoException.critical(0).put("index does not cover parquet partition data");
                        // A cold partition has no local data to rebuild the index from
                        if (!txFile.isPartitionRemotelyServed(partitionIndex)) {
                            e.put(", rebuild it with ALTER TABLE ")
                                    .put(tableToken.getTableName())
                                    .put(" FORCE REINDEX PARQUET PARTITION LIST '");
                            formatErrorPartitionDirName(partitionIndex, e.message);
                            e.put('\'');
                        }
                        e.put(" [table=")
                                .put(tableToken.getTableName())
                                .put(", partition=");
                        formatErrorPartitionDirName(partitionIndex, e.message);
                        e.put(", index=").put(metadata.getColumnName(i))
                                .put(", column=").put(metadata.getColumnName(staleColumnIndex))
                                .put(']');
                        throw e;
                    }
                    allValid = false;
                }
            }
        } finally {
            parquetMetaReader.clear();
        }
        if (allValid) {
            openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_INDEX_CHECK_CV, columnVersion);
            openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_INDEX_CHECK_PARQUET_SIZE, parquetFileSize);
        }
    }

    private void checkSchedulePurgeO3Partitions() {
        // In scoreboard V2, it is cheap to check that the txn released is not the max txn,
        // do it as a first step before more expensive checks.
        if (txnScoreboard.isOutdated(txn)) {
            long partitionTableVersion = txFile.getPartitionTableVersion();
            // In scoreboard V2 isTxnAvailable(txn) can be relatively expensive. We do this check at the end.
            if (txFile.unsafeLoadAll() && txFile.getPartitionTableVersion() > partitionTableVersion && txnScoreboard.isTxnAvailable(txn)) {
                // The last lock for this txn is released, and this is not the latest txn number
                // Schedule a job to clean up partition versions this reader may hold
                if (TableUtils.schedulePurgeO3Partitions(messageBus, tableToken, timestampType, partitionBy)) {
                    return;
                }

                LOG.error()
                        .$("could not queue purge partition task, queue is full [")
                        .$("table=").$(tableToken)
                        .$(", txn=").$(txn)
                        .$(']').$();
            }
        }
    }

    private void close0(boolean callGoPassive) {
        if (isOpen()) {
            Throwable failure = null;
            if (callGoPassive) {
                try {
                    goPassive();
                } catch (Throwable th) {
                    failure = th;
                }
            }
            if (isActive()) {
                try {
                    if (partitionOverwriteControl != null) {
                        partitionOverwriteControl.releasePartitions(this);
                    }
                    releaseTxn();
                } catch (Throwable releaseFailure) {
                    failure = Misc.foldCleanupFailure(failure, releaseFailure);
                }
            }
            try {
                freeSymbolMapReaders();
                freeIndexCache();
                Misc.free(metadata);
                Misc.free(txFile);
                freeColumns();
                freeParquetPartitions();
                parquetMetaReader.clear();
                freeTempMem();
                Misc.free(txnScoreboard);
                Misc.free(path);
                Misc.free(columnVersionReader);
                partitionGeometry = Misc.free(partitionGeometry);
                LOG.debug().$("closed [table=").$(tableToken).I$();
            } catch (Throwable closeFailure) {
                failure = Misc.foldCleanupFailure(failure, closeFailure);
            }
            CairoException.rethrowCleanupFailure(failure);
        }
    }

    private void closeDeletedPartition(int partitionIndex) {
        final int offset = partitionIndex * PARTITIONS_SLOT_SIZE;
        long partitionTimestamp = openPartitionInfo.getQuick(offset);
        long partitionSize = openPartitionInfo.getQuick(offset + PARTITIONS_SLOT_OFFSET_SIZE);
        closePartitionResources(partitionIndex, offset);
        if (partitionSize > -1) {
            openPartitionCount--;
        }
        int columnBase = getColumnBase(partitionIndex);
        int baseIndex = getPrimaryColumnIndex(columnBase, 0);
        int newBaseIndex = getPrimaryColumnIndex(getColumnBase(partitionIndex + 1), 0);
        columns.remove(baseIndex, newBaseIndex - 1);
        indexes.remove(baseIndex, newBaseIndex - 1);

        int colTopStart = columnBase / 2;
        int columnSlotSize = getColumnBase(1);
        columnTops.removeIndexBlock(colTopStart, columnSlotSize / 2);

        Misc.free(parquetMetaDecoders.get(partitionIndex));
        destroyPartitionFrameState(partitionIndex);
        Misc.free(parquetMetadataPartitions.get(partitionIndex));
        Misc.free(parquetPartitions.get(partitionIndex));
        parquetMetaDecoders.remove(partitionIndex);
        if (partitionFrameStates != null) {
            partitionFrameStates.removeIndexBlock(partitionIndex * PARTITION_STATES_SLOT_SIZE, PARTITION_STATES_SLOT_SIZE);
        }
        parquetMetadataPartitions.remove(partitionIndex);
        parquetPartitions.remove(partitionIndex);
        openPartitionInfo.removeIndexBlock(offset, PARTITIONS_SLOT_SIZE);
        LOG.info().$("closed deleted partition [table=").$(tableToken)
                .$(", ts=").$ts(ColumnType.getTimestampDriver(timestampType), partitionTimestamp)
                .$(", partitionIndex=").$(partitionIndex)
                .I$();
        partitionCount--;
    }

    private void closeHistoricalColumns(int partitionIndex) {
        for (int i = historicalColumns.size() - 1; i >= 0; i--) {
            if (historicalColumns.getQuick(i).partitionIndex() == partitionIndex) {
                Misc.free(historicalColumns.getQuick(i));
                historicalColumns.remove(i);
            }
        }
    }

    private void closeIndexReader(int base, int columnIndex) {
        int index = getPrimaryColumnIndex(base, columnIndex);
        Misc.free(indexes.getQuick(index));
        Misc.free(indexes.getQuick(index + 1));
    }

    private void closeParquetPartition(int partitionIndex) {
        Misc.free(parquetMetaDecoders.getQuick(partitionIndex));
        parquetMetaDecoders.setQuick(partitionIndex, null);
        Misc.free(parquetMetadataPartitions.getQuick(partitionIndex));
        final MemoryCMR mem = parquetPartitions.getQuick(partitionIndex);
        final int dontneed = ff.getPosixMadvDontneed();
        if (effectiveCloseProfile() != ReaderScanProfile.DEFAULT
                && dontneed != -1
                && mem instanceof MemoryCMRImpl cmr
                && cmr.hasMadviseOpts()
                && cmr.size() > 0) {
            ff.madvise(cmr.addressOf(0), cmr.size(), dontneed);
        }
        Misc.free(mem);
        int columnBase = getColumnBase(partitionIndex);
        for (int i = 0; i < columnCount; i++) {
            closeIndexReader(columnBase, i);
        }
    }

    private void closePartition(int partitionIndex) {
        final int offset = partitionIndex * PARTITIONS_SLOT_SIZE;
        long partitionTimestamp = openPartitionInfo.getQuick(offset);
        long partitionSize = openPartitionInfo.getQuick(offset + PARTITIONS_SLOT_OFFSET_SIZE);
        closePartitionResources(partitionIndex, offset);
        LOG.info().$("closed partition [path=").$substr(dbRootSize, path)
                .$(", timestamp=").$ts(ColumnType.getTimestampDriver(timestampType), partitionTimestamp)
                .I$();
        if (partitionSize > -1) {
            openPartitionCount--;
        }
    }

    private void closePartitionColumn(int base, int columnIndex) {
        int index = getPrimaryColumnIndex(base, columnIndex);
        final int dontneed = ff.getPosixMadvDontneed();
        if (effectiveCloseProfile() != ReaderScanProfile.DEFAULT && dontneed != -1) {
            MemoryCMR mem = columns.get(index);
            if (mem instanceof MemoryCMRImpl cmr && cmr.hasMadviseOpts() && cmr.size() > 0) {
                ff.madvise(cmr.addressOf(0), cmr.size(), dontneed);
            }
            mem = columns.get(index + 1);
            if (mem instanceof MemoryCMRImpl cmr && cmr.hasMadviseOpts() && cmr.size() > 0) {
                ff.madvise(cmr.addressOf(0), cmr.size(), dontneed);
            }
        }
        Misc.free(columns.get(index));
        Misc.free(columns.get(index + 1));
        closeIndexReader(base, columnIndex);
    }

    private void closePartitionColumns(int columnBase) {
        for (int i = 0; i < columnCount; i++) {
            closePartitionColumn(columnBase, i);
        }
    }

    private void closePartitionResources(int partitionIndex, int offset) {
        closeHistoricalColumns(partitionIndex);
        // we will call this method even if partition has been closed already, or it doesn't exist,
        // hence we ignore the "unknown" format
        final byte format = getPartitionFormat(partitionIndex);
        switch (format) {
            case PartitionFormat.PARQUET:
                closeParquetPartition(partitionIndex);
                break;
            case PartitionFormat.NATIVE:
                int columnBase = getColumnBase(partitionIndex);
                closePartitionColumns(columnBase);
                // A partition that transitioned from PARQUET to NATIVE still has
                // parquet resources (data.parquet mmap, _pm mmap, decoder) that
                // must be released. The format slot is updated before this method
                // runs, so we cannot rely on it to decide cleanup.
                closeParquetPartition(partitionIndex);
                break;
            default:
                break;
        }
        openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_SIZE, -1);
        openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_ACTIVE_COLUMNS_OPEN, 0);
        setPartitionBaseId(partitionIndex, 0);
    }

    /**
     * Closes the partition's files when the transaction rewrote them, and otherwise returns how many file rows a
     * re-opened column of it must map - the partition's live file extent, the same number every other open path
     * uses (see {@link #getFileRowCount}). The live row count would leave every piece a merge parked at the tail off
     * the end of the mapping.
     *
     * @return the mapped row count, or -1 when the caller must re-open the partition from scratch
     */
    private long closeRewrittenPartitionFiles(int partitionIndex, int oldBase) {
        final int offset = partitionIndex * PARTITIONS_SLOT_SIZE;
        long partitionTs = openPartitionInfo.getQuick(offset);
        long existingPartitionNameTxn = openPartitionInfo.getQuick(offset + PARTITIONS_SLOT_OFFSET_NAME_TXN);
        // Resolve by TIMESTAMP: a metadata transition runs before reconcileOpenPartitions, so the reader's
        // partition index need not yet line up with the transaction's.
        final int txPartitionIndex = txFile.getPartitionIndex(partitionTs);
        long newNameTxn = txFile.getPartitionNameTxnByPartitionTimestamp(partitionTs);
        long newSize = txFile.getPartitionRowCountByTimestamp(partitionTs);
        // A partition mapped before its Delta catalog existed must reopen through the catalog's base, as
        // reconcileOpenPartitions0 closes it later. The name txn and the _txn row count do not show a base
        // compaction, and the retired native base's column files are gone by the time a column is remapped.
        final boolean isCatalogNew = txPartitionIndex > -1
                && txFile.getPartitionHasDelta(txPartitionIndex)
                && getPartitionBaseId(partitionIndex) == 0;
        if (existingPartitionNameTxn != newNameTxn || newSize < 0 || isCatalogNew) {
            LOG.debug().$("close outdated partition files [table=").$(tableToken).$(", ts=")
                    .$ts(ColumnType.getTimestampDriver(timestampType), partitionTs).$(", nameTxn=").$(newNameTxn).$();
            // Close all columns, partition is overwritten. Partition reconciliation process will re-open correct files
            if (getPartitionFormat(partitionIndex) == PartitionFormat.NATIVE) {
                for (int i = 0; i < columnCount; i++) {
                    closePartitionColumn(oldBase, i);
                }
            } else if (getPartitionFormat(partitionIndex) == PartitionFormat.PARQUET) {
                closeParquetPartition(partitionIndex);
            }
            openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_SIZE, -1);
            openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_ACTIVE_COLUMNS_OPEN, 0);
            openPartitionCount--;
            return -1;
        }
        //noinspection resource
        pathGenNativePartition(partitionIndex, existingPartitionNameTxn);
        return getFileRowCount(txPartitionIndex, newSize);
    }

    private void copyColumns(
            int fromBase,
            int fromColumnIndex,
            ObjList<MemoryCMR> toColumns,
            LongList toColumnTops,
            ObjList<IndexReader> toIndexReaders,
            int toBase,
            int toColumnIndex
    ) {
        final int fromIndex = getPrimaryColumnIndex(fromBase, fromColumnIndex);
        final int toIndex = getPrimaryColumnIndex(toBase, toColumnIndex);

        toColumns.setQuick(toIndex, columns.getAndSetQuick(fromIndex, null));
        toColumns.setQuick(toIndex + 1, columns.getAndSetQuick(fromIndex + 1, null));
        toColumnTops.setQuick(toBase / 2 + toColumnIndex, columnTops.getQuick(fromBase / 2 + fromColumnIndex));
        toIndexReaders.setQuick(toIndex, indexes.getAndSetQuick(fromIndex, null));
        toIndexReaders.setQuick(toIndex + 1, indexes.getAndSetQuick(fromIndex + 1, null));
    }

    private TableReaderMetadata copyMeta(TableReaderMetadata srcMeta) {
        TableReaderMetadata metadata = new TableReaderMetadata(configuration, tableToken);
        try {
            metadata.loadFrom(srcMeta);
            return metadata;
        } catch (Throwable th) {
            metadata.close();
            throw th;
        }
    }

    private boolean isColumnOpen(int primaryIndex, int columnType) {
        // A variable-size data vector may be empty while its aux vector is live, for example with inline VARCHARs.
        final int checkIndex = ColumnType.isVarSize(columnType) ? primaryIndex + 1 : primaryIndex;
        final MemoryCMR mem = columns.getQuick(checkIndex);
        return mem != null && mem != NullMemoryCMR.INSTANCE && mem.isOpen();
    }

    /**
     * Whether {@code reader} is one of the stand-in readers {@link #createIndexReaderAt}
     * installs for a partition that does not contain the indexed column at all. They
     * answer the NULL key with every row of the partition and hold no files, so they are
     * valid only while the column really is absent there.
     */
    private static boolean isStandInNullReader(IndexReader reader) {
        return reader instanceof IndexFwdNullReader || reader instanceof IndexBwdNullReader;
    }

    private IndexReader createIndexReaderAt(
            int globalIndex,
            int columnBase,
            int columnIndex,
            long columnNameTxn,
            int direction,
            long partitionTxn,
            boolean isColumnAbsent,
            long columnTop
    ) {
        IndexReader reader;
        if (!metadata.isColumnIndexed(columnIndex)) {
            throw CairoException.critical(0).put("Not indexed: ").put(metadata.getColumnName(columnIndex));
        }
        if (isColumnAbsent) {
            if (direction == IndexReader.DIR_BACKWARD) {
                reader = new IndexBwdNullReader(columnNameTxn, partitionTxn);
                indexes.setQuick(globalIndex, reader);
            } else {
                reader = new IndexFwdNullReader(columnNameTxn, partitionTxn);
                indexes.setQuick(globalIndex + 1, reader);
            }
        } else {
            int partitionIndex = getPartitionIndex(columnBase);
            Path path = pathGenNativePartition(partitionIndex, partitionTxn);
            try {
                final byte indexType = metadata.getColumnIndexType(columnIndex);
                final long partitionTimestamp = txFile.getPartitionTimestampByIndex(partitionIndex);
                reader = IndexFactory.createReader(
                        indexType,
                        direction,
                        configuration,
                        path,
                        metadata.getColumnName(columnIndex),
                        columnNameTxn,
                        partitionTxn,
                        columnTop,
                        metadata,
                        columnVersionReader,
                        partitionTimestamp,
                        txn
                );
                if (direction == IndexReader.DIR_BACKWARD) {
                    indexes.setQuick(globalIndex, reader);
                } else {
                    indexes.setQuick(globalIndex + 1, reader);
                }
            } finally {
                path.trimTo(rootLen);
            }
        }
        return reader;
    }

    private void createNewColumnList(int columnCount, TableReaderMetadataTransitionIndex transitionIndex, int columnCountShl) {
        LOG.debug().$("resizing columns file list [table=").$(tableToken).I$();
        int capacity = partitionCount << columnCountShl;
        final ObjList<MemoryCMR> toColumns = new ObjList<>(capacity + 2);
        final LongList toColumnTops = new LongList(capacity / 2);
        final ObjList<IndexReader> toIndexReaders = new ObjList<>(capacity);
        toColumns.setPos(capacity + 2);
        toColumns.setQuick(0, NullMemoryCMR.INSTANCE);
        toColumns.setQuick(1, NullMemoryCMR.INSTANCE);
        toColumnTops.setPos(capacity / 2);
        toIndexReaders.setPos(capacity + 2);
        int iterateCount = Math.max(columnCount, this.columnCount);

        for (int partitionIndex = 0; partitionIndex < partitionCount; partitionIndex++) {
            final int toBase = partitionIndex << columnCountShl;
            final int fromBase = partitionIndex << this.columnCountShl;

            try {
                long partitionRowCount = openPartitionInfo.getQuick(partitionIndex * PARTITIONS_SLOT_SIZE + PARTITIONS_SLOT_OFFSET_SIZE);
                if (partitionRowCount > -1 && (partitionRowCount = closeRewrittenPartitionFiles(partitionIndex, fromBase)) > -1) {
                    for (int i = 0; i < iterateCount; i++) {
                        if (transitionIndex.closeColumn(i)) {
                            closePartitionColumn(fromBase, i);
                        }

                        if (transitionIndex.replaceWithNew(i)) {
                            // new instance
                            reloadColumnAt(partitionIndex, path, toColumns, toColumnTops, toIndexReaders, toBase, i, partitionRowCount, ReaderScanProfile.DEFAULT);
                        } else {
                            final int fromColumnIndex = transitionIndex.getCopyFromIndex(i);
                            assert fromColumnIndex < this.columnCount;
                            copyColumns(fromBase, fromColumnIndex, toColumns, toColumnTops, toIndexReaders, toBase, i);
                        }
                    }
                }
            } catch (Throwable th) {
                closePartitionColumns(fromBase);
                openPartitionInfo.setQuick(partitionIndex * PARTITIONS_SLOT_SIZE + PARTITIONS_SLOT_OFFSET_SIZE, -1);
                Misc.freeObjListIfCloseable(toColumns);
                // copyColumns() moved these readers out of the indexes list, so nothing else frees them
                Misc.freeObjList(toIndexReaders, th);
                throw th;
            } finally {
                path.trimTo(rootLen);
            }
        }
        this.columns = toColumns;
        this.columnTops = toColumnTops;
        this.columnCountShl = columnCountShl;
        this.indexes = toIndexReaders;
    }

    private void destroyPartitionFrameState(int partitionIndex) {
        closeHistoricalColumns(partitionIndex);
        synchronized (deltaStateLock) {
            if (partitionFrameStates == null) {
                return;
            }
            final long state = getOpenPartitionState(partitionIndex);
            if (state != 0 && partitionFrameStateFactory != null) {
                partitionFrameStateFactory.destroy(state);
            }
            partitionFrameStates.setQuick(partitionIndex * PARTITION_STATES_SLOT_SIZE, 0);
        }
    }

    private void destroyPartitionFrameStates() {
        synchronized (deltaStateLock) {
            if (partitionFrameStateFactory == null || partitionFrameStates == null) {
                return;
            }
            for (int i = partitionFrameStatesLo, n = partitionCount; i < n; i++) {
                // Stores only to the slots that hold a state, so the walk reads the other slots only.
                if (getOpenPartitionState(i) != 0) {
                    if (getPartitionRowCount(i) >= 0) {
                        if (getPartitionFormat(i) == PartitionFormat.PARQUET) {
                            // The partition's shared base mapping outlives this snapshot. The decoder's
                            // native reader must not, so it rebinds from the next snapshot's header.
                            final ParquetPartitionDecoder decoder = parquetMetaDecoders.getQuick(i);
                            if (decoder != null) {
                                decoder.close();
                            }
                        } else {
                            // Native base columns are mapped by this reader, so they close with the pin.
                            closePartitionResources(i, i * PARTITIONS_SLOT_SIZE);
                            openPartitionCount--;
                        }
                    }
                    destroyPartitionFrameState(i);
                }
            }
            partitionFrameStatesLo = Integer.MAX_VALUE;
        }
    }

    private void formatErrorPartitionDirName(int partitionIndex, Utf16Sink sink) {
        TableUtils.setSinkForNativePartition(
                sink,
                timestampType,
                partitionBy,
                openPartitionInfo.getQuick(partitionIndex * PARTITIONS_SLOT_SIZE),
                -1
        );
    }

    private void formatNativePartitionDirName(int partitionIndex, Path sink, long nameTxn) {
        TableUtils.setPathForNativePartition(
                sink,
                timestampType,
                partitionBy,
                openPartitionInfo.getQuick(partitionIndex * PARTITIONS_SLOT_SIZE),
                nameTxn
        );
    }

    private void formatParquetPartitionFileName(int partitionIndex, Path sink, long nameTxn) {
        TableUtils.setPathForParquetPartition(
                sink,
                timestampType,
                partitionBy,
                openPartitionInfo.getQuick(partitionIndex * PARTITIONS_SLOT_SIZE),
                nameTxn
        );
    }

    private void freeColumns() {
        Misc.freeObjListAndClear(historicalColumns);
        Misc.freeObjList(columns);
    }

    private void freeIndexCache() {
        Misc.freeObjList(indexes);
    }

    private void freeParquetPartitions() {
        Misc.freeObjList(parquetMetaDecoders);
        destroyPartitionFrameStates();
        partitionFrameStateFactory = Misc.free(partitionFrameStateFactory);
        Misc.freeObjList(parquetMetadataPartitions);
        Misc.freeObjList(parquetPartitions);
    }

    private void freeSymbolMapReaders() {
        for (int i = 0, n = symbolMapReaders.size(); i < n; i++) {
            Misc.freeIfCloseable(symbolMapReaders.getQuick(i));
        }
        symbolMapReaders.clear();
    }

    private void freeTempMem() {
        if (tempMem8b != 0) {
            tempMem8b = Unsafe.free(tempMem8b, Long.BYTES, MemoryTag.NATIVE_TABLE_READER);
        }
    }

    private int getColumnIndexByWriterIndex(int writerIndex) {
        for (int i = 0; i < columnCount; i++) {
            if (metadata.getWriterIndex(i) == writerIndex) {
                return i;
            }
        }
        return -1;
    }

    private long getOpenPartitionState(int partitionIndex) {
        synchronized (deltaStateLock) {
            return partitionFrameStates != null ? partitionFrameStates.getQuick(partitionIndex * PARTITION_STATES_SLOT_SIZE) : 0;
        }
    }

    private ParquetPartitionDecoder getOrCreatePartitionDecoder(int partitionIndex) {
        ParquetPartitionDecoder decoder = parquetMetaDecoders.getQuick(partitionIndex);
        if (decoder == null) {
            decoder = configuration.newParquetPartitionDecoder();
            parquetMetaDecoders.setQuick(partitionIndex, decoder);
        }
        return decoder;
    }

    /**
     * Shares one pinned snapshot between index readers and lazy data-frame binding.
     */
    private long getOrOpenPartitionState(int partitionIndex) {
        synchronized (deltaStateLock) {
            final long existing = getOpenPartitionState(partitionIndex);
            if (existing != 0) {
                return existing;
            }
            if (!txFile.getPartitionHasDelta(partitionIndex)) {
                return 0;
            }
            if (partitionFrameStateFactory == null) {
                partitionFrameStateFactory = configuration.newPartitionFrameStateFactory(tableToken);
                if (partitionFrameStateFactory == null) {
                    return 0;
                }
            }
            final long state = partitionFrameStateFactory.open(this, partitionIndex, getSeqTxn());
            try {
                if (partitionFrameSource == null) {
                    partitionFrameSource = new PartitionFrameSource();
                }
                partitionFrameStateFactory.readSource(state, partitionFrameSource);
                final boolean isNative = partitionFrameSource.getKind() == PartitionFrameSource.NATIVE;
                if (!isNative && ((partitionFrameSource.getKind() != PartitionFrameSource.PARQUET
                        && partitionFrameSource.getKind() != PartitionFrameSource.REMOTE_PARQUET)
                        || partitionFrameSource.getMetadataCommittedBytes() <= 0)) {
                    throw CairoException.critical(0).put("invalid catalog physical source [partitionIndex=").put(partitionIndex)
                            .put(", kind=").put(partitionFrameSource.getKind())
                            .put(", metadataBytes=").put(partitionFrameSource.getMetadataCommittedBytes()).put(']');
                }
                final byte format = isNative ? PartitionFormat.NATIVE : PartitionFormat.PARQUET;
                if (isNative && columnVersionReader.getVersion() < partitionFrameSource.getColumnVersion()) {
                    throw CairoException.critical(0)
                            .put("native base column version is newer than reader [partitionIndex=").put(partitionIndex)
                            .put(", sourceVersion=").put(partitionFrameSource.getColumnVersion())
                            .put(", readerVersion=").put(columnVersionReader.getVersion()).put(']');
                }
                // A partition kept open from an earlier snapshot reopens when its base or folder changed.
                final int offset = partitionIndex * PARTITIONS_SLOT_SIZE;
                if (openPartitionInfo.getQuick(offset + PARTITIONS_SLOT_OFFSET_SIZE) > -1
                        && (getPartitionBaseId(partitionIndex) != PartitionFrameState.getBaseId(state)
                        || openPartitionInfo.getQuick(offset + PARTITIONS_SLOT_OFFSET_NAME_TXN) != partitionFrameSource.getPartitionNameTxn())) {
                    closePartition(partitionIndex);
                }
                openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_FORMAT, format);
                // A reader without Delta partitions holds no list.
                if (partitionFrameStates == null) {
                    partitionFrameStates = new LongList(partitionCount * PARTITION_STATES_SLOT_SIZE, 0);
                    partitionFrameStates.setAll(partitionCount * PARTITION_STATES_SLOT_SIZE, 0);
                }
            } catch (Throwable th) {
                partitionFrameStateFactory.destroy(state);
                throw th;
            }
            partitionFrameStates.setQuick(partitionIndex * PARTITION_STATES_SLOT_SIZE, state);
            partitionFrameStatesLo = Math.min(partitionFrameStatesLo, partitionIndex);
            return state;
        }
    }

    private long getPartitionBaseId(int partitionIndex) {
        return partitionFrameStates != null
                ? partitionFrameStates.getQuick(partitionIndex * PARTITION_STATES_SLOT_SIZE + PARTITION_STATES_SLOT_OFFSET_BASE_ID)
                : 0;
    }

    private long getPartitionTimestamp(int partitionIndex) {
        return openPartitionInfo.getQuick(partitionIndex * PARTITIONS_SLOT_SIZE);
    }

    /**
     * Returns the index reader cached in {@code slot} if the column that holds the slot now can reuse it. Otherwise
     * frees the reader, empties the slot and returns null, and the caller builds the right reader.
     * <p>
     * A cached reader can outlive its column: {@link #closeIndexReader} closes the readers of a closed partition or
     * column and keeps the objects, and a metadata reload moves the slots of open partitions only. A column dropped,
     * or an index type or column type changed, while a partition is closed leaves the slot with a reader built for
     * another column or index type. of() rebinds a closed reader to any column, but cannot change its kind: BITMAP
     * and POSTING readers open different files, and a stand-in null reader would answer the NULL key with every row
     * of a partition that now holds real values. So the reader must be the kind {@link #createIndexReaderAt} would
     * build now. A slot serves one direction for good, so only the kind can be wrong.
     */
    private IndexReader getReusableIndexReader(ObjList<IndexReader> indexReaders, int slot, int columnIndex, boolean isColumnAbsent) {
        final IndexReader reader = indexReaders.getQuick(slot);
        if (reader == null || (isColumnAbsent ? isStandInNullReader(reader) : IndexFactory.isReaderOf(metadata.getColumnIndexType(columnIndex), reader))) {
            return reader;
        }
        Misc.free(indexReaders.getAndSetQuick(slot, null));
        return null;
    }

    /**
     * Whether the parquet column holds a non-NULL value inside its {@code _cv} column top, judged from the {@code _pm}
     * null counts alone. A column the file does not carry is not judged.
     */
    private boolean hasDataInsideColumnTop(long partitionTimestamp, long partitionRowCount, int columnIndex) {
        final int parquetColumnIndex = parquetMetaReader.getColumnIndexById(metadata.getOriginalWriterIndex(columnIndex));
        if (parquetColumnIndex < 0) {
            return false;
        }
        long columnTop = columnVersionReader.getColumnTop(partitionTimestamp, metadata.getWriterIndex(columnIndex));
        if (columnTop < 0 || columnTop > partitionRowCount) {
            // the column is absent from the partition
            columnTop = partitionRowCount;
        }
        return parquetMetaReader.hasNonNullValuesInsideColumnTop(parquetColumnIndex, columnTop);
    }

    private boolean hasDelta(long partitionTimestamp) {
        final int partitionIndex = txFile.getPartitionIndex(partitionTimestamp);
        return partitionIndex > -1 && txFile.getPartitionHasDelta(partitionIndex);
    }

    /**
     * Whether a Delta partition reads the parquet base its {@code _txn} entry names, with the {@code _pm} footer
     * {@link #checkParquetIndexes} resolves. A base evicted or adopted through the catalog is not that one: its
     * index files were built from its own rows, and {@code _txn} still describes the partition it replaced.
     */
    private boolean isDeltaBaseTxnParquet(int partitionIndex) {
        if (!txFile.isPartitionParquet(partitionIndex) || getPartitionFormat(partitionIndex) != PartitionFormat.PARQUET) {
            return false;
        }
        final long state = getOrOpenPartitionState(partitionIndex);
        if (state == 0) {
            return false;
        }
        partitionFrameStateFactory.readSource(state, partitionFrameSource);
        return partitionFrameSource.getMetadataSlot() == 0
                && partitionFrameSource.getPartitionNameTxn() == txFile.getPartitionNameTxn(partitionIndex)
                && PartitionFrameState.getParquetFileSize(state) == txFile.getPartitionParquetFileSize(partitionIndex);
    }

    private void init() {
        txPartitionVersion = txFile.getPartitionTableVersion();
        txColumnVersion = txFile.getColumnVersion();
        txTruncateVersion = txFile.getTruncateVersion();

        columnCount = metadata.getColumnCount();
        columnCountShl = getColumnBits(columnCount);
        openSymbolMaps();
        partitionCount = txFile.getPartitionCount();

        int capacity = getColumnBase(partitionCount);
        parquetMetadataPartitions = new ObjList<>(partitionCount);
        parquetMetadataPartitions.setAll(partitionCount, NullMemoryCMR.INSTANCE);
        parquetPartitions = new ObjList<>(partitionCount);
        parquetPartitions.setAll(partitionCount, NullMemoryCMR.INSTANCE);
        parquetMetaDecoders = new ObjList<>(partitionCount);
        parquetMetaDecoders.setAll(partitionCount, null);
        // Sized lazily to partitionCount. A downgrade destroys the states before it gets here.
        partitionFrameStates = null;
        partitionFrameStatesLo = Integer.MAX_VALUE;
        columns = new ObjList<>(capacity + 2);
        columns.setPos(capacity + 2);
        columns.setQuick(0, NullMemoryCMR.INSTANCE);
        columns.setQuick(1, NullMemoryCMR.INSTANCE);
        indexes = new ObjList<>(capacity + 2);
        indexes.setPos(capacity + 2);

        openPartitionInfo = initOpenPartitionInfo();
        // Resolve the table-scoped partition registry once for a reader whose
        // snapshot contains delta. This lets a pre-drop reader lazily open any
        // of its partitions from the detached table state without another
        // process-wide table lookup. Pure-base readers retain the zero-JNI path.
        if (hasAnyDelta()) {
            partitionFrameStateFactory = configuration.newPartitionFrameStateFactory(tableToken);
        }
        columnTops = new LongList(capacity / 2);
        columnTops.setPos(capacity / 2);
    }

    private @NotNull LongList initOpenPartitionInfo() {
        final LongList openPartitionInfo = new LongList(partitionCount * PARTITIONS_SLOT_SIZE);
        openPartitionInfo.setPos(partitionCount * PARTITIONS_SLOT_SIZE);
        hasParquetPartitions = false;
        for (int i = 0; i < partitionCount; i++) {
            // ts, number of rows, txn, column version for each partition
            // it is compared to attachedPartitions within the txn file to determine if a partition needs to be reloaded or not
            final int baseOffset = i * PARTITIONS_SLOT_SIZE;
            final long partitionTimestamp = txFile.getPartitionTimestampByIndex(i);
            final boolean isParquet = txFile.isPartitionParquet(i);
            hasParquetPartitions |= isParquet;
            openPartitionInfo.setQuick(baseOffset, partitionTimestamp);
            openPartitionInfo.setQuick(baseOffset + PARTITIONS_SLOT_OFFSET_SIZE, -1); // -1 means it is not open
            openPartitionInfo.setQuick(baseOffset + PARTITIONS_SLOT_OFFSET_NAME_TXN, txFile.getPartitionNameTxn(i));
            openPartitionInfo.setQuick(baseOffset + PARTITIONS_SLOT_OFFSET_COLUMN_VERSION, columnVersionReader.getMaxPartitionVersion(partitionTimestamp));
            openPartitionInfo.setQuick(baseOffset + PARTITIONS_SLOT_OFFSET_FORMAT, isParquet ? PartitionFormat.PARQUET : PartitionFormat.NATIVE);
            openPartitionInfo.setQuick(baseOffset + PARTITIONS_SLOT_OFFSET_ACTIVE_COLUMNS_OPEN, 0);
            openPartitionInfo.setQuick(baseOffset + PARTITIONS_SLOT_OFFSET_INDEX_CHECK_CV, -1);
            openPartitionInfo.setQuick(baseOffset + PARTITIONS_SLOT_OFFSET_INDEX_CHECK_PARQUET_SIZE, -1);
        }
        return openPartitionInfo;
    }

    private void insertPartition(int partitionIndex, long timestamp) {
        final int columnBase = getColumnBase(partitionIndex);
        final int columnSlotSize = getColumnBase(1);

        final int idx = getPrimaryColumnIndex(columnBase, 0);
        columns.insert(idx, columnSlotSize, NullMemoryCMR.INSTANCE);
        indexes.insert(idx, columnSlotSize, null);
        parquetMetadataPartitions.insert(partitionIndex, 1, NullMemoryCMR.INSTANCE);
        parquetPartitions.insert(partitionIndex, 1, NullMemoryCMR.INSTANCE);
        parquetMetaDecoders.insert(partitionIndex, 1, null);
        if (partitionFrameStates != null) {
            final int statesOffset = partitionIndex * PARTITION_STATES_SLOT_SIZE;
            partitionFrameStates.insert(statesOffset, PARTITION_STATES_SLOT_SIZE);
            partitionFrameStates.setQuick(statesOffset, 0);
            partitionFrameStates.setQuick(statesOffset + PARTITION_STATES_SLOT_OFFSET_BASE_ID, 0);
        }

        final int topBase = columnBase / 2;
        final int topSlotSize = columnSlotSize / 2;
        columnTops.insert(topBase, topSlotSize);
        columnTops.seed(topBase, topSlotSize, 0);

        final int offset = partitionIndex * PARTITIONS_SLOT_SIZE;
        openPartitionInfo.insert(offset, PARTITIONS_SLOT_SIZE);
        openPartitionInfo.setQuick(offset, timestamp);
        openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_SIZE, -1);
        openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_NAME_TXN, -1);
        openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_COLUMN_VERSION, -1);
        openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_FORMAT, -1);
        openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_ACTIVE_COLUMNS_OPEN, 0);
        openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_INDEX_CHECK_CV, -1);
        openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_INDEX_CHECK_PARQUET_SIZE, -1);
        partitionCount++;
        LOG.debug().$("inserted partition [index=").$(partitionIndex).$(", table=").$(tableToken)
                .$(", timestamp=").$ts(ColumnType.getTimestampDriver(timestampType), timestamp).I$();
    }

    // this method is not thread safe
    @NotNull
    private SymbolMapReaderImpl newSymbolMapReader(int symbolColumnIndex, int columnIndex) {
        // symbol column index is the index of symbol column in a dense array of symbol columns, e.g.,
        // if table has only one symbol columns, the symbolColumnIndex is 0 regardless of column position
        // in the metadata.
        return new SymbolMapReaderImpl(
                configuration,
                path,
                metadata.getColumnName(columnIndex),
                columnVersionReader.getSymbolTableNameTxn(metadata.getWriterIndex(columnIndex)),
                txFile.getSymbolValueCount(symbolColumnIndex),
                symbolMapCachePool,
                txFile.getTruncateVersion()
        );
    }

    private MemoryCMR openHistoricalColumnMemory() {
        final long size = ff.length(path.$());
        if (size < 0) {
            throw CairoException.critical(ff.errno()).put("cannot open historical column [path=").put(path).put(']');
        }
        return size == 0 ? null : new MemoryCMRDetachedImpl(ff, path.$(), size, MemoryTag.MMAP_TABLE_READER, false);
    }

    private TableReaderMetadata openMetaFile() {
        TableReaderMetadata metadata = new TableReaderMetadata(configuration, tableToken);
        try {
            metadata.loadMetadata();
            return metadata;
        } catch (Throwable th) {
            metadata.close();
            throw th;
        }
    }

    private void openMissingColumnsInPartition(int partitionIndex, int offset, long partitionSize, ReaderScanProfile profile) {
        final int columnBase = getColumnBase(partitionIndex);
        boolean hasNewColumns = false;
        try {
            for (int i = 0; i < columnCount; i++) {
                if (hasActiveColumns && !activeColumns.get(i)) {
                    continue;
                }
                final int primaryIndex = getPrimaryColumnIndex(columnBase, i);
                if (isColumnOpen(primaryIndex, metadata.getColumnType(i))) {
                    continue; // already mapped
                }
                if (!hasNewColumns) {
                    final long nameTxn = openPartitionInfo.getQuick(offset + PARTITIONS_SLOT_OFFSET_NAME_TXN);
                    //noinspection resource
                    pathGenNativePartition(partitionIndex, nameTxn);
                    hasNewColumns = true;
                }
                // A column that only now became active can't skip the same E-vs-live-count sizing openPartition0 and
                // reloadColumnFiles already apply - mapping it to partitionSize (the live count) leaves it short
                reloadColumnAt(
                        partitionIndex,
                        path,
                        columns,
                        columnTops,
                        indexes,
                        columnBase,
                        i,
                        getFileRowCount(partitionIndex, partitionSize),
                        profile
                );
            }
        } catch (Throwable th) {
            closePartitionColumns(columnBase);
            openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_SIZE, -1);
            openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_ACTIVE_COLUMNS_OPEN, 0);
            openPartitionCount--;
            throw th;
        } finally {
            path.trimTo(rootLen);
        }

        openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_ACTIVE_COLUMNS_OPEN, 1);
    }

    private ReaderScanProfile effectiveCloseProfile() {
        synchronized (scanProfileLock) {
            final ReaderScanProfile active = this.scanProfile;
            final ReaderScanProfile pending = this.pendingCloseProfile;
            if (active == ReaderScanProfile.SEQUENTIAL_EVICT || pending == ReaderScanProfile.SEQUENTIAL_EVICT) {
                return ReaderScanProfile.SEQUENTIAL_EVICT;
            }
            if (active == ReaderScanProfile.SEQUENTIAL_CACHED || pending == ReaderScanProfile.SEQUENTIAL_CACHED) {
                return ReaderScanProfile.SEQUENTIAL_CACHED;
            }
            return ReaderScanProfile.DEFAULT;
        }
    }

    private long getHugePageMinBytes() {
        return ff.isMadviseHugePageSupported() && configuration.isMmapHugePageEnabled()
                ? configuration.getMmapHugePageMinBytes()
                : 0;
    }

    private void resetScanProfileState() {
        synchronized (scanProfileLock) {
            scanProfile = ReaderScanProfile.DEFAULT;
            pendingCloseProfile = ReaderScanProfile.DEFAULT;
        }
    }

    ReaderScanProfile snapshotOpenProfile() {
        synchronized (scanProfileLock) {
            final ReaderScanProfile profile = this.scanProfile;
            if (profile == ReaderScanProfile.SEQUENTIAL_EVICT) {
                pendingCloseProfile = ReaderScanProfile.SEQUENTIAL_EVICT;
            } else if (profile == ReaderScanProfile.SEQUENTIAL_CACHED && pendingCloseProfile == ReaderScanProfile.DEFAULT) {
                pendingCloseProfile = ReaderScanProfile.SEQUENTIAL_CACHED;
            }
            return profile;
        }
    }

    @NotNull
    private MemoryCMRDetachedImpl openOrCreateColumnMemory(
            Path path,
            ObjList<MemoryCMR> columns,
            int primaryIndex,
            @Nullable MemoryCMR mem,
            long columnSize,
            boolean hintHugePage,
            ReaderScanProfile profile
    ) {
        // Sequential scan profiles hint the kernel to read ahead and to
        // release page cache after reading, avoiding memory pressure during
        // large scans. closePartitionColumn() applies the matching DONTNEED
        // hint at unmap time.
        final int madviseOpts = profile != ReaderScanProfile.DEFAULT ? ff.getPosixMadvSequential() : -1;
        final long hugePageMinBytes = hintHugePage ? getHugePageMinBytes() : 0;
        // The fd stays open for as long as the mapping stays open (see the caller), so a later,
        // non-overlapping reader that maps the same file can still find it in the FdCache/MmapCache
        // and share the mapping instead of creating its own independent one.
        MemoryCMRDetachedImpl memory;
        if (mem != null && mem != NullMemoryCMR.INSTANCE) {
            memory = (MemoryCMRDetachedImpl) mem;
            memory.setHugePageMinBytes(hugePageMinBytes);
            memory.of(ff, path.$(), columnSize, columnSize, MemoryTag.MMAP_TABLE_READER, 0, madviseOpts, true);
        } else {
            memory = new MemoryCMRDetachedImpl();
            memory.setHugePageMinBytes(hugePageMinBytes);
            memory.of(ff, path.$(), 0, columnSize, MemoryTag.MMAP_TABLE_READER, 0, madviseOpts, true);
            columns.setQuick(primaryIndex, memory);
        }
        return memory;
    }

    /**
     * Opens (or remaps) the _pm metadata file for the given partition and
     * returns the parquet file size derived from its footer metadata.
     */
    private long openParquetMetadata(int partitionIndex) {
        MemoryCMRDetachedImpl parquetMetaMem;
        final MemoryCMR existing = parquetMetadataPartitions.getQuick(partitionIndex);
        if (existing != null && existing != NullMemoryCMR.INSTANCE) {
            parquetMetaMem = (MemoryCMRDetachedImpl) existing;
        } else {
            parquetMetaMem = new MemoryCMRDetachedImpl();
            parquetMetadataPartitions.setQuick(partitionIndex, parquetMetaMem);
        }
        parquetMetaMem.ofWithSizeFromHeader(ff, path.$(), MemoryTag.MMAP_PARQUET_METADATA_READER);

        try {
            parquetMetaReader.of(parquetMetaMem.addressOf(0), parquetMetaMem.size());
            if (!parquetMetaReader.resolveFooter(txFile.getPartitionParquetFileSize(partitionIndex))) {
                throw CairoException.critical(0).put("invalid _pm file: failed to resolve footer [path=").put(path).put(']');
            }
            return parquetMetaReader.getParquetFileSize();
        } finally {
            // resolveFooter retains a native reader that borrows parquetMetaMem. This reader is
            // only needed to resolve the size, so destroy it before any later close or remap can
            // invalidate the mmap it references.
            parquetMetaReader.clear();
        }
    }

    private long openPartition0(int partitionIndex, ReaderScanProfile profile) {
        final int offset = partitionIndex * PARTITIONS_SLOT_SIZE;
        final long state = getOrOpenPartitionState(partitionIndex);
        if (state == 0 && txFile.getPartitionCount() < 2 && txFile.getTransientRowCount() == 0) {
            return -1;
        }

        if (state != 0) {
            partitionFrameStateFactory.readSource(state, partitionFrameSource);
        }
        final long partitionNameTxn = state == 0 ? txFile.getPartitionNameTxn(partitionIndex) : partitionFrameSource.getPartitionNameTxn();
        final boolean isRemoteBase = state != 0 && partitionFrameSource.getKind() == PartitionFrameSource.REMOTE_PARQUET;
        final boolean isParquet = state == 0 ? txFile.isPartitionParquet(partitionIndex)
                : isRemoteBase || partitionFrameSource.getKind() == PartitionFrameSource.PARQUET;
        if (state != 0 && isParquet) {
            partitionFrameStateFactory.mapParquet(state);
        }
        final int metadataSlot = state != 0 && isParquet ? partitionFrameSource.getMetadataSlot() : 0;
        final long columnVersion = state == 0 || isParquet
                ? columnVersionReader.getMaxPartitionVersion(getPartitionTimestamp(partitionIndex)) : partitionFrameSource.getColumnVersion();

        try {
            path.trimTo(rootLen);
            if (isParquet) {
                Path path = pathGenNativePartition(partitionIndex, partitionNameTxn).concat(metadataSlot == 0 ? TableUtils.PARQUET_METADATA_FILE_NAME : TableUtils.PARQUET_METADATA_B_FILE_NAME);
                // A Delta state without a base mapping found no _pm; it can count rows but not read them.
                if (state != 0 ? PartitionFrameState.getParquetMetadataAddr(state) != 0 : ff.exists(path.$())) {
                    final long partitionSize = getPartitionRowCountFromMetadata(partitionIndex);
                    if (partitionSize > -1) {
                        LOG.info()
                                .$("open partition [path=").$substr(dbRootSize, path)
                                .$(", rowCount=").$(partitionSize)
                                .$(", partitionIndex=").$(partitionIndex)
                                .$(", partitionCount=").$(partitionCount)
                                .$(", format=parquet")
                                .I$();

                        openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_NAME_TXN, partitionNameTxn);
                        openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_COLUMN_VERSION, columnVersion);
                        openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_FORMAT, PartitionFormat.PARQUET);
                        setPartitionBaseId(partitionIndex, state != 0 ? PartitionFrameState.getBaseId(state) : 0);

                        // A Delta base is mapped once per partition in Rust and read through the state header.
                        final long parquetFileSize = state != 0 ? PartitionFrameState.getParquetFileSize(state) : openParquetMetadata(partitionIndex);
                        final boolean isRemoteSource = isRemoteBase || (txFile.isPartitionRemote(partitionIndex)
                                && (state == 0 || (partitionNameTxn == txFile.getPartitionNameTxn(partitionIndex)
                                && metadataSlot == 0 && parquetFileSize == txFile.getPartitionParquetFileSize(partitionIndex))));
                        path.trimTo(rootLen);
                        pathGenParquetPartition(partitionIndex, partitionNameTxn);
                        final boolean isLocalExplicitParquet = state != 0
                                && !isRemoteSource
                                && PartitionFrameState.getParquetAddr(state) == 0
                                && partitionFrameStateFactory != null
                                && partitionFrameStateFactory.isExplicitIo(state);
                        final long parquetActualLength = state != 0 ? -1 : ff.length(path.$());
                        if (isLocalExplicitParquet) {
                            final long explicitLength = ff.length(path.$());
                            if (explicitLength < 0) {
                                throw CairoException.critical(0).put("parquet partition data file missing [path=").put(path).put(']');
                            }
                            if (parquetFileSize > explicitLength) {
                                throw CairoException.critical(0)
                                        .put("parquet partition file too short [expected=").put(parquetFileSize)
                                        .put(", actual=").put(explicitLength).put(", path=").put(path).put(']');
                            }
                            Misc.free(parquetPartitions.getQuick(partitionIndex));
                            parquetPartitions.setQuick(partitionIndex, NullMemoryCMR.INSTANCE);
                        } else if (parquetActualLength >= 0) {
                            // A remote partition may legitimately have no local data file. For a
                            // present file, reject a torn extent before mapping the size from _pm.
                            if (parquetFileSize > parquetActualLength) {
                                throw CairoException.critical(0)
                                        .put("parquet partition file too short [expected=").put(parquetFileSize)
                                        .put(", actual=").put(parquetActualLength).put(", path=").put(path).put(']');
                            }
                            final int madviseOpts = profile != ReaderScanProfile.DEFAULT ? ff.getPosixMadvSequential() : -1;
                            final boolean isRandomAccess = profile == ReaderScanProfile.DEFAULT;
                            final long hugePageMinBytes = getHugePageMinBytes();
                            MemoryCMR parquetMem = parquetPartitions.getQuick(partitionIndex);
                            try {
                                if (parquetMem != null && parquetMem != NullMemoryCMR.INSTANCE) {
                                    MemoryCMRDetachedImpl detached = (MemoryCMRDetachedImpl) parquetMem;
                                    detached.setRandomAccess(isRandomAccess);
                                    detached.setHugePageMinBytes(hugePageMinBytes);
                                    detached.of(ff, path.$(), parquetFileSize, parquetFileSize, MemoryTag.MMAP_TABLE_READER, 0, madviseOpts, false);
                                } else {
                                    // Don't keep fd around to close/open reconciled parquet partitions instead of mremap'ping them.
                                    MemoryCMRDetachedImpl detached = new MemoryCMRDetachedImpl();
                                    detached.setRandomAccess(isRandomAccess);
                                    detached.setHugePageMinBytes(hugePageMinBytes);
                                    detached.of(ff, path.$(), 0, parquetFileSize, MemoryTag.MMAP_TABLE_READER, 0, madviseOpts, false);
                                    parquetPartitions.setQuick(partitionIndex, detached);
                                }
                            } catch (CairoException e) {
                                if (!isRemoteSource) {
                                    throw e;
                                }
                                LOG.error().$("could not open parquet partition [path=").$(path).$(", err=").$safe(e.getFlyweightMessage()).I$();
                                Misc.free(parquetPartitions.getQuick(partitionIndex));
                                parquetPartitions.setQuick(partitionIndex, NullMemoryCMR.INSTANCE);
                            }
                        } else if (isRemoteSource || (state != 0 && PartitionFrameState.getParquetAddr(state) != 0)) {
                            Misc.free(parquetPartitions.getQuick(partitionIndex));
                            parquetPartitions.setQuick(partitionIndex, NullMemoryCMR.INSTANCE);
                        } else {
                            // Local parquet partition whose data.parquet vanished. Fail loudly here
                            // instead of stubbing, which would surface later as an obscure null pointer.
                            throw CairoException.critical(0).put("parquet partition data file missing [path=").put(path).put(']');
                        }
                        // Initialize columns and index readers for parquet partitions.
                        // reloadColumnAt() sets columns to null (not NullMemoryCMR) for parquet,
                        // which allows createIndexReaderAt() to open real index
                        // readers from the .k/.v files in the native partition directory.
                        path.trimTo(rootLen);
                        Path nativePath = pathGenNativePartition(partitionIndex, partitionNameTxn);
                        openPartitionColumns(partitionIndex, nativePath, getColumnBase(partitionIndex), partitionSize, profile, true);
                        // Assign SIZE last, matching the native branch below. If any of the
                        // steps above (openParquetMetadata, parquetMem.of, openPartitionColumns)
                        // throws, the slot stays marked closed (-1) so a retry sees a clean
                        // state instead of a torn "open" slot with null resources.
                        openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_SIZE, partitionSize);
                        openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_ACTIVE_COLUMNS_OPEN, 1);
                        openPartitionCount++;
                    }
                    // Release native state on the existing decoder but keep the Java instance.
                    // getAndInitParquetPartitionDecoder rebinds via of() on next access, and
                    // of() internally destroys stale state. Avoids a new allocation per reload.
                    ParquetPartitionDecoder parquetMetaDecoder = parquetMetaDecoders.getQuick(partitionIndex);
                    if (parquetMetaDecoder != null) {
                        parquetMetaDecoder.close();
                    }

                    return partitionSize;
                }
            } else { // native partition
                Path path = pathGenNativePartition(partitionIndex, partitionNameTxn);
                if (ff.exists(path.$())) {
                    final long partitionSize = getPartitionRowCountFromMetadata(partitionIndex);
                    if (partitionSize > -1) {
                        LOG.debug()
                                .$("open partition [path=").$substr(dbRootSize, path)
                                .$(", rowCount=").$(partitionSize)
                                .$(", partitionIndex=").$(partitionIndex)
                                .$(", partitionCount=").$(partitionCount)
                                .$(", format=native")
                                .I$();

                        openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_NAME_TXN, partitionNameTxn);
                        openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_COLUMN_VERSION, columnVersion);
                        openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_FORMAT, PartitionFormat.NATIVE);
                        // MAP as far as the highest live piece reaches, not the live row count - see getFileRowCount.
                        openPartitionColumns(partitionIndex, path, getColumnBase(partitionIndex), getFileRowCount(partitionIndex, partitionSize), profile);
                        openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_SIZE, partitionSize);
                        openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_ACTIVE_COLUMNS_OPEN, 1);
                        openPartitionCount++;
                    }

                    return partitionSize;
                }
            }
            LOG.error().$("open partition failed, partition does not exist on the disk [path=").$(path).I$();

            if (state != 0) {
                throw CairoException.critical(ff.errno()).put("catalog physical source does not exist [path=").put(path)
                        .put(", partitionIndex=").put(partitionIndex).put(']');
            }

            if (PartitionBy.isPartitioned(getPartitionedBy())) {
                CairoException exception = CairoException.critical(0).put("Partition '");
                formatErrorPartitionDirName(partitionIndex, exception.message);
                exception.put("' does not exist in table '")
                        .put(tableToken.getTableName())
                        .put("' directory. Run [ALTER TABLE ").put(tableToken.getTableName()).put(" FORCE DROP PARTITION LIST '");
                formatErrorPartitionDirName(partitionIndex, exception.message);
                exception.put("'] to repair the table or the database from the backup.");
                throw exception;
            } else {
                throw CairoException.critical(0).put("Table '").put(tableToken.getTableName())
                        .put("' data directory does not exist on the disk at ")
                        .put(path)
                        .put(". Restore data on disk or drop the table.");
            }
        } catch (Throwable th) {
            closePartition(partitionIndex);
            throw th;
        } finally {
            path.trimTo(rootLen);
        }
    }

    private void openPartitionColumns(int partitionIndex, Path path, int columnBase, long partitionRowCount, ReaderScanProfile profile) {
        openPartitionColumns(partitionIndex, path, columnBase, partitionRowCount, profile, false);
    }

    private void openPartitionColumns(int partitionIndex, Path path, int columnBase, long partitionRowCount, ReaderScanProfile profile, boolean isParquet) {
        try {
            for (int i = 0; i < columnCount; i++) {
                // Parquet partitions do no native column file I/O in reloadColumnAt(), so populate all columns
                // once on open rather than re-running openMissingColumnsInPartition() on every subsequent query.
                if (isSkippingPartitionColumns || (!isParquet && hasActiveColumns && !activeColumns.get(i))) {
                    continue;
                }
                reloadColumnAt(
                        partitionIndex,
                        path,
                        columns,
                        columnTops,
                        indexes,
                        columnBase,
                        i,
                        partitionRowCount,
                        profile
                );
            }
        } catch (Throwable th) {
            closePartitionColumns(columnBase);
            openPartitionInfo.setQuick(partitionIndex * PARTITIONS_SLOT_SIZE + PARTITIONS_SLOT_OFFSET_SIZE, -1);
            throw th;
        }
    }

    // Leaves the active-columns flag clear, so a later scan opens its projection.
    private void openPartitionWithoutColumns(int partitionIndex) {
        if (getPartitionRowCount(partitionIndex) != -1) {
            return;
        }
        isSkippingPartitionColumns = true;
        try {
            openPartition0(partitionIndex, ReaderScanProfile.DEFAULT);
        } finally {
            isSkippingPartitionColumns = false;
        }
        final int offset = partitionIndex * PARTITIONS_SLOT_SIZE;
        if (openPartitionInfo.getQuick(offset + PARTITIONS_SLOT_OFFSET_SIZE) > -1) {
            openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_ACTIVE_COLUMNS_OPEN, 0);
        }
    }

    private void openSymbolMaps() {
        final int columnCount = metadata.getColumnCount();
        // ensure symbolMapReaders has capacity for columnCount entries
        symbolMapReaders.setPos(columnCount);
        for (int i = 0; i < columnCount; i++) {
            if (ColumnType.isSymbol(metadata.getColumnType(i))) {
                // symbolMapReaders is sparse
                symbolMapReaders.set(i, newSymbolMapReader(metadata.getDenseSymbolIndex(i), i));
            }
        }
    }

    private Path pathGenNativePartition(int partitionIndex, long nameTxn) {
        formatNativePartitionDirName(partitionIndex, path.slash(), nameTxn);
        return path;
    }

    private Path pathGenParquetPartition(int partitionIndex, long nameTxn) {
        formatParquetPartitionFileName(partitionIndex, path.slash(), nameTxn);
        return path;
    }

    private void readTxnSlow(long deadline) {
        int count = 0;
        long tornWindowVersion = txFile.unsafeReadVersion();

        while (true) {
            if (txFile.unsafeLoadAll()) {
                // good, very stable, congrats
                long txn = txFile.getTxn();
                releaseTxn();
                this.txn = txn;

                if (acquireTxn()) {
                    this.rowCount = txFile.getFixedRowCount() + txFile.getTransientRowCount();
                    LOG.debug()
                            .$("new transaction [txn=").$(txn)
                            .$(", transientRowCount=").$(txFile.getTransientRowCount())
                            .$(", fixedRowCount=").$(txFile.getFixedRowCount())
                            .$(", maxTimestamp=").$ts(ColumnType.getTimestampDriver(timestampType), txFile.getMaxTimestamp())
                            .$(", attempts=").$(count)
                            .$(", thread=").$(Thread.currentThread().getName())
                            .I$();
                    break;
                }
            }
            // This is unlucky, sequences have changed while we were reading transaction data
            // We must discard and try again
            count++;
            // A torn live area is terminal, but one sample cannot tell it from contention, so it counts as
            // torn only once a whole window of retries passes with the version unchanged. No clock needed.
            if ((count & (TORN_DIAGNOSIS_WINDOW - 1)) == 0) {
                final long versionNow = txFile.unsafeReadVersion();
                if (versionNow == tornWindowVersion && txFile.unsafeIsLiveAreaTorn()) {
                    throw tornLiveAreaException();
                }
                tornWindowVersion = versionNow;
            }
            if (clock.getTicks() > deadline) {
                // A reader that cannot advance is normally contention, but not when the live _txn area is
                // torn: TxReader's fallback carries a txn a live scoreboard refuses, so this loop spins out.
                // Report the torn _txn by name rather than a timeout.
                if (txFile.unsafeIsLiveAreaTorn()) {
                    throw tornLiveAreaException();
                }
                throw CairoException.critical(0).put("Transaction read timeout [src=reader, table=").put(tableToken).put(", timeout=").put(configuration.getSpinLockTimeout()).put("ms]");
            }
            Os.pause();
        }
    }

    private CairoException tornLiveAreaException() {
        return CairoException.txnLiveAreaTorn()
                .put("_txn live area is torn, reader cannot advance past the previous transaction [src=reader, table=")
                .put(tableToken).put(", txn=").put(txFile.getTxn()).put(']');
    }

    private void reconcileOpenPartitions(long prevPartitionVersion, long prevColumnVersion, long prevTruncateVersion) {
        // Partition inserts and deletes shift indexes, so reload() and goPassive() destroy the states first.
        assert partitionFrameStatesLo == Integer.MAX_VALUE;
        // Reconcile partition full or partial will only update row count of last partition and append new partitions
        boolean truncateHappened = txFile.getTruncateVersion() != prevTruncateVersion;
        // Every write that installs, changes or clears a partition's geometry ref goes through
        // TxWriter#setPartitionGeometryRef, which bumps partitionTableVersion in the same transaction.
        if (txFile.getPartitionTableVersion() == prevPartitionVersion && txFile.getColumnVersion() == prevColumnVersion && !truncateHappened) {
            int partitionIndex = Math.max(0, partitionCount - 1);
            final int txPartitionCount = txFile.getPartitionCount();
            if (partitionIndex < txPartitionCount) {
                if (partitionIndex < partitionCount) {
                    final int offset = partitionIndex * PARTITIONS_SLOT_SIZE;
                    final long openPartitionSize = openPartitionInfo.getQuick(offset + PARTITIONS_SLOT_OFFSET_SIZE);
                    // we check that open partition size is non-negative to avoid loading
                    // partition that is not yet in memory
                    if (openPartitionSize > -1 && !txFile.getPartitionHasDelta(partitionIndex)) {
                        final long openPartitionNameTxn = openPartitionInfo.getQuick(offset + PARTITIONS_SLOT_OFFSET_NAME_TXN);
                        final long txPartitionSize = txFile.getPartitionSize(partitionIndex);
                        final long txPartitionNameTxn = txFile.getPartitionNameTxn(partitionIndex);
                        if (openPartitionNameTxn == txPartitionNameTxn) {
                            // We used to skip reloading partition size if the row count is the same and name txn is the same.
                            // But in case of dedup, the row count can be same, but the data can be overwritten by splitting and squashing the partition back
                            // This is ok for fixed size columns but var length columns have to be re-mapped to the bigger / smaller sizes
                            final byte format = getPartitionFormat(partitionIndex);
                            assert format != -1;
                            if (format == PartitionFormat.NATIVE) {
                                // Size the mapping by the file extent and RECORD the live row count -
                                // the same split openPartition0 makes. Re-mapping to the live count
                                // shrinks a composite partition below the pieces that sit above it.
                                if (reloadColumnFiles(partitionIndex, getFileRowCount(partitionIndex, txPartitionSize), false)) {
                                    openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_SIZE, txPartitionSize);
                                    LOG.debug().$("updated partition size [partition=").$(openPartitionInfo.getQuick(offset)).I$();
                                } else {
                                    closePartition(partitionIndex);
                                }
                            } else {
                                // Parquet _pm and data files are mapped with keepFdOpen=false,
                                // so in-place remap is not possible. Close and re-open on next access.
                                closePartition(partitionIndex);
                            }
                        } else {
                            closePartition(partitionIndex);
                        }
                    }
                    partitionIndex++;
                }
                for (; partitionIndex < txPartitionCount; partitionIndex++) {
                    insertPartition(partitionIndex, txFile.getPartitionTimestampByIndex(partitionIndex));
                    hasParquetPartitions |= txFile.isPartitionParquet(partitionIndex);
                }
                reloadSymbolMapCounts();
            }
            return;
        }
        reconcileOpenPartitions0(truncateHappened, txFile.getColumnVersion() != prevColumnVersion);
    }

    private void reconcileOpenPartitions0(boolean forceTruncate, boolean isColumnVersionChanged) {
        int partitionIndex = 0;
        int txPartitionCount = txFile.getPartitionCount();
        int txPartitionIndex = partitionIndex;
        boolean changed = false;
        boolean hasParquetPartitions = false;
        while (partitionIndex < partitionCount && txPartitionIndex < txPartitionCount) {
            final int offset = partitionIndex * PARTITIONS_SLOT_SIZE;
            final long txPartTs = txFile.getPartitionTimestampByIndex(txPartitionIndex);
            final long openPartitionTimestamp = openPartitionInfo.getQuick(offset);

            if (openPartitionTimestamp < txPartTs) {
                // Deleted partitions
                // This will decrement partitionCount
                closeDeletedPartition(partitionIndex);
            } else if (openPartitionTimestamp > txPartTs) {
                // Insert partition
                insertPartition(partitionIndex, txPartTs);
                hasParquetPartitions |= txFile.isPartitionParquet(txPartitionIndex);
                changed = true;
                txPartitionIndex++;
                partitionIndex++;
            } else {
                // Refresh partition
                hasParquetPartitions |= txFile.isPartitionParquet(txPartitionIndex);
                final long txPartitionSize = txFile.getPartitionSize(txPartitionIndex);
                final long txPartitionNameTxn = txFile.getPartitionNameTxn(partitionIndex);
                final long openPartitionSize = openPartitionInfo.getQuick(offset + PARTITIONS_SLOT_OFFSET_SIZE);
                final long openPartitionNameTxn = openPartitionInfo.getQuick(offset + PARTITIONS_SLOT_OFFSET_NAME_TXN);
                final long openPartitionColumnVersion = openPartitionInfo.getQuick(offset + PARTITIONS_SLOT_OFFSET_COLUMN_VERSION);

                // Delta mappings are reconciled against the next pinned catalog source,
                // whose format and incarnation can differ from this _txn partition.
                // Every refreshed partition counts as changed so symbol counts reload.
                changed = true;
                if (!forceTruncate && !txFile.getPartitionHasDelta(partitionIndex)) {
                    if (openPartitionNameTxn == txPartitionNameTxn && openPartitionColumnVersion == columnVersionReader.getMaxPartitionVersion(txPartTs)) {
                        // We used to skip reloading partition size if the row count is the same and name txn is the same.
                        // But in case of dedup, the row count can be same, but the data can be overwritten by splitting and squashing the partition back
                        // This is ok for fixed size columns but var length columns have to be re-mapped to the bigger / smaller sizes
                        if (openPartitionSize > -1) {
                            final byte format = getPartitionFormat(partitionIndex);
                            assert format != -1;
                            if (format == PartitionFormat.NATIVE) {
                                // Size the mapping by the file extent and RECORD the live row count -
                                // the same split openPartition0 makes. Re-mapping to the live count
                                // shrinks a composite partition below the pieces that sit above it.
                                if (reloadColumnFiles(partitionIndex, getFileRowCount(txPartitionIndex, txPartitionSize), isColumnVersionChanged)) {
                                    openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_SIZE, txPartitionSize);
                                    LOG.debug().$("updated partition size [partition=").$(openPartitionTimestamp).I$();
                                } else {
                                    closePartition(partitionIndex);
                                }
                            } else {
                                // Parquet _pm and data files are mapped with keepFdOpen=false,
                                // so in-place remap is not possible. Close and re-open on next access.
                                closePartition(partitionIndex);
                            }
                        }
                    } else {
                        if (openPartitionSize > -1) {
                            closePartition(partitionIndex);
                        }
                        // Refresh the format even for closed partitions so
                        // getPartitionFormat() returns the correct value after
                        // a CONVERT PARTITION (nameTxn changes on conversion).
                        openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_FORMAT,
                                txFile.isPartitionParquet(partitionIndex) ? PartitionFormat.PARQUET : PartitionFormat.NATIVE);
                    }
                } else if (forceTruncate) {
                    if (openPartitionSize > -1 && txPartitionSize > -1) { // Don't force re-open if not yet opened
                        closePartition(partitionIndex);
                    }
                } else if (openPartitionSize > -1 && getPartitionBaseId(partitionIndex) == 0) {
                    // This one was mapped before its Delta catalog existed and must reopen through the
                    // catalog's base. A kept-open base is checked against the next snapshot's base.
                    closePartition(partitionIndex);
                }
                txPartitionIndex++;
                partitionIndex++;
            }
        }

        // if while finished on txPartitionIndex == txPartitionCount condition
        // removes deleted opened partitions
        while (partitionIndex < partitionCount) {
            closeDeletedPartition(partitionIndex);
            changed = true;
        }

        // if while finished on partitionIndex == partitionCount condition
        // inserts new partitions at the end
        for (; partitionIndex < txPartitionCount; partitionIndex++) {
            insertPartition(partitionIndex, txFile.getPartitionTimestampByIndex(partitionIndex));
            hasParquetPartitions |= txFile.isPartitionParquet(partitionIndex);
            changed = true;
        }

        this.hasParquetPartitions = hasParquetPartitions;

        if (forceTruncate) {
            reloadAllSymbols();
        } else if (changed) {
            reloadSymbolMapCounts();
        }
    }

    private boolean releaseTxn() {
        if (txnAcquired) {
            long readerCount = txnScoreboard.releaseTxn(id, txn);
            txnAcquired = false;
            txnScoreboardSeqTxn = TxnScoreboard.UNKNOWN_SEQ_TXN;
            return readerCount == 0;
        }
        return false;
    }

    private void reloadAllSymbols() {
        path.trimTo(rootLen);
        for (int columnIndex = 0; columnIndex < columnCount; columnIndex++) {
            if (ColumnType.isSymbol(metadata.getColumnType(columnIndex))) {
                if (symbolMapReaders.getQuick(columnIndex) instanceof SymbolMapReaderImpl symbolMapReader) {
                    final int writerColumnIndex = metadata.getWriterIndex(columnIndex);
                    final long symbolTableNameTxn = columnVersionReader.getSymbolTableNameTxn(writerColumnIndex);
                    int symbolCount = txFile.getSymbolValueCount(metadata.getDenseSymbolIndex(columnIndex));
                    symbolMapReader.of(configuration, path, metadata.getColumnName(columnIndex), symbolTableNameTxn, symbolCount, symbolMapCachePool, txFile.getTruncateVersion());
                }
            }
        }
    }

    private void reloadAtTxn(TableReader srcReader, boolean reshuffle) {
        releaseTxn();
        final long txn = srcReader.getTxn();
        final long seqTxn = srcReader.txnScoreboardSeqTxn;
        if (!txnScoreboard.incrementTxn(id, txn, seqTxn)) {
            throw CairoException.critical(0).put("could not acquire txn for copy, source reader has to be active [table=")
                    .put(tableToken.getTableName()).put(", txn=").put(txn).put(']');
        }
        this.txn = txn;
        txnAcquired = true;
        txnScoreboardSeqTxn = seqTxn;
        txFile.loadAllFrom(srcReader.txFile);
        // The pool keeps this copy, and a checkout at the same txn skips readTxnSlow().
        rowCount = txFile.getRowCount();
        columnVersionReader.readFrom(srcReader.columnVersionReader);
        reloadMetadataFrom(srcReader.metadata, reshuffle);
    }

    private void reloadColumnAt(
            int partitionIndex,
            Path path,
            ObjList<MemoryCMR> columns,
            LongList columnTops,
            ObjList<IndexReader> indexReaders,
            int columnBase,
            int columnIndex,
            long partitionRowCount,
            ReaderScanProfile profile
    ) {
        reloadColumnAt(partitionIndex, path, columns, columnTops, indexReaders, columnBase, columnIndex, partitionRowCount, profile, false);
    }

    private void reloadColumnAt(
            int partitionIndex,
            Path path,
            ObjList<MemoryCMR> columns,
            LongList columnTops,
            ObjList<IndexReader> indexReaders,
            int columnBase,
            int columnIndex,
            long partitionRowCount,
            ReaderScanProfile profile,
            boolean preserveIndexReaders
    ) {
        final int plen = path.size();
        try {
            final CharSequence name = metadata.getColumnName(columnIndex);
            final int primaryIndex = getPrimaryColumnIndex(columnBase, columnIndex);
            final int secondaryIndex = primaryIndex + 1;
            final long partitionTimestamp = openPartitionInfo.getQuick(partitionIndex * PARTITIONS_SLOT_SIZE);
            final byte partitionFormat = (byte) openPartitionInfo.getQuick(partitionIndex * PARTITIONS_SLOT_SIZE + PARTITIONS_SLOT_OFFSET_FORMAT);
            final long partitionTxn = openPartitionInfo.getQuick(partitionIndex * PARTITIONS_SLOT_SIZE + PARTITIONS_SLOT_OFFSET_NAME_TXN);
            final long columnTxn = getColumnFileTxn(partitionTimestamp, columnIndex);
            final long columnTop = getColumnFileTop(partitionTimestamp, columnIndex, partitionRowCount);
            final long columnRowCount = partitionRowCount - columnTop;
            if (columnRowCount > 0) {
                if (partitionFormat == PartitionFormat.NATIVE) {
                    final int columnType = metadata.getColumnType(columnIndex);

                    final MemoryCMR dataMem = columns.getQuick(primaryIndex);
                    // Keep the file handle open for as long as the reader keeps the column mapped, for
                    // every partition, not just the last one. Closing the fd right after mapping (the old
                    // fd-usage optimisation) evicted the FdCache/MmapCache record immediately, so a second
                    // reader that later mapped the same historical partition's file always got its own,
                    // independent mapping instead of sharing the first one. With many long-lived readers
                    // sweeping the same table, those independent mappings add up and can exhaust the
                    // process's virtual address space even though each one individually is cheap.
                    if (ColumnType.isVarSize(columnType)) {
                        final ColumnTypeDriver columnTypeDriver = ColumnType.getDriver(columnType);
                        long auxSize = columnTypeDriver.getAuxVectorSize(columnRowCount);
                        TableUtils.iFile(path.trimTo(plen), name, columnTxn);
                        MemoryCMR auxMem = columns.getQuick(secondaryIndex);
                        // Keep aux files fds open, they are read every time TableReader partition is reopened
                        // to find out what memory to map of the data file.
                        auxMem = openOrCreateColumnMemory(path, columns, secondaryIndex, auxMem, auxSize, false, profile);
                        long dataSize = columnTypeDriver.getDataVectorSizeAt(auxMem.addressOf(0), columnRowCount - 1);
                        if (dataSize < columnTypeDriver.getDataVectorMinEntrySize() || dataSize >= TableUtils.MAX_VAR_COLUMN_DATA_SIZE) {
                            LOG.critical().$("Invalid var len column size [column=").$safe(name)
                                    .$(", size=").$(dataSize)
                                    .$(", path=").$(path)
                                    .I$();
                            throw CairoException.critical(0).put("Invalid column size [column=").put(path)
                                    .put(", size=").put(dataSize)
                                    .put(']');
                        }
                        TableUtils.dFile(path.trimTo(plen), name, columnTxn);
                        openOrCreateColumnMemory(path, columns, primaryIndex, dataMem, dataSize, false, profile);
                    } else {
                        TableUtils.dFile(path.trimTo(plen), name, columnTxn);
                        openOrCreateColumnMemory(
                                path,
                                columns,
                                primaryIndex,
                                dataMem,
                                columnRowCount << ColumnType.pow2SizeOf(columnType),
                                true,
                                profile
                        );
                        Misc.free(columns.getAndSetQuick(secondaryIndex, null));
                    }
                } else {
                    assert partitionFormat == PartitionFormat.PARQUET;
                    Misc.free(columns.getAndSetQuick(primaryIndex, null));
                    Misc.free(columns.getAndSetQuick(secondaryIndex, null));
                }

                columnTops.setQuick(columnBase / 2 + columnIndex, columnTop);

                // getIndexReader() serves a Delta partition's indexes from its catalog, never from this cache. A
                // reader cached before the partition's first Delta write must not reopen the folder's index files,
                // which the catalog removes once their base retires. A metadata reload runs before the partitions
                // are reconciled, so find the partition by its timestamp.
                if (!preserveIndexReaders) {
                    if (metadata.isColumnIndexed(columnIndex) && !hasDelta(partitionTimestamp)) {
                        final IndexReader indexReader = getReusableIndexReader(indexReaders, primaryIndex, columnIndex, false);
                        // A closed reader is only kept for reuse: getIndexReader() opens it when a query needs the index.
                        if (indexReader != null && indexReader.isOpen()) {
                            indexReader.of(configuration, path.trimTo(plen), name, columnTxn, partitionTxn, columnTop, metadata, columnVersionReader, partitionTimestamp);
                        }
                    } else {
                        Misc.free(indexReaders.getAndSetQuick(primaryIndex, null));
                        Misc.free(indexReaders.getAndSetQuick(secondaryIndex, null));
                    }
                }
            } else {
                Misc.free(columns.getAndSetQuick(primaryIndex, NullMemoryCMR.INSTANCE));
                Misc.free(columns.getAndSetQuick(secondaryIndex, NullMemoryCMR.INSTANCE));
                if (!preserveIndexReaders) {
                    // the appropriate index for NUllColumn will be created lazily when requested
                    // these indexes have state and may not always be required
                    Misc.free(indexReaders.getAndSetQuick(primaryIndex, null));
                    Misc.free(indexReaders.getAndSetQuick(secondaryIndex, null));
                }

                // Column is not present in the partition. Set column top to be the size of the partition.
                columnTops.setQuick(columnBase / 2 + columnIndex, partitionRowCount);
            }
        } finally {
            path.trimTo(plen);
        }
    }

    /**
     * How many file rows a mapping of {@code partitionIndex} must cover: as far as the partition's highest live piece
     * reaches, NOT {@code E}. Nothing here resolves a row outside a piece, so the dead space above the last one is
     * bytes this reader can never ask for - and mapping them would make TRIM-FILES, which cuts exactly those bytes,
     * wait for every reader of the partition's current shape to go.
     */
    public long getFileRowCount(int partitionIndex, long liveRowCount) {
        if (partitionIndex < 0 || !txFile.isPartitionComposite(partitionIndex)) {
            return liveRowCount;
        }
        return getGeometry(partitionIndex).getLiveFileExtent(partitionIndex);
    }

    /**
     * Updates boundaries of all columns in partition.
     * <p>
     * The name txn and the partition's max column name txn the callers compare say nothing about column TOPS: a
     * {@code _cv} commit can move one in place (MAKE-PLAIN's clamp, a split's trim), and the file then starts at
     * the new top. So when {@code _cv} moved, each column's cached top is refreshed from its record before the
     * mapping is sized - one record lookup per column, on the rare commit that changes column versions.
     *
     * @param partitionIndex         index of partition
     * @param rowCount               number of rows in partition
     * @param isColumnVersionChanged whether {@code _cv} changed since this partition was last reconciled
     */
    private boolean reloadColumnFiles(int partitionIndex, long rowCount, boolean isColumnVersionChanged) {
        final int columnBase = getColumnBase(partitionIndex);
        final long partitionTimestamp = openPartitionInfo.getQuick(partitionIndex * PARTITIONS_SLOT_SIZE);
        for (int i = 0; i < columnCount; i++) {
            final int index = getPrimaryColumnIndex(columnBase, i);
            MemoryCMR mem1 = columns.getQuick(index);
            if (mem1 == null) {
                continue; // column was never opened — nothing to grow
            }

            if (isColumnVersionChanged) {
                // _cv records are keyed by the WRITER index; a column without a record keeps the top it was
                // opened with, which reloadColumnAt derived from the column's add time alone.
                final int recordIndex = columnVersionReader.getRecordIndex(partitionTimestamp, metadata.getWriterIndex(i));
                if (recordIndex > -1) {
                    columnTops.setQuick(columnBase / 2 + i, columnVersionReader.getColumnTopByIndex(recordIndex));
                }
            }

            long columnFilesRowCount = rowCount - getColumnTop(columnBase, i);
            if (columnFilesRowCount > 0) {
                if (mem1 == NullMemoryCMR.INSTANCE) {
                    return false;
                }
                final int columnType = metadata.getColumnType(i);
                final MemoryCMRDetachedImpl primaryMem = (MemoryCMRDetachedImpl) mem1;
                primaryMem.setHugePageMinBytes(ColumnType.isVarSize(columnType) ? 0 : getHugePageMinBytes());
                if (!growColumn(
                        primaryMem,
                        (MemoryCMRDetachedImpl) columns.getQuick(index + 1),
                        columnType,
                        columnFilesRowCount
                )) {
                    return false;
                }
            }
            closeIndexReader(columnBase, i);
        }
        return true;
    }

    private boolean reloadColumnVersion(long columnVersion, long deadline) {
        if (columnVersionReader.getVersion() == columnVersion
                // Unlike the absolute deadline readTxnSlow()/reloadMetadata() take: a consistent _cv behind the
                // version _txn names is terminal, and the reader throws it by name without waiting on any clock.
                || columnVersionReader.readSafe(clock, configuration.getSpinLockTimeout(), columnVersion)) {
            return true;
        }
        // _cv is ahead of the _txn record we loaded: a commit in flight has published _cv but not yet _txn.
        // That one is worth waiting for, on this reload's deadline, then _txn is re-read. The reader loads no
        // column versions until _txn names them: the commit can still roll back, and the next one reuse its
        // version number.
        if (clock.getTicks() > deadline) {
            throw CairoException.critical(0).put("Column Version read timeout [src=reader, table=").put(tableToken)
                    .put(", txnColumnVersion=").put(columnVersion)
                    .put(", cvVersion=").put(columnVersionReader.unsafeGetVersion())
                    .put(", timeout=").put(configuration.getSpinLockTimeout()).put("ms]");
        }
        Os.pause();
        return false;
    }

    private boolean reloadMetadata(int txnMetadataVersion, long deadline, boolean reshuffleColumns) {
        // create transition index, which will help us reuse already open resources
        if (txnMetadataVersion == metadata.getMetadataVersion()) {
            return true;
        }

        while (true) {
            try {
                if (!metadata.prepareTransition(txnMetadataVersion)) {
                    if (clock.getTicks() < deadline) {
                        return false;
                    }
                    throw CairoException.critical(0).put("Metadata read timeout [src=reader, timeout=").put(configuration.getSpinLockTimeout()).put("ms]");
                }
            } catch (CairoException ex) {
                // This is a temporary solution until we can get multiple versions of metadata not overwriting each other
                TableUtils.handleMetadataLoadException(tableToken, deadline, ex, configuration.getMillisecondClock(), configuration.getSpinLockTimeout());
                continue;
            }

            assert !reshuffleColumns || metadata.getColumnCount() == this.columnCount;
            final TableReaderMetadataTransitionIndex transitionIndex = metadata.applyTransition();
            if (reshuffleColumns) {
                reshuffleColumns(transitionIndex);
            }
            return true;
        }
    }

    private void reloadMetadataFrom(TableReaderMetadata srcMeta, boolean reshuffleColumns) {
        // create transition index, which will help us reuse already open resources
        if (srcMeta.getMetadataVersion() == metadata.getMetadataVersion()) {
            return;
        }

        assert !reshuffleColumns || metadata.getColumnCount() == this.columnCount;
        final TableReaderMetadataTransitionIndex transitionIndex = metadata.applyTransitionFrom(srcMeta);
        if (reshuffleColumns) {
            reshuffleColumns(transitionIndex);
        }
    }

    private void reloadSlow(boolean reshuffle) {
        final long deadline = clock.getTicks() + configuration.getSpinLockTimeout();
        do {
            // Reload txn
            readTxnSlow(deadline);
            // Reload _meta if the structure version updated, reload _cv if column version updated
        } while (
            // Reload column versions, column version used in metadata reload column shuffle
                !reloadColumnVersion(txFile.getColumnVersion(), deadline)
                        // Start again if _meta with the matching structure version cannot be loaded
                        || !reloadMetadata(txFile.getMetadataVersion(), deadline, reshuffle)
        );
    }

    private void reloadSymbolMapCounts() {
        for (int i = 0; i < columnCount; i++) {
            if (!ColumnType.isSymbol(metadata.getColumnType(i))) {
                continue;
            }
            symbolMapReaders.getQuick(i).updateSymbolCount(txFile.getSymbolValueCount(metadata.getDenseSymbolIndex(i)));
        }
    }

    private void renewSymbolMapReader(SymbolMapReader reader, int columnIndex) {
        if (ColumnType.isSymbol(metadata.getColumnType(columnIndex))) {
            final int writerColumnIndex = metadata.getWriterIndex(columnIndex);
            final long symbolTableNameTxn = columnVersionReader.getSymbolTableNameTxn(writerColumnIndex);
            String columnName = metadata.getColumnName(columnIndex);
            if (!(reader instanceof SymbolMapReaderImpl symbolMapReader)) {
                reader = new SymbolMapReaderImpl(configuration, path.trimTo(rootLen), columnName, symbolTableNameTxn, 0, symbolMapCachePool, txFile.getTruncateVersion());
            } else {
                // Fully reopen the symbol map reader only when necessary
                if (symbolMapReader.needsReopen(symbolTableNameTxn, txFile.getTruncateVersion())) {
                    symbolMapReader.of(configuration, path.trimTo(rootLen), columnName, symbolTableNameTxn, 0, symbolMapCachePool, txFile.getTruncateVersion());
                }
            }
        } else {
            if (reader instanceof SymbolMapReaderImpl) {
                ((SymbolMapReaderImpl) reader).close();
                reader = null;
            }
        }
        symbolMapReaders.setQuick(columnIndex, reader);
    }

    private boolean hasIndexedColumns() {
        for (int i = 0; i < columnCount; i++) {
            if (metadata.isColumnIndexed(i)) {
                return true;
            }
        }
        return false;
    }

    private void resetAllColumnsOpenFlag() {
        resetAllColumnsOpenFlag(false);
    }

    private void resetAllColumnsOpenFlag(boolean isForceParquet) {
        final boolean isResetParquet = isForceParquet || hasIndexedColumns();
        for (int i = 0; i < partitionCount; i++) {
            final int offset = i * PARTITIONS_SLOT_SIZE;
            if (openPartitionInfo.getQuick(offset + PARTITIONS_SLOT_OFFSET_SIZE) > -1) {
                if (isResetParquet || openPartitionInfo.getQuick(offset + PARTITIONS_SLOT_OFFSET_FORMAT) != PartitionFormat.PARQUET) {
                    openPartitionInfo.setQuick(offset + PARTITIONS_SLOT_OFFSET_ACTIVE_COLUMNS_OPEN, 0);
                }
            }
        }
    }

    private void reshuffleColumns(TableReaderMetadataTransitionIndex transitionIndex) {
        final int columnCount = metadata.getColumnCount();

        int columnCountShl = getColumnBits(columnCount);
        // when a column is added, we cannot easily reshuffle columns in-place,
        // the reason is that we'd have to create gaps in the column list between
        // partitions. It is possible in theory, but this could be an algo for
        // another day.
        if (columnCountShl > this.columnCountShl) {
            createNewColumnList(columnCount, transitionIndex, columnCountShl);
        } else {
            reshuffleColumns(columnCount, transitionIndex);
        }
        // rearrange symbol map reader list
        reshuffleSymbolMapReaders(transitionIndex, columnCount);
        this.columnCount = columnCount;
        resetAllColumnsOpenFlag(true);
        reloadSymbolMapCounts();
    }

    private void reshuffleColumns(int columnCount, TableReaderMetadataTransitionIndex transitionIndex) {
        LOG.debug().$("reshuffling columns file list [table=").$(tableToken).I$();
        int iterateCount = Math.max(columnCount, this.columnCount);

        for (int partitionIndex = 0; partitionIndex < partitionCount; partitionIndex++) {
            int base = getColumnBase(partitionIndex);
            try {
                long partitionRowCount = openPartitionInfo.getQuick(partitionIndex * PARTITIONS_SLOT_SIZE + PARTITIONS_SLOT_OFFSET_SIZE);
                if (partitionRowCount > -1 && (partitionRowCount = closeRewrittenPartitionFiles(partitionIndex, base)) > -1) {
                    for (int i = 0; i < iterateCount; i++) {
                        final int copyFrom = transitionIndex.getCopyFromIndex(i);

                        if (transitionIndex.closeColumn(i)) {
                            // This column is deleted (not moved).
                            // Close all files
                            closePartitionColumn(base, i);
                        }

                        // We should only remove columns from existing metadata if column count has reduced.
                        // And we should not attempt to reload columns, which have no matches in the metadata
                        if (i < columnCount) {
                            if (copyFrom == i) {
                                // It appears that the column hasn't changed its position. There are three possibilities here:
                                // 1. The column has been forced out of the reader via closeColumnForRemove(). This is required
                                //    on Windows before column can be deleted. In this case, we must check for marker
                                //    instance and the column from disk
                                // 2. The column hasn't been altered, and we can skip to the next column.
                                final int primaryIndex = getPrimaryColumnIndex(base, i);
                                final MemoryCMR col = columns.getQuick(primaryIndex);
                                if (col instanceof NullMemoryCMR
                                        || (col != null && !isColumnOpen(primaryIndex, metadata.getColumnType(i)))) {
                                    reloadColumnAt(
                                            partitionIndex,
                                            path,
                                            columns,
                                            columnTops,
                                            indexes,
                                            base,
                                            i,
                                            partitionRowCount,
                                            ReaderScanProfile.DEFAULT
                                    );
                                }
                            } else if (copyFrom > -1) {
                                copyColumns(base, copyFrom, columns, columnTops, indexes, base, i);
                            } else if (copyFrom != Integer.MIN_VALUE) {
                                // new instance
                                reloadColumnAt(
                                        partitionIndex,
                                        path,
                                        columns,
                                        columnTops,
                                        indexes,
                                        base,
                                        i,
                                        partitionRowCount,
                                        ReaderScanProfile.DEFAULT
                                );
                            }
                        }
                    }
                }
            } finally {
                path.trimTo(rootLen);
            }
        }
    }

    private void reshuffleSymbolMapReaders(TableReaderMetadataTransitionIndex transitionIndex, int columnCount) {
        if (columnCount > this.columnCount) {
            symbolMapReaders.setPos(columnCount);
        }

        // index structure is
        // [action: int, copy from:int]

        // action: if -1 then current column in slave is deleted or renamed, else it's reused
        // "copy from" >= 0 indicates that column is to be copied from slave position
        // "copy from" < 0  indicates that column is new and should be taken from updated metadata position
        // "copy from" == Integer.MIN_VALUE  indicates that column is deleted for good and should not be re-added from any source

        for (int i = 0, n = Math.max(columnCount, this.columnCount); i < n; i++) {
            if (transitionIndex.closeColumn(i)) {
                // deleted
                Misc.freeIfCloseable(symbolMapReaders.getAndSetQuick(i, null));
            }

            final int replaceWith = transitionIndex.getCopyFromIndex(i);
            if (replaceWith > -1) {
                SymbolMapReader rdr = symbolMapReaders.getQuick(replaceWith);
                renewSymbolMapReader(rdr, i);
            } else if (replaceWith != Integer.MIN_VALUE) {
                // new instance
                renewSymbolMapReader(null, i);
            }
        }
    }

    private void setPartitionBaseId(int partitionIndex, long baseId) {
        if (partitionFrameStates != null) {
            partitionFrameStates.setQuick(partitionIndex * PARTITION_STATES_SLOT_SIZE + PARTITION_STATES_SLOT_OFFSET_BASE_ID, baseId);
        }
    }

    protected final void closeWithoutGoPassive() {
        close0(false);
    }

    public record HistoricalColumn(int partitionIndex, int columnId, MemoryCMR data, MemoryCMR aux,
                                   long top) implements Closeable {
        @Override
        public void close() {
            Misc.free(data);
            Misc.free(aux);
        }
    }
}
