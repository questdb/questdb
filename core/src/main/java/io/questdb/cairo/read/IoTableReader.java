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


package io.questdb.cairo.read;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.PartitionGeometry;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.PartitionFrameSource;
import io.questdb.cairo.sql.PartitionFrameState;
import io.questdb.griffin.engine.functions.table.ParquetFooterCache;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

/**
 * Opens the partitions of a table reader's snapshot for explicit reads of their files: it resolves each column's file
 * and top in a native partition from the snapshot as the reader would, or the file of a Parquet partition, and opens
 * the files, through the page cache or past it, without mapping them. It finds the rows of a timestamp interval in a
 * native partition with reads of the designated timestamp column, which it opens alone for a search. The reader stays
 * the caller's.
 * <p>
 * The opens of the files of a partition and the searches of the rows of an interval run as tasks of the caller's
 * queue, see {@link FileTask}, on the threads of its pool, so that the thread that claims the rows of a partition
 * waits for them with saved state rather than for the disk: the completion of each task runs the reader's listener.
 * A task takes from the snapshot what it needs as it is submitted, so it reads nothing of the table reader, and a task
 * its owner lets go of while it runs lets go of what it holds as it completes: no thread waits for a task. Partitions
 * are bound and searched by one thread at a time; their files open on any thread.
 */
public final class IoTableReader implements QuietCloseable {
    private static final Runnable NO_LISTENER = () -> {
    };
    private static final int SEARCH_BLOCK_BYTES = Files.DIRECT_IO_ALIGNMENT;
    private final IntList columnIndexes = new IntList();
    private final String dbRoot;
    private final PartitionFrameSource deltaSource = new PartitionFrameSource();
    private final FilesFacade ff;
    private final long gapBytes;
    // learns that an open or a search completed, on the thread that ran it
    private final Runnable listener;
    private final ObjList<IoPartition> partitions = new ObjList<>();
    // the path + stat buffer slots the opens that run at once build, one each, freed when the reader clears or closes
    private final ObjList<PathSlot> sparePaths = new ObjList<>();
    // the variable-size VARCHAR columns whose consumers read only aux (.i) headers, never .d data; null when none
    private @Nullable IntHashSet auxOnlyColumns;
    private Object bindLock = this;
    // explicit FD cache installed by caller (survives clear()); overrides queue's cache when non-null
    private @Nullable IoFdCache explicitFdCache;
    // active FD cache for the bound execution (from explicitFdCache or queue.getFdCache())
    private @Nullable IoFdCache fdCache;
    private boolean isDirect;
    private boolean isPathsActive;
    private boolean isPathsClosed;
    private @Nullable FileReadQueue queue;
    // the columns of the read whose files the partitions it binds open, every column when null
    private @Nullable IntHashSet readColumns;
    private TableReader reader;
    // the search of the rows of an interval, which a clear that finds it in progress hands to it, see clear()
    private @Nullable Search search;
    private int timestampIndex = -1;

    public IoTableReader(CairoConfiguration configuration) {
        this(configuration, NO_LISTENER);
    }

    /**
     * The reader whose opens and searches run {@code listener} as they complete, see {@link FileTask#complete()}.
     */
    public IoTableReader(CairoConfiguration configuration, Runnable listener) {
        this.ff = configuration.getFilesFacade();
        this.dbRoot = configuration.getDbRoot();
        this.gapBytes = configuration.getBatchReadLateGapBytes();
        this.listener = listener;
    }

    /**
     * Takes a reference to the files of partition {@code partitionIndex}, and starts to open them unless they are
     * open, see {@link IoPartition#getPendingOpen()}.
     */
    public IoPartition acquirePartition(int partitionIndex) {
        IoPartition partition = partitions.getQuiet(partitionIndex);
        // a partition whose last release handed the open in progress the close of its files stays with that open
        if (partition == null || !partition.acquire(partitionIndex, queue)) {
            partition = new IoPartition(this, ff, columnIndexes);
            partitions.extendAndSet(partitionIndex, partition);
            final boolean isAcquired = partition.acquire(partitionIndex, queue);
            assert isAcquired;
        }
        return partition;
    }

    /**
     * Lets go of the search, closing the designated timestamp file it opened, also when the close fails, or hands a
     * search in progress the close of that file; forgets the snapshot. Every partition must have been released, but for
     * the references of released windows whose reads are in flight: the reader forgets such a partition, whose last read
     * closes its files, and opens the partition anew, as it does one whose last release handed its open in progress the
     * close of the files, see {@link #acquirePartition}.
     */
    public void clear() {
        for (int i = 0, n = partitions.size(); i < n; i++) {
            final IoPartition partition = partitions.getQuick(i);
            if (partition != null) {
                assert partition.isHeldByReadsAlone() : "partition still read";
                if (partition.isOpen()) {
                    partitions.setQuick(i, null);
                }
            }
        }
        try {
            if (search != null && !search.release()) {
                search = null;
            }
        } finally {
            synchronized (bindLock) {
                reader = null;
                queue = null;
                fdCache = explicitFdCache;
                readColumns = null;
                auxOnlyColumns = null;
            }
            synchronized (sparePaths) {
                isPathsActive = false;
                Misc.freeObjListAndClear(sparePaths);
            }
        }
    }

    @Override
    public void close() {
        try {
            clear();
        } finally {
            partitions.clear();
            search = Misc.free(search);
            synchronized (sparePaths) {
                isPathsActive = false;
                isPathsClosed = true;
                Misc.freeObjListAndClear(sparePaths);
            }
        }
    }

    /**
     * The piece of the composite partition that holds {@code row}, or -1 for a partition of one piece.
     */
    public int findPiece(IoPartition partition, long row) {
        final PartitionGeometry geometry = partition.getGeometry();
        return geometry != null ? geometry.findPieceByRow(partition.getPartitionIndex(), row) : -1;
    }

    /**
     * The first row of {@code [rowLo, rowHi)} of partition {@code partitionIndex} whose designated timestamp is above
     * {@code timestamp}, or at least {@code timestamp} when {@code isAtLeast}; {@code rowHi} when there is none. The
     * search reads the designated timestamp file on this thread, which it opens alone. The file stays open for the
     * searches of the partition that follow, until a search of another partition or {@link #clear()}. No search of
     * {@link #searchInterval} may be in flight.
     */
    public long findRow(int partitionIndex, long timestamp, long rowLo, long rowHi, boolean isAtLeast) {
        return prepareSearch(partitionIndex, reader.getPartitionRowCountFromMetadata(partitionIndex)).find(timestamp, rowLo, rowHi, isAtLeast);
    }

    /**
     * The columns of the read, which the partitions open.
     */
    public int getColumnCount() {
        return columnIndexes.size();
    }

    public CharSequence getColumnName(int columnIndex) {
        return reader.getMetadata().getColumnName(columnIndexes.getQuick(columnIndex));
    }

    public int getColumnType(int columnIndex) {
        return reader.getMetadata().getColumnType(columnIndexes.getQuick(columnIndex));
    }

    /**
     * The largest gap between two ranges of a column file that one read of selected rows spans, see {@link ExtentPlan}.
     */
    public long getGapBytes() {
        return gapBytes;
    }

    public int getPartitionCount() {
        return reader.getPartitionCount();
    }

    /**
     * The row past the last row of {@code piece} of the partition, see {@link #findPiece}: the rows of the partition
     * for a partition of one piece.
     */
    public long getPieceRowHi(IoPartition partition, int piece) {
        if (piece < 0) {
            return partition.getRowCount();
        }
        final PartitionGeometry geometry = partition.getGeometry();
        final int partitionIndex = partition.getPartitionIndex();
        return geometry.getPieceCumulativeLo(partitionIndex, piece) + geometry.getPieceRowCount(partitionIndex, piece);
    }

    /**
     * The first row of {@code piece} of the partition, see {@link #findPiece}: 0 for a partition of one piece.
     */
    public long getPieceRowLo(IoPartition partition, int piece) {
        return piece < 0 ? 0 : partition.getGeometry().getPieceCumulativeLo(partition.getPartitionIndex(), piece);
    }

    /**
     * What a partition row of {@code piece} of the partition adds to become a file row, see {@link #findPiece}: 0 for
     * a partition of one piece.
     */
    public long getPieceShift(IoPartition partition, int piece) {
        return piece < 0 ? 0 : partition.getGeometry().getPieceShift(partition.getPartitionIndex(), piece);
    }

    /**
     * The alignment of the offsets and lengths of the reads of column files: a block of the device for reads past the
     * page cache, a long for reads through it.
     */
    public long getReadAlignment() {
        return isDirect ? Files.DIRECT_IO_ALIGNMENT : Long.BYTES;
    }

    /**
     * The row past the last row of the interval of the last {@link #searchInterval}, which completed; throws what failed
     * the search.
     */
    public long getSearchRowHi() {
        search.check();
        return search.rowHi;
    }

    /**
     * The first row of the interval of the last {@link #searchInterval}, which completed; throws what failed the search.
     */
    public long getSearchRowLo() {
        search.check();
        return search.rowLo;
    }

    public TableReader getTableReader() {
        return reader;
    }

    /**
     * As {@link #of(TableReader, IntList, boolean, boolean, FileReadQueue)}, opening and searching on the calling thread.
     */
    public void of(TableReader reader, IntList columnIndexes, boolean isSearching, boolean isDirect) {
        of(reader, columnIndexes, isSearching, isDirect, null);
    }

    /**
     * Binds the snapshot of {@code reader}, which shares the partitions of the snapshot, for reads of
     * {@code columnIndexes}, the reader's indexes of the columns of the read, through the page cache or, when
     * {@code isDirect}, past it. With {@code isSearching}, it finds rows with {@link #findRow} and
     * {@link #searchInterval}. The opens and the searches of intervals run as tasks of {@code queue}, or on the calling
     * thread without one.
     */
    public void of(TableReader reader, IntList columnIndexes, boolean isSearching, boolean isDirect, @Nullable FileReadQueue queue) {
        clear();
        // the drivers read the geometry of a composite partition concurrently, which only the snapshot freezes
        assert reader.getSharedPartitions() != null : "reader shares no snapshot";
        this.reader = reader;
        this.isDirect = isDirect;
        this.queue = queue;
        this.fdCache = explicitFdCache != null ? explicitFdCache : (queue != null ? queue.getFdCache() : null);
        this.columnIndexes.clear();
        this.columnIndexes.addAll(columnIndexes);
        timestampIndex = isSearching ? reader.getMetadata().getTimestampIndex() : -1;
        assert !isSearching || timestampIndex > -1;
        synchronized (sparePaths) {
            isPathsActive = !isPathsClosed;
        }
    }

    /**
     * Installs an explicit {@link IoFdCache} to reuse read-only partition descriptors across executions.
     */
    public void setFdCache(@Nullable IoFdCache fdCache) {
        this.explicitFdCache = fdCache;
        this.fdCache = fdCache;
    }

    /**
     * Installs an external synchronization lock shared across readers of the same {@link TableReader}
     * snapshot so async Delta catalog opens serialize cleanly.
     */
    public void setBindLock(Object bindLock) {
        this.bindLock = bindLock;
    }

    /**
     * Marks the VARCHAR columns in {@code auxOnlyColumns} as aux-only in native partitions this reader binds from now
     * on: the partition opens only their aux (.i) file and leaves their data (.d) file closed.
     */
    public void setAuxOnlyColumns(@Nullable IntHashSet auxOnlyColumns) {
        synchronized (bindLock) {
            this.auxOnlyColumns = auxOnlyColumns;
        }
    }

    /**
     * Leaves the files of the columns of the read that {@code readColumns} lacks closed in the partitions the reader
     * binds from now on, as no window reads them: their tops still bound the rows of a window. Every column's files
     * open when {@code readColumns} is null, as they do after {@link #of}.
     */
    public void setReadColumns(@Nullable IntHashSet readColumns) {
        synchronized (bindLock) {
            this.readColumns = readColumns;
        }
    }

    /**
     * Starts the search of the rows of partition {@code partitionIndex}, of {@code rowCount} rows, whose designated
     * timestamps lie in {@code [timestampLo, timestampHi]}, see {@link #findRow}, as a task of the reader's queue, and
     * returns it; the caller waits for it before it takes its rows, see {@link #getSearchRowLo()}. One search runs at a
     * time.
     */
    public FileTask searchInterval(int partitionIndex, long rowCount, long timestampLo, long timestampHi) {
        // a scan that searches intervals binds a queue, see of
        assert queue != null : "interval searched without a queue";
        final Search search = prepareSearch(partitionIndex, rowCount);
        search.of(queue, timestampLo, timestampHi);
        queue.submit(search);
        return search;
    }

    /**
     * Checks whether the partition (or unpartitioned table) directory still exists after a file open
     * failure, returning {@code original} when the directory is present or a missing-partition /
     * missing-data-directory {@link CairoException} when it is gone.
     * <p>
     * Note: trims {@code path} in place to {@code partitionPathLen}.
     */
    public static CairoException missingPartitionOrRethrow(
            FilesFacade ff,
            Path path,
            int partitionPathLen,
            String tableName,
            int timestampType,
            int partitionBy,
            long partitionTimestamp,
            CairoException original
    ) {
        if (ff.exists(path.trimTo(partitionPathLen).$())) {
            return original;
        }
        if (PartitionBy.isPartitioned(partitionBy)) {
            final StringSink partName = new StringSink();
            TableUtils.setSinkForNativePartition(partName, timestampType, partitionBy, partitionTimestamp, -1);
            return CairoException.critical(0)
                    .put("Partition '").put(partName)
                    .put("' does not exist in table '").put(tableName)
                    .put("' directory. Run [ALTER TABLE ").put(tableName)
                    .put(" FORCE DROP PARTITION LIST '").put(partName)
                    .put("'] to repair the table or the database from the backup.");
        }
        return CairoException.critical(0)
                .put("Table '").put(tableName)
                .put("' data directory does not exist on the disk at ")
                .put(path)
                .put(". Restore data on disk or drop the table.");
    }

    /**
     * Opens {@code file} for reads through the page cache or, when {@code isDirect}, past it, outside the descriptor
     * cache in either case: the reads share no mapping with other readers of the file, and the cache would copy the
     * path of every file it holds no descriptor of yet, which an execution opens anew.
     */
    public static long open(FilesFacade ff, LPSZ file, boolean isDirect) {
        final long fd = isDirect ? ff.openRODirect(file) : ff.openRONoCache(file);
        if (fd < 0) {
            throw CairoException.critical(ff.errno()).put("could not open column file [path=").put(file).put(']');
        }
        return fd;
    }

    private static int normalizeType(int columnType) {
        return ColumnType.tagOf(columnType) == ColumnType.VARCHAR_SLICE ? ColumnType.VARCHAR : columnType;
    }

    /**
     * Binds {@code partition}, which is closed, to partition {@code partitionIndex} of the snapshot, with the geometry
     * that the snapshot froze when the partition is composite, and with the top, name, type and file txn of each of its
     * columns, or the size of its Parquet file, which the open of its files reads. It throws, as it allocates the geometry,
     * before it changes the partition.
     */
    void bind(IoPartition partition, int partitionIndex) {
        partition.setFdCache(fdCache);
        if (reader.getTxFile().getPartitionHasDelta(partitionIndex)
                || reader.getTxFile().isPartitionDeltaActive(partitionIndex)) {
            partition.ofPendingDelta(partitionIndex, isDirect, reader, reader.getSharedPartitions());
            return;
        }
        bindNonDelta(reader, partition, partitionIndex, isDirect);
    }

    void bindPendingDelta(IoPartition partition) {
        final TableReader r = partition.getPinnedDeltaReader();
        assert r != null;
        final int partitionIndex = partition.getPartitionIndex();
        synchronized (bindLock) {
            if (partition.isHandedOff() || this.reader != r) {
                partition.markDeltaBound();
                return;
            }
            final long state = r.getOrOpenExplicitDeltaState(partitionIndex, deltaSource);
            if (state != 0) {
                final int kind = deltaSource.getKind();
                if (kind == PartitionFrameSource.REMOTE_PARQUET) {
                    throw CairoException.critical(0)
                            .put("explicit IO cannot read remote catalog partition [partitionIndex=")
                            .put(partitionIndex).put(']');
                }
                final boolean isParquet = kind == PartitionFrameSource.PARQUET;
                if (!isParquet && r.getColumnVersionReader().getVersion() < deltaSource.getColumnVersion()) {
                    throw CairoException.critical(0)
                            .put("native base column version is newer than reader [partitionIndex=").put(partitionIndex)
                            .put(", sourceVersion=").put(deltaSource.getColumnVersion())
                            .put(", readerVersion=").put(r.getColumnVersionReader().getVersion()).put(']');
                }
                final long timestamp = r.getPartitionTimestampByIndex(partitionIndex);
                final TableReaderMetadata metadata = r.getMetadata();
                final long baseRowCount = PartitionFrameState.getBasePartitionRowCount(state);
                final long nameTxn = deltaSource.getPartitionNameTxn();
                // Keep base files and Delta Run/Part extents in the same I/O mode (never split-brain O_DIRECT vs buffered).
                final boolean isPartDirect = r.isPartitionFrameStateExplicitIo(state)
                        ? r.isPartitionFrameStateDirectIo(state)
                        : partition.isDirect();
                partition.of(partitionIndex, baseRowCount, baseRowCount, null, r.getTableToken().getTableName(),
                        r.getTableToken().getDirName(), metadata.getTimestampType(), r.getPartitionedBy(), timestamp,
                        nameTxn, isPartDirect);
                partition.setDeltaState(state, baseRowCount == 0);
                if (baseRowCount > 0) {
                    if (isParquet) {
                        partition.setParquet(PartitionFrameState.getParquetFileSize(state), deltaSource.getMetadataSlot());
                    } else {
                        final IntList boundIndexes = partition.getColumnIndexes();
                        final IntHashSet readCols = this.readColumns;
                        final int tsIdx = metadata.getTimestampIndex();
                        final int keyCount = PartitionFrameState.getDedupKeyCount(state);
                        for (int i = 0, n = boundIndexes.size(); i < n; i++) {
                            final int columnIndex = boundIndexes.getQuick(i);
                            boolean isColRead = readCols == null || readCols.contains(i) || columnIndex == tsIdx;
                            if (!isColRead && keyCount > 0) {
                                final int origWriterIdx = metadata.getOriginalWriterIndex(columnIndex);
                                final int normColType = normalizeType(metadata.getColumnType(columnIndex));
                                for (int k = 0; k < keyCount; k++) {
                                    if (PartitionFrameState.getDedupKeyColumnId(state, k) == origWriterIdx
                                            && normalizeType(PartitionFrameState.getDedupKeyType(state, k)) == normColType) {
                                        isColRead = true;
                                        break;
                                    }
                                }
                            }
                            partition.addColumn(r.getColumnFileTop(timestamp, columnIndex, baseRowCount),
                                    metadata.getColumnName(columnIndex), metadata.getColumnType(columnIndex),
                                    r.getColumnFileTxn(timestamp, columnIndex), isColRead);
                        }
                    }
                }
            } else {
                bindNonDelta(r, partition, partitionIndex, partition.isDirect());
            }
            partition.markDeltaBound();
        }
    }

    private void bindNonDelta(TableReader r, IoPartition partition, int partitionIndex, boolean isPartDirect) {
        final long timestamp = r.getPartitionTimestampByIndex(partitionIndex);
        final TableReaderMetadata metadata = r.getMetadata();
        final long rowCount = r.getPartitionRowCountFromMetadata(partitionIndex);
        final @Nullable PartitionGeometry geometry = r.getTxFile().isPartitionComposite(partitionIndex)
                ? r.getGeometry(partitionIndex) : null;
        final long fileRowCount = r.getFileRowCount(partitionIndex, rowCount);
        partition.of(partitionIndex, rowCount, fileRowCount, geometry, r.getTableToken().getTableName(),
                r.getTableToken().getDirName(), metadata.getTimestampType(), r.getPartitionedBy(), timestamp,
                r.getTxFile().getPartitionNameTxn(partitionIndex), isPartDirect);
        if (r.getTxFile().isPartitionParquet(partitionIndex)) {
            partition.setParquet(r.getTxFile().getPartitionParquetFileSize(partitionIndex));
            return;
        }
        final IntList boundIndexes = partition.getColumnIndexes();
        final IntHashSet readCols = this.readColumns;
        final IntHashSet auxOnlyCols = this.auxOnlyColumns;
        for (int i = 0, n = boundIndexes.size(); i < n; i++) {
            final int columnIndex = boundIndexes.getQuick(i);
            final int columnType = metadata.getColumnType(columnIndex);
            final boolean isColRead = readCols == null || readCols.contains(i);
            final boolean isAuxOnly = isColRead
                    && auxOnlyCols != null
                    && auxOnlyCols.contains(i)
                    && ColumnType.tagOf(columnType) == ColumnType.VARCHAR;
            partition.addColumn(
                    r.getColumnFileTop(timestamp, columnIndex, fileRowCount),
                    metadata.getColumnName(columnIndex),
                    columnType,
                    r.getColumnFileTxn(timestamp, columnIndex),
                    isColRead,
                    isAuxOnly
            );
        }
    }

    void onTaskComplete() {
        listener.run();
    }

    /**
     * Attempts to satisfy a native or Parquet partition's file descriptors (and resolved Parquet
     * {@code _pm} metadata) synchronously from {@link IoFdCache} without submitting a
     * {@link FileTask} to {@link FileReadPool}. For native partitions, any partial hits remain
     * attached to {@code partition} so the async fallback opens only the missing descriptors; for
     * Parquet partitions, nothing remains attached on a miss so the async fallback opens normally.
     */
    boolean tryOpenFilesFromCache(IoPartition partition, FileReadQueue queue) {
        if (partition.isPendingDelta() || partition.isDeltaOnly() || queue.hasReleaseObservers()) {
            return false;
        }
        final IoFdCache cache = partition.getFdCache();
        if (cache == null || !cache.isEnabledAndNonEmpty(ff)) {
            return false;
        }
        final PathSlot slot = takePath();
        try {
            final Path path = slot.path;
            path.of(dbRoot).concat(partition.getDirName());
            TableUtils.setPathForNativePartition(
                    path,
                    partition.getTimestampType(),
                    partition.getPartitionBy(),
                    partition.getPartitionTimestamp(),
                    partition.getNameTxn()
            );
            if (partition.isParquet()) {
                return partition.tryOpenParquetFileFromCache(path, cache, slot.ensureStatBuf());
            }
            final int partitionPathLen = path.size();
            final long fileRowCount = partition.getFileRowCount();
            final long statBuf = slot.ensureStatBuf();
            final boolean isPartDirect = partition.isDirect();
            for (int i = 0, n = partition.getColumnIndexes().size(); i < n; i++) {
                if (!partition.isRead(i) || partition.getTop(i) >= fileRowCount) {
                    continue;
                }
                final String name = partition.getColumnName(i);
                final long txn = partition.getColumnTxn(i);
                if (!partition.isAuxOnly(i)) {
                    final IoFdCache.CachedFd dataCached = cache.tryAcquire(
                            ff,
                            TableUtils.dFile(path.trimTo(partitionPathLen), name, txn),
                            isPartDirect,
                            statBuf
                    );
                    if (dataCached == null) {
                        return false;
                    }
                    partition.setDataFile(i, dataCached.getFd(), dataCached);
                }
                if (ColumnType.isVarSize(partition.getColumnType(i))) {
                    final IoFdCache.CachedFd auxCached = cache.tryAcquire(
                            ff,
                            TableUtils.iFile(path.trimTo(partitionPathLen), name, txn),
                            isPartDirect,
                            statBuf
                    );
                    if (auxCached == null) {
                        return false;
                    }
                    partition.setAuxFile(i, auxCached.getFd(), auxCached);
                }
            }
            return true;
        } finally {
            returnPath(slot);
        }
    }

    /**
     * Opens the files of {@code partition}, those of the columns that the read reads and the partition holds a file of, or
     * its Parquet file, on the thread that runs the open, from what the bind of the partition took from the snapshot; the
     * files it opened stay with the partition when an open fails.
     */
    void openFiles(IoPartition partition) {
        if (partition.isDeltaOnly()) {
            return;
        }
        final IoFdCache cache = partition.getFdCache();
        final boolean isCacheEnabled = cache != null && cache.isEnabled(ff);
        final PathSlot slot = takePath();
        try {
            final Path path = slot.path;
            final String dirName = partition.getDirName();
            path.of(dbRoot).concat(dirName);
            TableUtils.setPathForNativePartition(path, partition.getTimestampType(), partition.getPartitionBy(), partition.getPartitionTimestamp(),
                    partition.getNameTxn());
            final int partitionPathLen = path.size();
            try {
                if (partition.isParquet()) {
                    partition.openParquetFile(path, isCacheEnabled ? cache : null, isCacheEnabled ? slot.ensureStatBuf() : 0);
                    return;
                }
                final long fileRowCount = partition.getFileRowCount();
                final long statBuf = isCacheEnabled ? slot.ensureStatBuf() : 0;
                final boolean isPartDirect = partition.isDirect();
                for (int i = 0, n = partition.getColumnIndexes().size(); i < n; i++) {
                    if (!partition.isRead(i) || partition.getTop(i) >= fileRowCount) {
                        continue;
                    }
                    final String name = partition.getColumnName(i);
                    final long txn = partition.getColumnTxn(i);
                    if (!partition.isAuxOnly(i) && partition.getDataFd(i) == -1) {
                        if (isCacheEnabled) {
                            final IoFdCache.CachedFd dataCached = cache.openOrAcquire(
                                    ff,
                                    TableUtils.dFile(path.trimTo(partitionPathLen), name, txn),
                                    isPartDirect,
                                    dirName,
                                    statBuf
                            );
                            partition.setDataFile(i, dataCached.getFd(), dataCached);
                        } else {
                            final long dataFd = open(ff, TableUtils.dFile(path.trimTo(partitionPathLen), name, txn), isPartDirect);
                            partition.setDataFile(i, dataFd, null);
                        }
                    }
                    if (ColumnType.isVarSize(partition.getColumnType(i)) && partition.getAuxFd(i) == -1) {
                        if (isCacheEnabled) {
                            final IoFdCache.CachedFd auxCached = cache.openOrAcquire(
                                    ff,
                                    TableUtils.iFile(path.trimTo(partitionPathLen), name, txn),
                                    isPartDirect,
                                    dirName,
                                    statBuf
                            );
                            partition.setAuxFile(i, auxCached.getFd(), auxCached);
                        } else {
                            final long auxFd = open(ff, TableUtils.iFile(path.trimTo(partitionPathLen), name, txn), isPartDirect);
                            partition.setAuxFile(i, auxFd, null);
                        }
                    }
                }
            } catch (CairoException e) {
                if (partition.isDelta()) {
                    throw e;
                }
                throw missingPartitionOrRethrow(
                        ff,
                        path,
                        partitionPathLen,
                        partition.getTableName(),
                        partition.getTimestampType(),
                        partition.getPartitionBy(),
                        partition.getPartitionTimestamp(),
                        e
                );
            }
        } finally {
            returnPath(slot);
        }
    }

    /**
     * The search, idle, bound to the rows of partition {@code partitionIndex}, of {@code rowCount} rows, and to the file
     * of its designated timestamp, from the snapshot.
     */
    private Search prepareSearch(int partitionIndex, long rowCount) {
        assert timestampIndex > -1 : "reader binds no search";
        if (search == null) {
            search = new Search(ff, listener);
        }
        final Search prepared = search;
        assert !prepared.isPending() : "search runs";
        prepared.partitionIndex = partitionIndex;
        prepared.rowCount = rowCount;
        prepared.isDirect = isDirect;
        prepared.tableName = reader.getTableToken().getTableName();
        prepared.dirName = reader.getTableToken().getDirName();
        prepared.fdCache = fdCache;
        final long fileRowCount = reader.getFileRowCount(partitionIndex, rowCount);
        final long timestamp = reader.getPartitionTimestampByIndex(partitionIndex);
        prepared.top = reader.getColumnFileTop(timestamp, timestampIndex, fileRowCount);
        final LongList pieces = prepared.pieces;
        pieces.clear();
        if (reader.getTxFile().isPartitionComposite(partitionIndex)) {
            final PartitionGeometry geometry = reader.getGeometry(partitionIndex);
            for (int i = 0, n = geometry.getPieceCount(partitionIndex); i < n; i++) {
                pieces.add(geometry.getPieceCumulativeLo(partitionIndex, i) + geometry.getPieceRowCount(partitionIndex, i),
                        geometry.getPieceShift(partitionIndex, i));
            }
        }
        if (prepared.fdPartitionIndex != partitionIndex) {
            final Path path = prepared.path;
            path.of(dbRoot).concat(reader.getTableToken().getDirName());
            TableUtils.setPathForNativePartition(path, reader.getMetadata().getTimestampType(), reader.getPartitionedBy(), timestamp,
                    reader.getTxFile().getPartitionNameTxn(partitionIndex));
            prepared.partitionPathLen = path.size();
            prepared.timestampType = reader.getMetadata().getTimestampType();
            prepared.partitionBy = reader.getPartitionedBy();
            prepared.partitionTimestamp = timestamp;
            TableUtils.dFile(path, reader.getMetadata().getColumnName(timestampIndex), reader.getColumnFileTxn(timestamp, timestampIndex));
        }
        return prepared;
    }

    private void returnPath(PathSlot slot) {
        synchronized (sparePaths) {
            if (isPathsClosed || !isPathsActive) {
                slot.close();
            } else {
                sparePaths.add(slot);
            }
        }
    }

    private PathSlot takePath() {
        synchronized (sparePaths) {
            if (sparePaths.size() > 0) {
                return sparePaths.popLast();
            }
        }
        return new PathSlot();
    }

    private static final class PathSlot implements QuietCloseable {
        final Path path = new Path();
        long statBuf;

        @Override
        public void close() {
            Misc.free(path);
            if (statBuf != 0) {
                statBuf = Unsafe.free(statBuf, ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_TABLE_READER);
            }
        }

        long ensureStatBuf() {
            if (statBuf == 0) {
                statBuf = Unsafe.malloc(ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_TABLE_READER);
            }
            return statBuf;
        }
    }

    /**
     * The search of the rows of an interval of a partition, see {@link #searchInterval}, or of a timestamp, see
     * {@link #findRow}, on the thread that runs it, from what {@link #prepareSearch} took from the snapshot. It keeps
     * the file of the designated timestamp it opened for the searches of the partition that follow, until a search of
     * another partition or its release.
     */
    private static final class Search extends FileTask implements QuietCloseable {
        private final FilesFacade ff;
        private final Runnable listener;
        // the designated timestamp file the search opens, see prepareSearch
        private final Path path = new Path();
        // the row past the last row and the shift of each piece of a composite partition, empty for one piece
        private final LongList pieces = new LongList();
        private long block;
        // the file and the aligned offset of the block the search read last, -1 for none
        private long blockFd = -1;
        private long blockOffset = -1;
        private long blockRaw;
        private @Nullable IoFdCache.CachedFd cachedFd;
        private String dirName;
        private @Nullable Throwable failure;
        private long fd = -1;
        private @Nullable IoFdCache fdCache;
        // the partition whose designated timestamp file the search holds open, -1 for none
        private int fdPartitionIndex = -1;
        private boolean isDirect;
        // whether a release let go of the search while it ran, which closes the file and frees the search as it completes
        private boolean isHandedOff;
        private int partitionBy;
        private int partitionIndex;
        private int partitionPathLen;
        private long partitionTimestamp;
        // the queue the search runs from, null when idle
        private @Nullable FileReadQueue queue;
        private long rowCount;
        private long rowHi;
        private long rowLo;
        private long statBuf;
        private String tableName;
        private long timestampHi;
        private long timestampLo;
        private int timestampType;
        // the file rows before the first row of the designated timestamp file
        private long top;

        private Search(FilesFacade ff, Runnable listener) {
            this.ff = ff;
            this.listener = listener;
        }

        @Override
        public void close() {
            Misc.free(path);
            if (blockRaw != 0) {
                blockRaw = Unsafe.free(blockRaw, 2L * SEARCH_BLOCK_BYTES, MemoryTag.NATIVE_TABLE_READER);
                block = 0;
            }
            if (statBuf != 0) {
                statBuf = Unsafe.free(statBuf, ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_TABLE_READER);
            }
            closeFile();
        }

        @Override
        protected void complete() {
            synchronized (this) {
                final FileReadQueue released = queue;
                queue = null;
                if (isHandedOff) {
                    // a failed close reaches the pool, which logs it
                    try {
                        close();
                    } finally {
                        final FileTask.ReleaseObserver observer = released != null ? released.getTaskReleaseObserver() : null;
                        if (observer != null) {
                            observer.onSettled(this);
                        }
                    }
                    return;
                }
            }
            listener.run();
        }

        @Override
        protected void execute() {
            try {
                rowLo = find(timestampLo, 0, rowCount, true);
                rowHi = find(timestampHi, 0, rowCount, false);
            } catch (Throwable th) {
                failure = th;
            }
        }

        private void check() {
            assert !isPending() : "search read before it completed";
            CairoException.rethrowCleanupFailure(failure);
        }

        private void closeFile() {
            final IoFdCache.CachedFd releasedCached = cachedFd;
            cachedFd = null;
            final long closed = fd;
            fd = -1;
            fdPartitionIndex = -1;
            if (releasedCached != null) {
                CairoException.rethrowCleanupFailure(releasedCached.release(null));
            } else if (closed != -1 && !ff.close(closed)) {
                throw CairoException.critical(ff.errno()).put("could not close column file [fd=").put(closed).put(']');
            }
        }

        /**
         * The first row of {@code [lo, hi)} whose designated timestamp is above {@code timestamp}, or at least
         * {@code timestamp} when {@code isAtLeast}.
         */
        private long find(long timestamp, long lo, long hi, boolean isAtLeast) {
            if (fdPartitionIndex != partitionIndex) {
                closeFile();
                final IoFdCache cache = fdCache;
                try {
                    if (cache != null && cache.isEnabled(ff)) {
                        if (statBuf == 0) {
                            statBuf = Unsafe.malloc(ParquetFooterCache.FILE_IDENTITY_BYTES, MemoryTag.NATIVE_TABLE_READER);
                        }
                        cachedFd = cache.openOrAcquire(ff, path.$(), isDirect, dirName, statBuf);
                        fd = cachedFd.getFd();
                    } else {
                        fd = open(ff, path.$(), isDirect);
                    }
                } catch (CairoException e) {
                    throw missingPartitionOrRethrow(
                            ff,
                            path,
                            partitionPathLen,
                            tableName,
                            timestampType,
                            partitionBy,
                            partitionTimestamp,
                            e
                    );
                }
                fdPartitionIndex = partitionIndex;
            }
            if (blockRaw == 0) {
                blockRaw = Unsafe.malloc(2L * SEARCH_BLOCK_BYTES, MemoryTag.NATIVE_TABLE_READER);
                block = (blockRaw + SEARCH_BLOCK_BYTES - 1) & -SEARCH_BLOCK_BYTES;
            }
            // a descriptor of a closed partition may name another file now
            blockFd = -1;
            while (lo < hi) {
                final long mid = (lo + hi) >>> 1;
                final long value = readTimestamp(mid);
                if (value < timestamp || !isAtLeast && value == timestamp) {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            return lo;
        }

        private void of(@Nullable FileReadQueue queue, long timestampLo, long timestampHi) {
            this.queue = queue;
            this.timestampLo = timestampLo;
            this.timestampHi = timestampHi;
            failure = null;
        }

        /**
         * Reads the aligned block that holds the timestamp of {@code row}, which serves the probes of a search that fall
         * in the same block, and suits a descriptor opened past the page cache.
         */
        private long readTimestamp(long row) {
            final long offset = (row + shiftOf(row) - top) << 3;
            final long alignedOffset = offset & -SEARCH_BLOCK_BYTES;
            if (blockFd != fd || blockOffset != alignedOffset) {
                blockFd = -1;
                final long bytes = ff.read(fd, block, SEARCH_BLOCK_BYTES, alignedOffset);
                if (bytes < offset - alignedOffset + Long.BYTES) {
                    throw CairoException.critical(bytes < 0 ? ff.errno() : 0).put("could not read designated timestamp [table=")
                            .put(tableName)
                            .put(", partitionIndex=").put(partitionIndex)
                            .put(", offset=").put(alignedOffset)
                            .put(", size=").put(SEARCH_BLOCK_BYTES)
                            .put(", read=").put(bytes)
                            .put(']');
                }
                blockFd = fd;
                blockOffset = alignedOffset;
            }
            return Unsafe.getLong(block + offset - alignedOffset);
        }

        /**
         * Lets go of the search, on the owner's thread: takes it back when no thread started it and closes its file;
         * false when it runs, which then closes the file and frees itself as it completes.
         */
        private synchronized boolean release() {
            if (queue != null && (!isPending() || !queue.cancel(this))) {
                isHandedOff = true;
                final FileTask.ReleaseObserver observer = queue.getTaskReleaseObserver();
                if (observer != null) {
                    observer.onHandOff(this);
                }
                return false;
            }
            queue = null;
            closeFile();
            return true;
        }

        /**
         * What row {@code row} of the partition adds to become a file row: the shift of the first piece that ends past it,
         * or of the last piece, as {@link PartitionGeometry#findPieceByRow} finds it.
         */
        private long shiftOf(long row) {
            final int count = pieces.size() / 2;
            if (count == 0) {
                return 0;
            }
            int lo = 0;
            int hi = count - 1;
            int found = count - 1;
            while (lo <= hi) {
                final int mid = (lo + hi) >>> 1;
                if (pieces.getQuick(2 * mid) > row) {
                    found = mid;
                    hi = mid - 1;
                } else {
                    lo = mid + 1;
                }
            }
            return pieces.getQuick(2 * found + 1);
        }
    }
}
