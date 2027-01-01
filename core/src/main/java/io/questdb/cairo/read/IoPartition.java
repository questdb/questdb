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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.PartitionGeometry;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderSnapshot;
import io.questdb.std.BoolList;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.Nullable;

/**
 * The files of one partition that an {@link IoTableReader} opened for explicit reads. Of a native partition: for each of
 * its columns, its top and the descriptors of its data and aux files, of which a column the read leaves unread has none.
 * Of a Parquet partition: its {@link ParquetFile}, which holds every column. The reader's scan holds a reference while it
 * hands out the rows of the partition and each morsel holds one while it reads them, as does each released window whose
 * reads are still in flight, see {@link FileWindow#release}; the last release closes the files.
 * <p>
 * The first reference starts the open of the files, which a thread of the reader's pool runs, see {@link FileTask}:
 * the descriptors are valid once {@link #getPendingOpen()} returns null and {@link #checkFiles()} passes. The bind
 * takes from the snapshot what the open needs, so that an open reads nothing of the table reader. The last release
 * takes back an open that no thread started; it hands one in progress to the open, which closes the files it opened as
 * it completes. No thread waits for the open but the readers of the files, with saved state.
 */
public final class IoPartition implements ChunkSource {
    private final ObjList<IoFdCache.CachedFd> auxCachedFds = new ObjList<>();
    private final LongList auxFds = new LongList();
    // per column, whether the open opens only the aux (.i) file and leaves the data (.d) file closed
    private final BoolList auxOnlyColumns = new BoolList();
    private final IntList columnIndexes;
    // the name, type and file txn of each column, which the open of its files reads
    private final ObjList<String> columnNames = new ObjList<>();
    private final LongList columnTxns = new LongList();
    private final IntList columnTypes = new IntList();
    private final ObjList<IoFdCache.CachedFd> dataCachedFds = new ObjList<>();
    private final LongList dataFds = new LongList();
    private final FilesFacade ff;
    private final Open open = new Open();
    private final IoTableReader owner;
    // per column, whether the open opens its files: the read reads the column
    private final BoolList readColumns = new BoolList();
    private final LongList tops = new LongList();
    // the directory of the table, under the root of the database
    private String dirName;
    private long deltaState;
    // what failed the open of the files, which closed those it had opened; null when they opened
    private @Nullable Throwable failure;
    // snapshotted FD cache for this partition's open so handed-off async opens read no mutable IoTableReader fields
    private @Nullable IoFdCache fdCache;
    private long fileRowCount;
    private @Nullable PartitionGeometry geometry;
    private boolean isDeltaOnly;
    private boolean isDirect;
    // whether the last release let go of the partition while its open ran, which closes the files as it completes
    private boolean isHandedOff;
    private boolean isParquet;
    private volatile boolean isPendingDelta;
    private long nameTxn;
    // the queue the open waits in or runs from, null once it completed or when it ran on the binding thread
    private @Nullable FileReadQueue openQueue;
    // the file of a Parquet partition, null until the instance first serves one, and its bytes in the snapshot
    private @Nullable ParquetFile parquetFile;
    private long parquetFileSize;
    private int parquetMetadataSlot;
    private int partitionBy;
    private int partitionIndex = -1;
    private long partitionTimestamp;
    private @Nullable TableReader pinnedDeltaReader;
    private @Nullable TableReaderSnapshot pinnedDeltaSnapshot;
    // the references of released windows whose reads are in flight, which the reader lets keep the files open
    private int readReferences;
    private int references;
    private long rowCount;
    private String tableName;
    private int timestampType;

    /**
     * The partition of {@code owner} that opens the files of {@code columnIndexes}, the table reader's indexes of its
     * columns, which the owner sets before it opens the partition.
     */
    IoPartition(IoTableReader owner, FilesFacade ff, IntList columnIndexes) {
        this.owner = owner;
        this.ff = ff;
        this.columnIndexes = columnIndexes;
    }

    /**
     * Throws what failed the open of the files, which no thread runs any longer, see {@link #getPendingOpen()}.
     */
    public void checkFiles() {
        assert !open.isPending() : "files read before they opened";
        CairoException.rethrowCleanupFailure(failure);
    }

    public long getAuxFd(int columnIndex) {
        return auxFds.getQuick(columnIndex);
    }

    public long getDataFd(int columnIndex) {
        return dataFds.getQuick(columnIndex);
    }

    /**
     * The file rows of the partition, which exceed its rows when pieces of a composite partition leave space between
     * them.
     */
    public long getFileRowCount() {
        return fileRowCount;
    }

    /**
     * The file of a Parquet partition, once the open of the partition passed {@link #checkFiles()}.
     */
    public ParquetFile getParquetFile() {
        assert isParquet && parquetFile != null;
        return parquetFile;
    }

    public int getPartitionIndex() {
        return partitionIndex;
    }

    /**
     * The open of the files while it waits or runs, which a reader of the files waits for, see {@link FileTask}; null
     * once it completed.
     */
    public @Nullable FileTask getPendingOpen() {
        return open.isPending() ? open : null;
    }

    public long getRowCount() {
        return rowCount;
    }

    /**
     * The file rows that precede the first row of the file of {@code columnIndex}, the file rows of the partition when
     * the partition has no file of it.
     */
    public long getTop(int columnIndex) {
        return tops.getQuick(columnIndex);
    }

    public boolean hasFile(int columnIndex) {
        return dataFds.getQuick(columnIndex) != -1 || auxFds.getQuick(columnIndex) != -1;
    }

    public long getDeltaState() {
        return deltaState;
    }

    public boolean isDelta() {
        return deltaState != 0;
    }

    public boolean isDeltaOnly() {
        return isDeltaOnly;
    }

    public boolean isDirect() {
        return isDirect;
    }

    /**
     * Whether the partition holds its columns in a {@link #getParquetFile() Parquet file}.
     */
    public boolean isParquet() {
        return isParquet;
    }

    /**
     * Whether the partition is waiting for its async open task to resolve Delta catalog state.
     */
    public boolean isPendingDelta() {
        return isPendingDelta;
    }

    /**
     * The alignment of explicit reads against this partition's files: 4096 bytes for direct I/O,
     * 8 bytes for buffered I/O.
     */
    public long getReadAlignment() {
        return isDirect ? Files.DIRECT_IO_ALIGNMENT : Long.BYTES;
    }

    /**
     * Lets go of a reference. The last one closes the files, takes back an open no thread started, or hands an open in
     * progress the close of what it opens.
     */
    public void release() {
        TableReaderSnapshot snap = null;
        Throwable failure = null;
        synchronized (this) {
            assert references > 0;
            if (--references > 0) {
                return;
            }
            if (openQueue != null) {
                final FileReadQueue queue = openQueue;
                if (queue.cancel(open)) {
                    openQueue = null;
                } else {
                    isHandedOff = true;
                    final FileTask.ReleaseObserver observer = queue.getTaskReleaseObserver();
                    if (observer != null) {
                        observer.onHandOff(open);
                    }
                    return;
                }
            }
            snap = detachPinnedSnapshot();
            try {
                closeFiles();
            } catch (Throwable th) {
                failure = th;
            }
        }
        if (snap != null) {
            try {
                snap.close();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Takes a reference for the reads in flight of a released window to an open partition, see
     * {@link #releaseForReads()}.
     */
    @Override
    public synchronized void acquireForReads() {
        assert references > 0 && !open.isPending() : "reads hold a partition whose files are not open";
        references++;
        readReferences++;
    }

    @Override
    public void appendErrorDetails(CairoException sink) {
        sink.put("table=").put(owner.getTableReader().getTableToken().getTableName())
                .put(", partitionIndex=").put(partitionIndex);
    }

    @Override
    public String invalidChunkPrefix() {
        return "invalid column chunk in _pm file [";
    }

    @Override
    public String describeFile() {
        return "partitionIndex=" + partitionIndex;
    }

    @Override
    public long getChunkOffset(int rowGroup, int column) {
        return getParquetFile().getMetadata().getChunkOffset(rowGroup, column);
    }

    @Override
    public long getChunkSize(int rowGroup, int column) {
        return getParquetFile().getMetadata().getChunkSize(rowGroup, column);
    }

    @Override
    public long getFd() {
        return getParquetFile().getFd();
    }

    @Override
    public long getFileSize() {
        return getParquetFile().getMetadata().getParquetFileSize();
    }

    @Override
    public long getOpenId() {
        return getParquetFile().getOpenId();
    }

    /**
     * Takes a reference to the partition. The first binds it to partition {@code partitionIndex} through the owner,
     * which throws before it changes the partition, see {@link IoTableReader#bind}, and starts the open of its files
     * through {@code queue}, or runs it on this thread without one. False when the last release handed an open in
     * progress the close of the files, which keeps the partition: the owner then takes another.
     */
    boolean acquire(int partitionIndex, @Nullable FileReadQueue queue) {
        TableReaderSnapshot snap = null;
        Throwable failure = null;
        synchronized (this) {
            if (references > 0) {
                references++;
                return true;
            }
            if (isHandedOff || openQueue != null) {
                return false;
            }
            owner.bind(this, partitionIndex);
            references = 1;
            if (queue == null) {
                open.execute();
                open.complete();
                return true;
            }
            try {
                if (!owner.tryOpenFilesFromCache(this, queue)) {
                    openQueue = queue;
                    queue.submit(open);
                }
                return true;
            } catch (Throwable th) {
                failure = th;
                references = 0;
                openQueue = null;
                snap = detachPinnedSnapshot();
                try {
                    closeFiles();
                } catch (Throwable closeFailure) {
                    failure = Misc.foldCleanupFailure(failure, closeFailure);
                }
            }
        }
        if (snap != null) {
            try {
                snap.close();
            } catch (Throwable closeFailure) {
                failure = Misc.foldCleanupFailure(failure, closeFailure);
            }
        }
        CairoException.rethrowCleanupFailure(failure);
        return false;
    }

    /**
     * Adds the next column of the partition, whose file starts after {@code top} file rows, its name, type and the txn
     * of its file, without opening it; the open of the partition opens its files when {@code isRead}.
     */
    void addColumn(long top, String name, int type, long txn, boolean isRead) {
        addColumn(top, name, type, txn, isRead, false);
    }

    /**
     * Adds the next column of the partition, opening only its aux (.i) file when {@code isAuxOnly} is true.
     */
    void addColumn(long top, String name, int type, long txn, boolean isRead, boolean isAuxOnly) {
        tops.add(top);
        readColumns.add(isRead);
        auxOnlyColumns.add(isAuxOnly);
        columnNames.add(name);
        columnTypes.add(type);
        columnTxns.add(txn);
        dataFds.add(-1);
        auxFds.add(-1);
        dataCachedFds.add(null);
        auxCachedFds.add(null);
    }

    IntList getColumnIndexes() {
        return columnIndexes;
    }

    String getColumnName(int columnIndex) {
        return columnNames.getQuick(columnIndex);
    }

    long getColumnTxn(int columnIndex) {
        return columnTxns.getQuick(columnIndex);
    }

    int getColumnType(int columnIndex) {
        return columnTypes.getQuick(columnIndex);
    }

    @Nullable IoFdCache getFdCache() {
        return fdCache;
    }

    String getDirName() {
        return dirName;
    }

    /**
     * The pieces of the composite partition, which the snapshot of the table froze, or null for a partition of one
     * piece.
     */
    @Nullable PartitionGeometry getGeometry() {
        return geometry;
    }

    long getNameTxn() {
        return nameTxn;
    }

    int getPartitionBy() {
        return partitionBy;
    }

    long getPartitionTimestamp() {
        return partitionTimestamp;
    }

    String getTableName() {
        return tableName;
    }

    int getTimestampType() {
        return timestampType;
    }

    synchronized boolean isHandedOff() {
        return isHandedOff;
    }

    /**
     * Whether no reference holds the partition but those of released windows whose reads are in flight, if any, see
     * {@link #acquireForReads()}.
     */
    synchronized boolean isHeldByReadsAlone() {
        return references == readReferences;
    }

    /**
     * Whether the open of the partition opens only the aux (.i) file of column {@code columnIndex}.
     */
    public boolean isAuxOnly(int columnIndex) {
        return auxOnlyColumns.get(columnIndex);
    }

    /**
     * Whether the open of the partition opens the files of column {@code columnIndex}, see {@link #addColumn}.
     */
    boolean isRead(int columnIndex) {
        return readColumns.get(columnIndex);
    }

    @Override
    public synchronized boolean isOpen() {
        return references > 0;
    }

    @Nullable TableReader getPinnedDeltaReader() {
        return pinnedDeltaReader;
    }

    void markDeltaBound() {
        isPendingDelta = false;
    }

    void ofPendingDelta(int partitionIndex, boolean isDirect, TableReader reader, TableReaderSnapshot snapshot) {
        assert dataFds.size() == 0 && !isHandedOff;
        this.partitionIndex = partitionIndex;
        this.rowCount = 0;
        this.fileRowCount = 0;
        this.geometry = null;
        this.isDirect = isDirect;
        this.deltaState = 0;
        this.isDeltaOnly = false;
        this.isParquet = false;
        this.parquetMetadataSlot = 0;
        this.pinnedDeltaReader = reader;
        this.pinnedDeltaSnapshot = snapshot;
        this.isPendingDelta = true;
        snapshot.retain();
    }

    /**
     * Binds the closed partition to partition {@code partitionIndex} of table directory {@code dirName}. The caller then
     * adds the columns of a native partition, see {@link #addColumn}, or the file of a Parquet one, see {@link #setParquet}.
     */
    void of(int partitionIndex, long rowCount, long fileRowCount, @Nullable PartitionGeometry geometry, String tableName,
            String dirName, int timestampType, int partitionBy, long partitionTimestamp, long nameTxn, boolean isDirect) {
        assert dataFds.size() == 0;
        this.partitionIndex = partitionIndex;
        this.rowCount = rowCount;
        this.fileRowCount = fileRowCount;
        this.geometry = geometry;
        this.tableName = tableName;
        this.dirName = dirName;
        this.timestampType = timestampType;
        this.partitionBy = partitionBy;
        this.partitionTimestamp = partitionTimestamp;
        this.nameTxn = nameTxn;
        this.isDirect = isDirect;
        deltaState = 0;
        isDeltaOnly = false;
        isParquet = false;
        parquetMetadataSlot = 0;
    }

    /**
     * Opens the file of the Parquet partition, whose directory is {@code path}, see {@link ParquetFile#open}.
     */
    void openParquetFile(Path path, @Nullable IoFdCache fdCache, long statBuf) {
        getParquetFile().open(path, parquetFileSize, isDirect, parquetMetadataSlot, fdCache, dirName, statBuf);
    }

    boolean tryOpenParquetFileFromCache(Path path, IoFdCache fdCache, long statBuf) {
        return getParquetFile().tryOpenFromCache(path, parquetFileSize, isDirect, parquetMetadataSlot, fdCache, statBuf);
    }

    @Override
    public synchronized void releaseForReads() {
        assert readReferences > 0;
        readReferences--;
        release();
    }

    void setAuxFile(int columnIndex, long auxFd, @Nullable IoFdCache.CachedFd auxCached) {
        auxFds.setQuick(columnIndex, auxFd);
        auxCachedFds.setQuick(columnIndex, auxCached);
    }

    void setDataFile(int columnIndex, long dataFd, @Nullable IoFdCache.CachedFd dataCached) {
        dataFds.setQuick(columnIndex, dataFd);
        dataCachedFds.setQuick(columnIndex, dataCached);
    }

    void setDeltaState(long state, boolean isDeltaOnly) {
        this.deltaState = state;
        this.isDeltaOnly = isDeltaOnly;
    }

    void setFdCache(@Nullable IoFdCache fdCache) {
        this.fdCache = fdCache;
    }

    void setFiles(int columnIndex, long dataFd, long auxFd) {
        setDataFile(columnIndex, dataFd, null);
        setAuxFile(columnIndex, auxFd, null);
    }

    /**
     * The partition holds its columns in a Parquet file, of {@code fileSize} bytes in the snapshot.
     */
    void setParquet(long fileSize) {
        setParquet(fileSize, 0);
    }

    void setParquet(long fileSize, int metadataSlot) {
        isParquet = true;
        parquetFileSize = fileSize;
        parquetMetadataSlot = metadataSlot;
        if (parquetFile == null) {
            parquetFile = new ParquetFile(ff);
        }
    }

    private CairoException close(long fd, CairoException failure) {
        if (fd != -1 && !ff.close(fd) && failure == null) {
            return CairoException.critical(ff.errno()).put("could not close column file [fd=").put(fd).put(']');
        }
        return failure;
    }

    private @Nullable TableReaderSnapshot detachPinnedSnapshot() {
        final TableReaderSnapshot snap = pinnedDeltaSnapshot;
        pinnedDeltaSnapshot = null;
        pinnedDeltaReader = null;
        isPendingDelta = false;
        return snap;
    }

    private void closeFiles() {
        final CairoException failure = closeOpenedFiles();
        dataFds.clear();
        auxFds.clear();
        dataCachedFds.clear();
        auxCachedFds.clear();
        tops.clear();
        columnNames.clear();
        columnTypes.clear();
        columnTxns.clear();
        readColumns.clear();
        auxOnlyColumns.clear();
        fdCache = null;
        deltaState = 0;
        isDeltaOnly = false;
        isPendingDelta = false;
        parquetMetadataSlot = 0;
        this.failure = null;
        if (failure != null) {
            throw failure;
        }
    }

    /**
     * Closes the files of the partition that are open, also when a close fails, and returns the first failure.
     */
    private @Nullable CairoException closeOpenedFiles() {
        CairoException failure = null;
        for (int i = 0, n = dataFds.size(); i < n; i++) {
            final long dataFd = dataFds.getQuick(i);
            final IoFdCache.CachedFd dataCached = dataCachedFds.getQuick(i);
            dataFds.setQuick(i, -1);
            dataCachedFds.setQuick(i, null);
            if (dataCached != null) {
                failure = releaseCachedFd(dataCached, dataFd, failure);
            } else {
                failure = close(dataFd, failure);
            }
            final long auxFd = auxFds.getQuick(i);
            final IoFdCache.CachedFd auxCached = auxCachedFds.getQuick(i);
            auxFds.setQuick(i, -1);
            auxCachedFds.setQuick(i, null);
            if (auxCached != null) {
                failure = releaseCachedFd(auxCached, auxFd, failure);
            } else {
                failure = close(auxFd, failure);
            }
        }
        if (parquetFile != null) {
            final CairoException parquetFailure = parquetFile.close();
            failure = failure != null ? failure : parquetFailure;
        }
        return failure;
    }

    private static @Nullable CairoException releaseCachedFd(IoFdCache.CachedFd cached, long fd, @Nullable CairoException failure) {
        final Throwable err = cached.release(null);
        if (err == null || failure != null) {
            return failure;
        }
        return err instanceof CairoException ce
                ? ce
                : CairoException.critical(0).put("could not close column file [fd=").put(fd).put(']');
    }

    /**
     * The open of the files of the partition, on the thread that runs it: a failure closes the files it opened, and is
     * the outcome of the open. An open that the last release handed the close of the files closes them as it completes.
     */
    private final class Open extends FileTask {

        @Override
        protected void complete() {
            final FileReadQueue queue;
            final TableReaderSnapshot snap;
            final boolean isAlreadyHandedOff;
            Throwable closeFailure = null;
            synchronized (IoPartition.this) {
                queue = openQueue;
                snap = detachPinnedSnapshot();
                isAlreadyHandedOff = isHandedOff;
                if (isAlreadyHandedOff) {
                    try {
                        closeFiles();
                    } catch (Throwable th) {
                        closeFailure = th;
                    } finally {
                        openQueue = null;
                    }
                } else {
                    openQueue = null;
                }
            }
            if (isAlreadyHandedOff) {
                if (snap != null) {
                    try {
                        snap.close();
                    } catch (Throwable th) {
                        closeFailure = Misc.foldCleanupFailure(closeFailure, th);
                    }
                }
                final FileTask.ReleaseObserver observer = queue != null ? queue.getTaskReleaseObserver() : null;
                if (observer != null) {
                    observer.onSettled(this);
                }
                CairoException.rethrowCleanupFailure(closeFailure);
                return;
            }
            try {
                if (snap != null) {
                    snap.close();
                }
            } finally {
                owner.onTaskComplete();
            }
        }

        @Override
        protected void execute() {
            try {
                if (isHandedOff()) {
                    return;
                }
                if (isPendingDelta) {
                    owner.bindPendingDelta(IoPartition.this);
                    if (isHandedOff()) {
                        return;
                    }
                }
                owner.openFiles(IoPartition.this);
            } catch (Throwable th) {
                isPendingDelta = false;
                try {
                    CairoException.rethrowCleanupFailure(closeOpenedFiles());
                } catch (Throwable closeFailure) {
                    Misc.foldCleanupFailure(th, closeFailure);
                }
                failure = th;
            }
        }
    }
}
