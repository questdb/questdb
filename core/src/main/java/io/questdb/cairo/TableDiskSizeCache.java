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

import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.std.ConcurrentHashMap;
import io.questdb.std.DirectLongList;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.Hash;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Utf8SequenceObjHashMap;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.DirectUtf8StringList;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8StringSink;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Engine-wide cache of partition directory sizes behind {@code table_storage()}. A cached size can miss a change the
 * cache cannot see, such as an edit by an external tool, for up to {@link CairoConfiguration#getTableStorageCacheTTL()}.
 */
public class TableDiskSizeCache {
    /**
     * Time a partition must look unchanged before the cache keeps its size.
     */
    public static final long RACY_WINDOW_MILLIS = 2_000;
    private static final long LOCK_POLL_MILLIS = 50;
    private static final long UNSET = Long.MIN_VALUE;
    private static final long WALK = -1;
    private static final long WALK_AND_KEEP = -2;
    protected final CairoEngine engine;
    private final ConcurrentHashMap<TableEntry> tables = new ConcurrentHashMap<>();

    public TableDiskSizeCache(CairoEngine engine) {
        this.engine = engine;
    }

    public void clear() {
        tables.clear();
    }

    /**
     * Forgets the sizes of a table. Call it before a table created under the same directory name can be measured,
     * and after the table's files change without a {@code _txn} commit.
     */
    public void evict(@NotNull TableToken tableToken) {
        tables.remove(tableToken.getDirName());
    }

    public void evictDroppedTables() {
        for (CharSequence dirName : tables.keySet()) {
            if (engine.getTableTokenByDirName(dirName) == null) {
                tables.remove(dirName);
            }
        }
    }

    /**
     * Forgets the cached size of one native partition without disturbing the table's other cached partitions.
     * Call it after a partition's files change in place without a {@code _txn} commit or directory modification
     * time change.
     */
    public void evictPartition(
            @NotNull TableToken tableToken,
            int timestampType,
            int partitionBy,
            long partitionTimestamp,
            long partitionNameTxn
    ) {
        final TableEntry entry = tables.get(tableToken.getDirName());
        if (entry == null) {
            return;
        }
        entry.lock.lock();
        try {
            entry.evictPartition(timestampType, partitionBy, partitionTimestamp, partitionNameTxn);
        } finally {
            entry.lock.unlock();
        }
    }

    /**
     * Returns the total size of the regular files below the table directory, following symlinks to directories, the
     * same value that {@link FilesFacade#getDirSize(Path)} returns for it.
     *
     * @param txReader consistent snapshot of the table's {@code _txn} file
     * @param path     scratch, left undefined
     * @param scratch  scratch, left undefined
     */
    public long getDiskSize(
            @NotNull TableToken tableToken,
            @NotNull TxReader txReader,
            int timestampType,
            int partitionBy,
            @NotNull Path path,
            @NotNull DiskSizeScratch scratch,
            @NotNull SqlExecutionCircuitBreaker circuitBreaker
    ) {
        final CairoConfiguration configuration = engine.getConfiguration();
        final FilesFacade ff = configuration.getFilesFacade();
        path.of(configuration.getDbRoot()).concat(tableToken.getDirName());
        final long ttl = configuration.getTableStorageCacheTTL();
        if (ttl <= 0) {
            if (!tables.isEmpty()) {
                tables.clear();
            }
            return ff.getDirSize(path);
        }

        // All file-system work runs outside entry.lock so one call never blocks another on I/O.
        long size = listTableDir(path, scratch, ff, circuitBreaker);
        final TableEntry entry = getOrCreateEntry(tableToken.getDirName());
        final int rootLen = path.size();
        final ObjList<PartitionEntry> sealedPartitions = scratch.sealedPartitions;
        final ObjList<PartitionEntry> walkedPartitions = scratch.walkedPartitions;
        try {
            final boolean isObservingRevisions = hasDirRevisions(tableToken, txReader);
            lock(entry, tableToken, circuitBreaker);
            try {
                entry.classify(
                        tableToken,
                        txReader,
                        timestampType,
                        partitionBy,
                        scratch,
                        isObservingRevisions,
                        this,
                        circuitBreaker
                );
            } finally {
                entry.lock.unlock();
            }

            long now = 0;
            final IntList sealedDirIndexes = scratch.sealedDirIndexes;
            final int sealedCount = sealedDirIndexes.size();
            if (sealedCount > 0) {
                final DirectUtf8StringList dirNames = scratch.dirNames;
                final LongList dirModifiedTimes = scratch.dirModifiedTimes;
                dirModifiedTimes.clear();
                for (int i = 0; i < sealedCount; i++) {
                    final DirectUtf8Sequence dirName = dirNames.getQuick(sealedDirIndexes.getQuick(i));
                    dirModifiedTimes.add(ff.getLastModified(path.trimTo(rootLen).concat(dirName).$()));
                    circuitBreaker.statefulThrowExceptionIfTripped();
                }
                path.trimTo(rootLen);
                final IntList sealedRevisionIndexes = scratch.sealedRevisionIndexes;
                final int revisionCount = sealedRevisionIndexes.size();
                boolean hasDirRevisions = false;
                if (revisionCount > 0) {
                    final DirectUtf8StringList sealedDirNames = scratch.sealedDirNames;
                    if (sealedDirNames.offsetsPtr() == 0) {
                        sealedDirNames.reopen();
                    } else {
                        sealedDirNames.clear();
                    }
                    for (int i = 0; i < revisionCount; i++) {
                        final int sealedIndex = sealedRevisionIndexes.getQuick(i);
                        sealedDirNames.put(dirNames.getQuick(sealedDirIndexes.getQuick(sealedIndex)));
                    }
                    hasDirRevisions = observeDirRevisions(tableToken, txReader, sealedDirNames, scratch.dirRevisions);
                }

                lock(entry, tableToken, circuitBreaker);
                try {
                    now = configuration.getMillisecondClock().getTicks();
                    size += entry.measureSealed(
                            tableToken,
                            txReader,
                            scratch,
                            hasDirRevisions,
                            now,
                            ttl,
                            circuitBreaker
                    );
                } finally {
                    entry.lock.unlock();
                }
            }

            final IntList walkedDirIndexes = scratch.walkedDirIndexes;
            for (int i = 0, n = walkedDirIndexes.size(); i < n; i++) {
                final long dirSize = ff.getDirSize(path.trimTo(rootLen).concat(scratch.dirNames.getQuick(walkedDirIndexes.getQuick(i))));
                final PartitionEntry partition = walkedPartitions.getQuick(i);
                // a walk that cannot open the directory measures 0 bytes
                if (partition != null && dirSize > 0) {
                    partition.publishedSize = new PublishedSize(scratch.walkedChangeCounts.getQuick(i), dirSize, now);
                }
                size += dirSize;
                circuitBreaker.statefulThrowExceptionIfTripped();
            }
        } finally {
            sealedPartitions.clear();
            walkedPartitions.clear();
        }
        return size;
    }

    @TestOnly
    public int getPartitionCount(@NotNull TableToken tableToken) {
        final TableEntry entry = tables.get(tableToken.getDirName());
        return entry != null ? entry.partitions.size() : 0;
    }

    @TestOnly
    public long getSyncCount(@NotNull TableToken tableToken) {
        final TableEntry entry = tables.get(tableToken.getDirName());
        if (entry == null) {
            return 0;
        }
        entry.lock.lock();
        try {
            return entry.syncCount;
        } finally {
            entry.lock.unlock();
        }
    }

    @TestOnly
    public int getTableCount() {
        return tables.size();
    }

    /**
     * Reports whether this cache wants {@link #observeDirRevisions} called for the table's sealed partitions.
     * Returning {@code false} skips copying sealed directory names and skips calling {@link #observeDirRevisions}.
     * Subclasses that override {@link #observeDirRevisions} must also return {@code true} here when revisions
     * should be queried.
     */
    protected boolean hasDirRevisions(@NotNull TableToken tableToken, @NotNull TxReader txReader) {
        return false;
    }

    /**
     * Reports whether the sealed partition at {@code partitionIndex} in {@code txReader} has extra directory
     * revisions to observe. {@link #getDiskSize} calls this method under the table entry's lock only when
     * {@link #hasDirRevisions} returns {@code true}, so overrides must be fast and in-memory only (no I/O).
     * When this returns {@code false}, {@link #getDiskSize} omits the partition from {@link #observeDirRevisions}
     * and treats its extra revision as {@code 0}.
     */
    protected boolean hasPartitionDirRevision(@NotNull TxReader txReader, int partitionIndex) {
        return true;
    }

    /**
     * Reports whether the sealed partition at {@code partitionIndex} in {@code txReader} may be cached.
     * {@link #getDiskSize} calls this method under the table entry's lock, so overrides must be fast and
     * in-memory only (no I/O). Returning {@code false} routes the partition straight to a fresh directory
     * walk, skipping modification-time stats, {@link #observeDirRevisions}, and the second lock acquisition.
     */
    protected boolean isPartitionCacheable(@NotNull TxReader txReader, int partitionIndex) {
        return true;
    }

    /**
     * Observes extra per-directory change revisions outside {@code _txn} and directory modification times.
     * {@link #getDiskSize} calls this method only when {@link #hasDirRevisions} returns {@code true} and at least
     * one sealed partition satisfies {@link #hasPartitionDirRevision}. {@code dirRevisions} starts closed
     * ({@code keepClosed = true}), so overrides must call {@link DirectLongList#clear()} and
     * {@link DirectLongList#ensureCapacity(long)} (or {@link DirectLongList#reopen()}) before populating it with
     * one revision per entry of {@code dirNames} and returning {@code true}; returning {@code false} treats every
     * directory's extra revision as {@code 0}.
     */
    protected boolean observeDirRevisions(
            @NotNull TableToken tableToken,
            @NotNull TxReader txReader,
            @NotNull DirectUtf8StringList dirNames,
            @NotNull DirectLongList dirRevisions
    ) {
        return false;
    }

    // Lists the table directory: returns the size of top-level regular files and records each subdirectory name.
    private static long listTableDir(
            Path path,
            DiskSizeScratch scratch,
            FilesFacade ff,
            SqlExecutionCircuitBreaker circuitBreaker
    ) {
        final DirectUtf8StringList dirNames = scratch.dirNames;
        dirNames.clear();
        final int rootLen = path.size();
        long total = 0;
        final long pFind = ff.findFirst(path.$());
        if (pFind > 0) {
            try {
                do {
                    final long pName = ff.findName(pFind);
                    if (!Files.notDots(pName)) {
                        continue;
                    }
                    path.trimTo(rootLen).concat(pName).$();
                    final int type = ff.findType(pFind);
                    if (type == Files.DT_FILE || (type == Files.DT_UNKNOWN && !ff.isDirOrSoftLinkDir(path.$()))) {
                        total += Math.max(ff.length(path.$()), 0);
                        continue;
                    }
                    // the listed bytes after the separator: a name that is not valid UTF-8 resolves too
                    dirNames.putNonAscii(path.ptr() + rootLen + 1, path.ptr() + path.size());
                    dirNames.setElem();
                    circuitBreaker.statefulThrowExceptionIfTripped();
                } while (ff.findNext(pFind) > 0);
            } finally {
                ff.findClose(pFind);
            }
        }
        path.trimTo(rootLen);
        return total;
    }

    private static void lock(TableEntry entry, TableToken tableToken, SqlExecutionCircuitBreaker circuitBreaker) {
        try {
            while (!entry.lock.tryLock(LOCK_POLL_MILLIS, TimeUnit.MILLISECONDS)) {
                // stay cancellable while another call measures the table
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw CairoException.nonCritical()
                    .put("interrupted while waiting for the table size cache [table=")
                    .put(tableToken.getTableName())
                    .put(']');
        }
    }

    private TableEntry getOrCreateEntry(String dirName) {
        TableEntry entry = tables.get(dirName);
        if (entry == null) {
            final TableEntry newEntry = new TableEntry();
            entry = tables.putIfAbsent(dirName, newEntry);
            if (entry == null) {
                entry = newEntry;
                // The registry retires a directory before it evicts its entry: this check sees the retirement, or
                // the eviction comes after the insert above.
                if (engine.getTableTokenByDirName(dirName) == null) {
                    tables.remove(dirName, newEntry);
                }
            }
        }
        return entry;
    }

    /**
     * Scratch of {@link #getDiskSize} calls, owned by one caller at a time.
     */
    public static class DiskSizeScratch implements QuietCloseable {
        private final LongList dirModifiedTimes = new LongList();
        private final DirectUtf8StringList dirNames = new DirectUtf8StringList(64, 8);
        private final DirectLongList dirRevisions = new DirectLongList(8, MemoryTag.NATIVE_LONG_LIST, true);
        private final Utf8StringSink nameSink = new Utf8StringSink();
        private final IntList sealedDirIndexes = new IntList();
        private final DirectUtf8StringList sealedDirNames = new DirectUtf8StringList(64, 8, true);
        private final ObjList<PartitionEntry> sealedPartitions = new ObjList<>();
        private final IntList sealedRevisionIndexes = new IntList();
        private final IntList sealedTxnIndexes = new IntList();
        private final LongList walkedChangeCounts = new LongList();
        private final IntList walkedDirIndexes = new IntList();
        // null where the call does not keep the size it walks
        private final ObjList<PartitionEntry> walkedPartitions = new ObjList<>();

        @Override
        public void close() {
            Misc.free(dirNames);
            Misc.free(sealedDirNames);
            Misc.free(dirRevisions);
        }
    }

    private static class PartitionEntry {
        private final long partitionNameTxn;
        private final long partitionTimestamp;
        // a published size counts only while this count equals the one it was published with
        private long changeCount;
        private long dirMtime;
        private long dirRevision;
        private long epoch;
        private boolean isEvicted;
        private long lastTxn = UNSET;
        // written by a call after its walk, without the lock
        private volatile PublishedSize publishedSize;
        private long rowCount = -1;
        // hint for this partition's index in the latest TxReader; always verified via resolveTxnIndex()
        private int txnIndex;
        private long unchangedSince = UNSET;
        private long versionWord;

        private PartitionEntry(long partitionTimestamp, long partitionNameTxn) {
            this.partitionTimestamp = partitionTimestamp;
            this.partitionNameTxn = partitionNameTxn;
        }

        private void evict() {
            isEvicted = true;
            forget();
        }

        private void forget() {
            changeCount++;
            unchangedSince = UNSET;
        }
    }

    private record PublishedSize(long changeCount, long size, long measuredAt) {
    }

    private static class TableEntry {
        // Scratch for evictPartition(); protected by lock.
        private final Utf8StringSink evictNameSink = new Utf8StringSink();
        private final ReentrantLock lock = new ReentrantLock();
        private final Utf8SequenceObjHashMap<PartitionEntry> partitions = new Utf8SequenceObjHashMap<>();
        private long epoch;
        private long lastColumnVersion = UNSET;
        private int lastPartitionCount = -1;
        private long lastPartitionNameTxn = UNSET;
        private long lastPartitionTableVersion = UNSET;
        private long lastPartitionTimestamp = Numbers.LONG_NULL;
        private long lastSeqTxn = UNSET;
        private long lastTxn = UNSET;
        private int metadataVersion = -1;
        private long syncCount;
        private int tableId = -1;
        private long truncateVersion;

        // Returns the exact index of `partition` in `txReader`, or -1 if `txReader` does not contain it.
        // Verifies the cached hint in O(1) and falls back to binary search when indices shifted (e.g. a
        // lagging concurrent reader or a primary rewind).
        private static int resolveTxnIndex(TxReader txReader, int partitionCount, PartitionEntry partition) {
            int idx = partition.txnIndex;
            if (idx >= 0
                    && idx < partitionCount
                    && txReader.getPartitionTimestampByIndex(idx) == partition.partitionTimestamp
                    && txReader.getPartitionNameTxn(idx) == partition.partitionNameTxn) {
                return idx;
            }
            idx = txReader.findAttachedPartitionIndexByLoTimestamp(partition.partitionTimestamp);
            return idx >= 0 && txReader.getPartitionNameTxn(idx) == partition.partitionNameTxn ? idx : -1;
        }

        // Splits listed subdirectories into sealed partitions (to stat and check against cache) and uncached
        // directories (seq, wal*, dropped/detached dirs, newest partition) to walk directly without statting.
        private void classify(
                TableToken tableToken,
                TxReader txReader,
                int timestampType,
                int partitionBy,
                DiskSizeScratch scratch,
                boolean isObservingRevisions,
                TableDiskSizeCache cache,
                SqlExecutionCircuitBreaker circuitBreaker
        ) {
            final DirectUtf8StringList dirNames = scratch.dirNames;
            final IntList sealedDirIndexes = scratch.sealedDirIndexes;
            final ObjList<PartitionEntry> sealedPartitions = scratch.sealedPartitions;
            final IntList sealedRevisionIndexes = scratch.sealedRevisionIndexes;
            final IntList sealedTxnIndexes = scratch.sealedTxnIndexes;
            final IntList walkedDirIndexes = scratch.walkedDirIndexes;
            final ObjList<PartitionEntry> walkedPartitions = scratch.walkedPartitions;
            final LongList walkedChangeCounts = scratch.walkedChangeCounts;
            sealedDirIndexes.clear();
            sealedPartitions.clear();
            sealedRevisionIndexes.clear();
            sealedTxnIndexes.clear();
            walkedDirIndexes.clear();
            walkedPartitions.clear();
            walkedChangeCounts.clear();

            syncPartitions(tableToken, txReader, timestampType, partitionBy, scratch.nameSink);

            if (txReader.getMetadataVersion() != metadataVersion) {
                for (int i = 0, n = dirNames.size(); i < n; i++) {
                    walkedDirIndexes.add(i);
                    walkedPartitions.add(null);
                    walkedChangeCounts.add(0);
                    circuitBreaker.statefulThrowExceptionIfTripped();
                }
                return;
            }

            final int partitionCount = txReader.getPartitionCount();
            final int lastTxnIndex = partitionCount - 1;
            for (int i = 0, n = dirNames.size(); i < n; i++) {
                final DirectUtf8Sequence dirName = dirNames.getQuick(i);
                final int keyIndex = partitions.keyIndex(dirName);
                final PartitionEntry partition = keyIndex < 0 ? partitions.valueAtQuick(keyIndex) : null;
                final int txnIndex = partition != null ? resolveTxnIndex(txReader, partitionCount, partition) : -1;
                if (txnIndex >= 0
                        && txnIndex != lastTxnIndex
                        && cache.isPartitionCacheable(txReader, txnIndex)) {
                    if (isObservingRevisions && cache.hasPartitionDirRevision(txReader, txnIndex)) {
                        sealedRevisionIndexes.add(sealedDirIndexes.size());
                    }
                    sealedDirIndexes.add(i);
                    sealedPartitions.add(partition);
                    sealedTxnIndexes.add(txnIndex);
                } else {
                    if (txnIndex >= 0 && txnIndex == lastTxnIndex && partition.unchangedSince != UNSET) {
                        partition.forget();
                    }
                    walkedDirIndexes.add(i);
                    walkedPartitions.add(null);
                    walkedChangeCounts.add(0);
                }
                circuitBreaker.statefulThrowExceptionIfTripped();
            }
        }

        private void clearPartitions() {
            final ObjList<Utf8String> names = partitions.keys();
            for (int i = 0, n = names.size(); i < n; i++) {
                final int keyIndex = partitions.keyIndex(names.getQuick(i));
                if (keyIndex < 0) {
                    partitions.valueAtQuick(keyIndex).evict();
                }
            }
            partitions.clear();
        }

        private void evictPartition(int timestampType, int partitionBy, long partitionTimestamp, long partitionNameTxn) {
            if (partitions.size() == 0) {
                return;
            }
            evictNameSink.clear();
            TableUtils.setSinkForNativePartition(
                    evictNameSink,
                    timestampType,
                    partitionBy,
                    partitionTimestamp,
                    partitionNameTxn
            );
            final int keyIndex = partitions.keyIndex(evictNameSink);
            if (keyIndex < 0) {
                partitions.valueAtQuick(keyIndex).forget();
            }
        }

        private void evictStalePartitions(long epoch) {
            final ObjList<Utf8String> names = partitions.keys();
            // walk backwards: removeAtQuick() moves the last name into the vacated slot
            for (int i = names.size() - 1; i > -1; i--) {
                final int keyIndex = partitions.keyIndex(names.getQuick(i));
                final PartitionEntry partition = partitions.valueAtQuick(keyIndex);
                if (partition.epoch != epoch) {
                    partition.evict();
                    partitions.removeAtQuick(keyIndex, i);
                }
            }
        }

        private long expiryAge(long ttl, long partitionTimestamp) {
            return ttl - (Hash.hashLong128_64(tableId, partitionTimestamp) & Long.MAX_VALUE) % (ttl / 2 + 1);
        }

        // Returns the kept size of the partition, or WALK or WALK_AND_KEEP. Decides from the signs the call read before
        // it took the lock.
        private long measurePartition(
                PartitionEntry partition,
                TxReader txReader,
                int index,
                long dirMtime,
                long dirRevision,
                long now,
                long ttl
        ) {
            final long rowCount = txReader.getPartitionSize(index);
            final long versionWord = txReader.getPartitionVersionWord(index);
            final long txn = txReader.getTxn();
            if (partition.rowCount != rowCount
                    || partition.versionWord != versionWord
                    || partition.dirMtime != dirMtime
                    || partition.dirRevision != dirRevision) {
                if (txn < partition.lastTxn) {
                    return WALK;
                }
                partition.lastTxn = txn;
                partition.rowCount = rowCount;
                partition.versionWord = versionWord;
                partition.dirMtime = dirMtime;
                partition.dirRevision = dirRevision;
                partition.forget();
            } else if (txn > partition.lastTxn) {
                partition.lastTxn = txn;
            }

            final PublishedSize publishedSize = partition.publishedSize;
            if (publishedSize != null
                    && publishedSize.changeCount == partition.changeCount
                    && now - publishedSize.measuredAt < expiryAge(ttl, partition.partitionTimestamp)) {
                return publishedSize.size;
            }
            if (partition.unchangedSince == UNSET) {
                partition.unchangedSince = now;
            }
            return dirMtime > 0 && now - partition.unchangedSince >= RACY_WINDOW_MILLIS ? WALK_AND_KEEP : WALK;
        }

        // Returns the kept sizes of sealed partitions and appends any partitions that must be walked to scratch.
        private long measureSealed(
                TableToken tableToken,
                TxReader txReader,
                DiskSizeScratch scratch,
                boolean hasDirRevisions,
                long now,
                long ttl,
                SqlExecutionCircuitBreaker circuitBreaker
        ) {
            final IntList sealedDirIndexes = scratch.sealedDirIndexes;
            final ObjList<PartitionEntry> sealedPartitions = scratch.sealedPartitions;
            final IntList sealedTxnIndexes = scratch.sealedTxnIndexes;
            final LongList dirModifiedTimes = scratch.dirModifiedTimes;
            final IntList sealedRevisionIndexes = scratch.sealedRevisionIndexes;
            final DirectLongList dirRevisions = scratch.dirRevisions;
            final IntList walkedDirIndexes = scratch.walkedDirIndexes;
            final ObjList<PartitionEntry> walkedPartitions = scratch.walkedPartitions;
            final LongList walkedChangeCounts = scratch.walkedChangeCounts;
            final int revisionCount = hasDirRevisions ? sealedRevisionIndexes.size() : 0;
            assert !hasDirRevisions || (revisionCount > 0 && dirRevisions.size() == revisionCount);
            final boolean isTableReplaced = tableId != tableToken.getTableId();
            final boolean isOldSchema = txReader.getMetadataVersion() != metadataVersion;
            int revisionCursor = 0;
            int nextRevisionSealedIndex = hasDirRevisions ? sealedRevisionIndexes.getQuick(0) : -1;
            long total = 0;
            for (int i = 0, n = sealedDirIndexes.size(); i < n; i++) {
                final long dirRevision;
                if (i == nextRevisionSealedIndex) {
                    dirRevision = dirRevisions.get(revisionCursor++);
                    nextRevisionSealedIndex = revisionCursor < revisionCount
                            ? sealedRevisionIndexes.getQuick(revisionCursor)
                            : -1;
                } else {
                    dirRevision = 0;
                }
                final PartitionEntry partition = sealedPartitions.getQuick(i);
                final long size = isTableReplaced
                        || isOldSchema
                        || partition.isEvicted
                        || partition.partitionTimestamp == lastPartitionTimestamp
                        ? WALK
                        : measurePartition(
                        partition,
                        txReader,
                        sealedTxnIndexes.getQuick(i),
                        dirModifiedTimes.getQuick(i),
                        dirRevision,
                        now,
                        ttl
                );
                if (size > -1) {
                    total += size;
                } else {
                    walkedDirIndexes.add(sealedDirIndexes.getQuick(i));
                    walkedPartitions.add(size == WALK_AND_KEEP ? partition : null);
                    walkedChangeCounts.add(partition.changeCount);
                }
                circuitBreaker.statefulThrowExceptionIfTripped();
            }
            return total;
        }

        // Syncs the partition index with txReader. A lagging snapshot (txn < lastTxn) leaves the
        // shared index untouched and relies on resolveTxnIndex() in classify() to match its own
        // TxReader bounds safely without mutating newer table state.
        private void syncPartitions(
                TableToken tableToken,
                TxReader txReader,
                int timestampType,
                int partitionBy,
                Utf8StringSink nameSink
        ) {
            final int tokenTableId = tableToken.getTableId();
            final long txn = txReader.getTxn();
            final long columnVersion = txReader.getColumnVersion();
            final long partitionTableVersion = txReader.getPartitionTableVersion();
            final int partitionCount = txReader.getPartitionCount();
            final long seqTxn = txReader.getSeqTxn();
            final int txMetadataVersion = txReader.getMetadataVersion();
            final long txTruncateVersion = txReader.getTruncateVersion();
            final long currentLastPartitionTimestamp = partitionCount > 0
                    ? txReader.getPartitionTimestampByIndex(partitionCount - 1)
                    : Numbers.LONG_NULL;
            final long currentLastPartitionNameTxn = partitionCount > 0
                    ? txReader.getPartitionNameTxn(partitionCount - 1)
                    : UNSET;

            if (tableId == tokenTableId) {
                if (txn < lastTxn) {
                    return;
                }
                final boolean isSameLayout = lastPartitionTableVersion == partitionTableVersion
                        && lastPartitionCount == partitionCount
                        && metadataVersion == txMetadataVersion
                        && truncateVersion == txTruncateVersion
                        && lastPartitionTimestamp == currentLastPartitionTimestamp
                        && lastPartitionNameTxn == currentLastPartitionNameTxn;
                if (isSameLayout && (txn > lastTxn || (lastSeqTxn == seqTxn && lastColumnVersion == columnVersion))) {
                    lastTxn = txn;
                    lastColumnVersion = columnVersion;
                    lastSeqTxn = seqTxn;
                    return;
                }
                if (txn == lastTxn) {
                    // Same txn with a different layout or seqTxn (e.g. primary rewind): reset cleanly.
                    clearPartitions();
                    metadataVersion = -1;
                    truncateVersion = 0;
                    lastPartitionTimestamp = Numbers.LONG_NULL;
                    lastPartitionNameTxn = UNSET;
                }
            } else {
                clearPartitions();
                tableId = tokenTableId;
                metadataVersion = -1;
                truncateVersion = 0;
                lastPartitionTimestamp = Numbers.LONG_NULL;
                lastPartitionNameTxn = UNSET;
            }
            final boolean isMetadataChanged = txMetadataVersion != metadataVersion;
            metadataVersion = txMetadataVersion;
            final boolean isTruncated = txTruncateVersion != truncateVersion;
            truncateVersion = txTruncateVersion;

            final long epoch = ++this.epoch;
            boolean hasPrevLastPartition = false;
            PartitionEntry newestKnownPartition = null;
            for (int i = 0; i < partitionCount; i++) {
                final long partitionTimestamp = txReader.getPartitionTimestampByIndex(i);
                final long partitionNameTxn = txReader.getPartitionNameTxn(i);
                hasPrevLastPartition |= partitionTimestamp == lastPartitionTimestamp;
                nameSink.clear();
                TableUtils.setSinkForNativePartition(
                        nameSink,
                        timestampType,
                        partitionBy,
                        partitionTimestamp,
                        partitionNameTxn
                );
                final int keyIndex = partitions.keyIndex(nameSink);
                final PartitionEntry partition;
                if (keyIndex < 0) {
                    partition = partitions.valueAtQuick(keyIndex);
                    assert partition.partitionTimestamp == partitionTimestamp && partition.partitionNameTxn == partitionNameTxn;
                    if (isMetadataChanged) {
                        partition.forget();
                    }
                    newestKnownPartition = partition;
                } else {
                    partition = new PartitionEntry(partitionTimestamp, partitionNameTxn);
                    partitions.putAt(keyIndex, nameSink, partition);
                }
                partition.epoch = epoch;
                partition.txnIndex = i;
            }
            if (newestKnownPartition != null && (isTruncated || !hasPrevLastPartition)) {
                newestKnownPartition.forget();
            }
            lastPartitionTimestamp = currentLastPartitionTimestamp;
            lastPartitionNameTxn = currentLastPartitionNameTxn;
            if (partitions.size() > partitionCount) {
                evictStalePartitions(epoch);
            }
            lastPartitionTableVersion = partitionTableVersion;
            lastPartitionCount = partitionCount;
            lastTxn = txn;
            lastColumnVersion = columnVersion;
            lastSeqTxn = seqTxn;
            syncCount++;
        }
    }
}
