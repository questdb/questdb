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
import io.questdb.std.CharSequenceObjHashMap;
import io.questdb.std.ConcurrentHashMap;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.Hash;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.str.DirectUtf8Sequence;
import io.questdb.std.str.DirectUtf8StringList;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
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
    private final CairoEngine engine;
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
     * Returns the total size of the regular files below the table directory, following symlinks to directories, the
     * same value that {@link FilesFacade#getDirSize(Path)} returns for it.
     *
     * @param txReader consistent snapshot of the table's {@code _txn} file
     * @param path     scratch, left undefined
     * @param nameSink scratch, left undefined
     * @param scratch  scratch, left undefined
     */
    public long getDiskSize(
            @NotNull TableToken tableToken,
            @NotNull TxReader txReader,
            int timestampType,
            int partitionBy,
            @NotNull Path path,
            @NotNull StringSink nameSink,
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

        // the file-system work comes before and after the lock, so that a call waits for no other call's work
        long size = observe(txReader, timestampType, partitionBy, path, nameSink, scratch, ff, circuitBreaker);
        final TableEntry entry = getOrCreateEntry(tableToken.getDirName());
        final int rootLen = path.size();
        final ObjList<PartitionEntry> walkedPartitions = scratch.walkedPartitions;
        try {
            final long now;
            lock(entry, tableToken, circuitBreaker);
            try {
                now = configuration.getMillisecondClock().getTicks();
                size += entry.measure(tableToken, txReader, timestampType, partitionBy, nameSink, scratch, now, ttl, circuitBreaker);
            } finally {
                entry.lock.unlock();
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
    public int getTableCount() {
        return tables.size();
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

    // Lists the table directory: returns the size of the regular files in it, and records the name and the time of
    // each directory, and the _delta time of each partition that _txn marks as having one.
    private static long observe(
            TxReader txReader,
            int timestampType,
            int partitionBy,
            Path path,
            StringSink nameSink,
            DiskSizeScratch scratch,
            FilesFacade ff,
            SqlExecutionCircuitBreaker circuitBreaker
    ) {
        final DirectUtf8StringList dirNames = scratch.dirNames;
        final LongList dirModifiedTimes = scratch.dirModifiedTimes;
        dirNames.clear();
        dirModifiedTimes.clear();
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
                    dirModifiedTimes.add(ff.getLastModified(path.$()));
                    circuitBreaker.statefulThrowExceptionIfTripped();
                } while (ff.findNext(pFind) > 0);
            } finally {
                ff.findClose(pFind);
            }
        }
        if (txReader.hasAnyDelta()) {
            for (int i = 0, n = txReader.getPartitionCount(); i < n; i++) {
                if (txReader.getPartitionHasDelta(i)) {
                    nameSink.clear();
                    TableUtils.setSinkForNativePartition(
                            nameSink,
                            timestampType,
                            partitionBy,
                            txReader.getPartitionTimestampByIndex(i),
                            txReader.getPartitionNameTxn(i)
                    );
                    path.trimTo(rootLen).concat(nameSink).concat(TableUtils.DELTA_DIR_NAME).$();
                    scratch.deltaModifiedTimes.extendAndSet(i, ff.getLastModified(path.$()));
                }
            }
        }
        path.trimTo(rootLen);
        return total;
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
        private final LongList deltaModifiedTimes = new LongList();
        private final LongList dirModifiedTimes = new LongList();
        private final DirectUtf8StringList dirNames = new DirectUtf8StringList(64, 8);
        private final LongList walkedChangeCounts = new LongList();
        private final IntList walkedDirIndexes = new IntList();
        // null where the call does not keep the size it walks
        private final ObjList<PartitionEntry> walkedPartitions = new ObjList<>();

        @Override
        public void close() {
            dirNames.close();
        }
    }

    private static class PartitionEntry {
        // a published size counts only while this count equals the one it was published with
        private long changeCount;
        private long dirMtime;
        private long epoch;
        // written by a call after its walk, without the lock
        private volatile PublishedSize publishedSize;
        private long rowCount = -1;
        private int txnIndex;
        private long unchangedSince = UNSET;
        private long versionWord;

        private void forget() {
            changeCount++;
            unchangedSince = UNSET;
        }
    }

    private record PublishedSize(long changeCount, long size, long measuredAt) {
    }

    private static class TableEntry {
        private final ReentrantLock lock = new ReentrantLock();
        private final CharSequenceObjHashMap<PartitionEntry> partitions = new CharSequenceObjHashMap<>();
        private long epoch;
        private long lastPartitionTimestamp = Numbers.LONG_NULL;
        private int metadataVersion = -1;
        private int tableId = -1;
        private long truncateVersion;

        private void evictStalePartitions(long epoch) {
            final ObjList<CharSequence> names = partitions.keys();
            // walk backwards: removeAtQuick() moves the last name into the vacated slot
            for (int i = names.size() - 1; i > -1; i--) {
                final int keyIndex = partitions.keyIndex(names.getQuick(i));
                if (partitions.valueAtQuick(keyIndex).epoch != epoch) {
                    partitions.removeAtQuick(keyIndex, i);
                }
            }
        }

        private long expiryAge(long ttl, long partitionTimestamp) {
            return ttl - (Hash.hashLong128_64(tableId, partitionTimestamp) & Long.MAX_VALUE) % (ttl / 2 + 1);
        }

        // Returns the sizes the cache keeps and records in the scratch the directories the caller is to walk.
        private long measure(
                TableToken tableToken,
                TxReader txReader,
                int timestampType,
                int partitionBy,
                StringSink nameSink,
                DiskSizeScratch scratch,
                long now,
                long ttl,
                SqlExecutionCircuitBreaker circuitBreaker
        ) {
            if (tableId != tableToken.getTableId()) {
                partitions.clear();
                tableId = tableToken.getTableId();
            }
            final boolean isMetadataChanged = txReader.getMetadataVersion() != metadataVersion;
            metadataVersion = txReader.getMetadataVersion();
            final boolean isTruncated = txReader.getTruncateVersion() != truncateVersion;
            truncateVersion = txReader.getTruncateVersion();

            final long epoch = ++this.epoch;
            final int partitionCount = txReader.getPartitionCount();
            boolean hasPrevLastPartition = false;
            PartitionEntry newestKnownPartition = null;
            for (int i = 0; i < partitionCount; i++) {
                final long partitionTimestamp = txReader.getPartitionTimestampByIndex(i);
                hasPrevLastPartition |= partitionTimestamp == lastPartitionTimestamp;
                nameSink.clear();
                TableUtils.setSinkForNativePartition(
                        nameSink,
                        timestampType,
                        partitionBy,
                        partitionTimestamp,
                        txReader.getPartitionNameTxn(i)
                );
                final int keyIndex = partitions.keyIndex(nameSink);
                final PartitionEntry partition;
                if (keyIndex < 0) {
                    partition = partitions.valueAtQuick(keyIndex);
                    if (isMetadataChanged) {
                        partition.forget();
                    }
                    newestKnownPartition = partition;
                } else {
                    partition = new PartitionEntry();
                    partitions.putAt(keyIndex, nameSink.toString(), partition);
                }
                partition.epoch = epoch;
                partition.txnIndex = i;
            }
            if (newestKnownPartition != null && (isTruncated || !hasPrevLastPartition)) {
                newestKnownPartition.forget();
            }
            lastPartitionTimestamp = partitionCount > 0
                    ? txReader.getPartitionTimestampByIndex(partitionCount - 1)
                    : Numbers.LONG_NULL;

            final DirectUtf8StringList dirNames = scratch.dirNames;
            final IntList walkedDirIndexes = scratch.walkedDirIndexes;
            final ObjList<PartitionEntry> walkedPartitions = scratch.walkedPartitions;
            final LongList walkedChangeCounts = scratch.walkedChangeCounts;
            walkedDirIndexes.clear();
            walkedPartitions.clear();
            walkedChangeCounts.clear();
            long total = 0;
            for (int i = 0, n = dirNames.size(); i < n; i++) {
                final DirectUtf8Sequence dirName = dirNames.getQuick(i);
                PartitionEntry partition = null;
                nameSink.clear();
                if (Utf8s.utf8ToUtf16(dirName.lo(), dirName.hi(), nameSink)) {
                    final int keyIndex = partitions.keyIndex(nameSink);
                    if (keyIndex < 0) {
                        partition = partitions.valueAtQuick(keyIndex);
                        if (partition.epoch != epoch || partition.txnIndex == partitionCount - 1) {
                            partition = null;
                        }
                    }
                }
                final long size = partition != null
                        ? measurePartition(partition, txReader, scratch.dirModifiedTimes.getQuick(i), scratch.deltaModifiedTimes, now, ttl)
                        : WALK;
                if (size > -1) {
                    total += size;
                } else {
                    walkedDirIndexes.add(i);
                    walkedPartitions.add(size == WALK_AND_KEEP ? partition : null);
                    walkedChangeCounts.add(partition != null ? partition.changeCount : 0);
                }
                circuitBreaker.statefulThrowExceptionIfTripped();
            }

            if (partitions.size() > partitionCount) {
                evictStalePartitions(epoch);
            }
            return total;
        }

        // Returns the kept size of the partition, or WALK or WALK_AND_KEEP. Decides from the times the call read before
        // it took the lock.
        private long measurePartition(
                PartitionEntry partition,
                TxReader txReader,
                long observedDirMtime,
                LongList observedDeltaMtimes,
                long now,
                long ttl
        ) {
            final int index = partition.txnIndex;
            final long rowCount = txReader.getPartitionSize(index);
            final long versionWord = txReader.getPartitionVersionWord(index);
            long dirMtime = observedDirMtime;
            if (txReader.getPartitionHasDelta(index)) {
                dirMtime = Math.max(dirMtime, observedDeltaMtimes.getQuick(index));
            }
            if (partition.rowCount != rowCount || partition.versionWord != versionWord || partition.dirMtime != dirMtime) {
                partition.rowCount = rowCount;
                partition.versionWord = versionWord;
                partition.dirMtime = dirMtime;
                partition.forget();
            }

            final PublishedSize publishedSize = partition.publishedSize;
            if (publishedSize != null
                    && publishedSize.changeCount == partition.changeCount
                    && now - publishedSize.measuredAt < expiryAge(ttl, txReader.getPartitionTimestampByIndex(index))) {
                return publishedSize.size;
            }
            if (partition.unchangedSince == UNSET) {
                partition.unchangedSince = now;
            }
            return dirMtime > 0 && now - partition.unchangedSince >= RACY_WINDOW_MILLIS ? WALK_AND_KEEP : WALK;
        }
    }
}
