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
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.str.DirectUtf8StringList;
import io.questdb.std.str.DirectUtf8StringZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Engine-wide cache of partition directory sizes behind the {@code table_storage()} function.
 * <p>
 * Measuring a table directory means stat-ing every file of every partition, which takes seconds
 * on databases with millions of files. Time-series tables change almost exclusively in their last
 * partition, so this cache keeps the size of every other partition and re-walks a partition
 * directory only when one of these changes:
 * <ul>
 *     <li>the directory name, which carries the partition name transaction: a partition rewrite
 *     (O3 merge, squash, conversion) produces a new directory, which is a different cache key;</li>
 *     <li>the partition row count or the fourth word of the partition's entry in {@code _txn},
 *     which catches in-place writes. The word holds the file size of a Parquet partition, the
 *     geometry pointer of a composite one or the last transaction that wrote any other native one,
 *     and the writer of a WAL table changes it in every commit that changes the files of the
 *     partition: in-place appends and merges, UPDATE. A non-WAL table records no transaction
 *     there, so the row count and the modification time are all it has;</li>
 *     <li>the modification time of the partition directory, which the file system updates
 *     whenever a file is created, deleted or renamed in it: new column versions, purges of
 *     superseded files. It does not change while a file grows or shrinks in place;</li>
 *     <li>for a partition that holds Delta data, the modification time of its {@code _delta}
 *     directory. The Delta store changes the files below it in place, which neither {@code _txn}
 *     nor the partition directory shows, and sets that time after every change. The cache reads
 *     it only for the partitions {@code _txn} flags, one more stat for each;</li>
 *     <li>the metadata version recorded in {@code _txn}. A schema change such as ADD INDEX or a
 *     column type change creates files in every partition and then grows them in place before it
 *     commits, so a size measured in the middle of it would pass every check above. Its commit
 *     bumps the metadata version, which makes the cache re-walk every partition of the table;</li>
 *     <li>the removal of the last partition, which the truncate version recorded in {@code _txn}
 *     or the disappearance of the previously last partition reveals. The writer then reopens
 *     the partition before the removed one and grows its column files to an append page before
 *     the removal commits, so a call that read {@code _txn} before the commit measures a grown
 *     partition that it believes sealed. The cache re-walks the newest partition it knew
 *     before;</li>
 *     <li>the age of the cached size, which {@link CairoConfiguration#getTableStorageCacheTTL()}
 *     bounds, so that changes invisible to the checks above eventually show up: in-place edits
 *     by external tools, writes that grow a file and then roll back, column files that UPDATE
 *     rewrites in a non-WAL table until the purge of their superseded versions, and a replace
 *     commit that removes the last partition when a partition with the same timestamp replaces
 *     it before the next call.</li>
 * </ul>
 * The cache measures on every call: the last partition, which the writer holds open for appends,
 * the files in the table root, and the directories {@code _txn} does not list (WAL segments, the
 * sequencer, detached partitions, partition versions awaiting purge).
 * <p>
 * REINDEX rewrites index files in place without a {@code _txn} commit, so it evicts the table,
 * see {@link #evict(TableToken)}.
 * <p>
 * The cache reads the TTL on every call and applies it to every cached size, so that a
 * configuration reload takes effect immediately, including for the sizes cached before it. A TTL
 * of 0 bypasses the cache, which then releases the sizes it holds.
 * <p>
 * Directory modification times have a coarse granularity on some file systems, so the cache does
 * not keep a size measured within {@link #RACY_WINDOW_MILLIS} of the directory's last
 * modification: a further change within the same clock tick would leave the modification time,
 * and so the cache entry, looking unchanged. File systems that report no modification time for
 * directories leave every partition uncached.
 * <p>
 * A walk that cannot open a partition directory, for lack of permission or of file descriptors,
 * measures 0 bytes. The cache does not keep such a size, so the next call walks the partition
 * again. A walk that fails only below the partition directory, in its {@code _delta} directory,
 * stays cached until the TTL.
 * <p>
 * The cache does not keep a size either within {@link #RACY_WINDOW_MILLIS} of the call that first
 * saw the partition's {@code _txn} entry change. A commit that merges late rows into a partition
 * in place reserves file space, commits {@code _txn} and only then gives back the space it did
 * not write, so a size measured right after the commit carries the entry of the commit and files
 * that are about to shrink. A partition that got such a write is walked on every call inside the
 * window and once more after it.
 * <p>
 * The window also starts for the partition before the last one at a call that finds the truncate
 * version changed since the previous call, or other than 0 at the first call on a table, and the
 * last partition in a directory the cache holds no entry of. An ATTACH of a partition newer than
 * the last one does both: it bumps that version and names the directory of the attached partition
 * after its own transaction. It commits {@code _txn} and only then truncates the column files of
 * the previous last partition, which the writer held open for appends, grown to an append page. No
 * call needs to have seen that partition as the last one: an out-of-order write may have moved it
 * to a new directory, the cache may hold nothing of the table, or a call may have applied an older
 * {@code _txn} snapshot after a newer one. The call starts this window when it reads {@code _txn},
 * where it also records the truncate version and the last partition: a call that stopped before
 * its walk reached the partition, cancelled or unable to list the table directory, would otherwise
 * leave the next call nothing to detect.
 * <p>
 * A call that holds no earlier entry of a partition cannot see a change, so the window also
 * starts when the cache first measures a composite partition, which is what such a commit leaves
 * behind: after a server start, an eviction of the table or a TTL of 0. Any other partition
 * measured for the first time is kept at once, unless the rule above applies to it.
 * <p>
 * Callers measuring the same table serialize on a per-table lock while they read and update the
 * sizes the cache keeps. They walk the last partition and the directories {@code _txn} does not
 * list after releasing it, so that they do not wait for each other's walks of what the cache does
 * not keep. Different tables proceed in parallel.
 * <p>
 * The table name registry evicts a table when it retires the table's directory, see
 * {@link #evict(TableToken)}, and re-validates the cache after it reloads, see
 * {@link #evictDroppedTables()}, so queries never scan the cache for dropped tables.
 */
public class TableDiskSizeCache {
    /**
     * Minimum age of a directory modification for its measured size to be cached.
     */
    public static final long RACY_WINDOW_MILLIS = 2_000;
    private static final long LOCK_POLL_MILLIS = 50;
    private final CairoEngine engine;
    private final ConcurrentHashMap<TableEntry> tables = new ConcurrentHashMap<>();

    public TableDiskSizeCache(CairoEngine engine) {
        this.engine = engine;
    }

    public void clear() {
        tables.clear();
    }

    /**
     * Forgets the sizes of a table. The table name registry calls it when it retires the table's
     * directory: a dropped table, or a non-WAL table that a rename moved to a new directory. The
     * registry calls it once the directory stops resolving, and a drop calls it before releasing
     * the table name, so no table created under the same directory name can own an entry yet.
     * REINDEX calls it after it rewrites index files in place, so that the next call re-measures
     * the partitions it rebuilt. A call measuring the table concurrently keeps the entry it
     * holds, and the next call starts a new one.
     *
     * @param tableToken table to forget
     */
    public void evict(@NotNull TableToken tableToken) {
        tables.remove(tableToken.getDirName());
    }

    /**
     * Evicts the entry of every directory that the table name registry no longer resolves to a
     * live table. The registry calls it after it reloads, which is how a read-only instance
     * learns about dropped tables.
     */
    public void evictDroppedTables() {
        for (CharSequence dirName : tables.keySet()) {
            if (engine.getTableTokenByDirName(dirName) == null) {
                tables.remove(dirName);
            }
        }
    }

    /**
     * Returns the size, in bytes, of the table directory: the total size of the regular files
     * below it, following symlinks to directories, the same value that
     * {@link FilesFacade#getDirSize(Path)} returns for the directory.
     *
     * @param tableToken     table to measure
     * @param txReader       consistent snapshot of the table's {@code _txn} file
     * @param timestampType  type of the designated timestamp, to derive partition directory names
     * @param partitionBy    partitioning of the table, to derive partition directory names
     * @param path           scratch path, left in an undefined state
     * @param dirNames       scratch list, left in an undefined state
     * @param circuitBreaker circuit breaker of the calling query
     */
    public long getDiskSize(
            @NotNull TableToken tableToken,
            @NotNull TxReader txReader,
            int timestampType,
            int partitionBy,
            @NotNull Path path,
            @NotNull DirectUtf8StringList dirNames,
            @NotNull SqlExecutionCircuitBreaker circuitBreaker
    ) {
        final CairoConfiguration configuration = engine.getConfiguration();
        final FilesFacade ff = configuration.getFilesFacade();
        path.of(configuration.getDbRoot()).concat(tableToken.getDirName());
        final long ttl = configuration.getTableStorageCacheTTL();
        if (ttl <= 0) {
            // a configuration reload can disable the cache after queries filled it
            if (!tables.isEmpty()) {
                tables.clear();
            }
            return ff.getDirSize(path);
        }

        final TableEntry entry = getOrCreateEntry(tableToken.getDirName());
        final int rootLen = path.size();
        dirNames.clear();
        long size;
        lock(entry, tableToken, circuitBreaker);
        try {
            size = entry.measure(
                    tableToken,
                    txReader,
                    timestampType,
                    partitionBy,
                    path,
                    dirNames,
                    ff,
                    configuration.getMillisecondClock(),
                    ttl,
                    circuitBreaker
            );
        } finally {
            entry.lock.unlock();
        }
        // the cache keeps nothing of these directories, so their walks need no lock
        for (int i = 0, n = dirNames.size(); i < n; i++) {
            size += ff.getDirSize(path.trimTo(rootLen).concat(dirNames.getQuick(i)));
            circuitBreaker.statefulThrowExceptionIfTripped();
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
                // another query is measuring the same table, stay cancellable while waiting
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
                // A query that listed the table before a drop can get here after the registry
                // evicted it. The registry retires the directory before it evicts, so either this
                // check sees the directory retired, or the eviction runs after the insert above.
                if (engine.getTableTokenByDirName(dirName) == null) {
                    tables.remove(dirName, newEntry);
                }
            }
        }
        return entry;
    }

    private static class PartitionEntry {
        // modification time of the partition directory when the size was measured, or that of its
        // _delta directory when it is the later one
        private long dirMtime;
        // measurement round in which _txn last listed the partition
        private long epoch;
        // random value that places the expiry of the size in [ttl/2, ttl] after its measurement
        private long expiryJitter;
        // time of the measurement of the cached size
        private long measuredAt;
        // row count of the partition's _txn entry at the last measurement, -1 before the first one
        private long rowCount = -1;
        // cached size, -1 when there is none
        private long size = -1;
        // time of the measurement that first saw the current _txn entry replace another one or the
        // partition as a composite one, or of the call that found an ATTACH that may truncate its files
        private long txnEntryChangedAt = Long.MIN_VALUE / 2;
        // index of the partition in the _txn snapshot of the current measurement round
        private int txnIndex;
        // fourth word of the partition's _txn entry at the last measurement, see TxReader#getPartitionVersionWord
        private long versionWord;
    }

    private static class TableEntry {
        // name of the directory entry being listed
        private final DirectUtf8StringZ listedDirName = new DirectUtf8StringZ();
        private final ReentrantLock lock = new ReentrantLock();
        private final StringSink nameSink = new StringSink();
        // partition directory name -> partition entry
        private final CharSequenceObjHashMap<PartitionEntry> partitions = new CharSequenceObjHashMap<>();
        private final Rnd rnd = new Rnd();
        private long epoch;
        // timestamp of the last partition in the _txn snapshot of the previous measurement round
        private long lastPartitionTimestamp = Numbers.LONG_NULL;
        // metadata version in the _txn snapshot of the previous measurement round
        private int metadataVersion = -1;
        private int tableId = -1;
        // truncate version in the _txn snapshot of the previous measurement round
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

        private long measure(
                TableToken tableToken,
                TxReader txReader,
                int timestampType,
                int partitionBy,
                Path path,
                DirectUtf8StringList dirNames,
                FilesFacade ff,
                MillisecondClock clock,
                long ttl,
                SqlExecutionCircuitBreaker circuitBreaker
        ) {
            if (tableId != tableToken.getTableId()) {
                // A new entry, or the table was dropped and re-created under the same directory name. The
                // truncate version starts at 0, the version of a table that never attached a partition.
                partitions.clear();
                tableId = tableToken.getTableId();
                truncateVersion = 0;
            }

            // A schema change such as ADD INDEX grows files of every partition in place and only
            // then commits, bumping the metadata version: drop the sizes measured before the bump.
            final boolean isMetadataChanged = txReader.getMetadataVersion() != metadataVersion;
            metadataVersion = txReader.getMetadataVersion();
            // A drop bumps the truncate version. Dropping the last partition, like a replace commit
            // that removes it, makes the writer reopen the partition before it and grow its column
            // files before the removal commits.
            final boolean isTruncated = txReader.getTruncateVersion() != truncateVersion;
            truncateVersion = txReader.getTruncateVersion();

            // Mark the partitions of the _txn snapshot, keyed by their directory names.
            final long epoch = ++this.epoch;
            final int partitionCount = txReader.getPartitionCount();
            boolean hasPrevLastPartition = false;
            boolean isLastPartitionNew = false;
            PartitionEntry newestKnownPartition = null;
            PartitionEntry partitionBeforeLast = null;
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
                        partition.size = -1;
                    }
                    newestKnownPartition = partition;
                } else {
                    partition = new PartitionEntry();
                    partitions.putAt(keyIndex, nameSink.toString(), partition);
                    isLastPartitionNew = i == partitionCount - 1;
                }
                partition.epoch = epoch;
                partition.txnIndex = i;
                if (i == partitionCount - 2) {
                    partitionBeforeLast = partition;
                }
            }
            // An ATTACH of a partition newer than the last one bumps the truncate version and names the
            // directory of the attached partition after its own transaction, which no earlier commit used.
            // After its commit it truncates the files of the partition before the last one. The window
            // starts here, not when the walk reaches that partition: this call has just recorded the
            // truncate version and the last partition, so a call that stops before its walk gets there
            // would leave the next one nothing to detect.
            if (isTruncated && isLastPartitionNew && partitionBeforeLast != null) {
                partitionBeforeLast.txnEntryChangedAt = clock.getTicks();
                partitionBeforeLast.size = -1;
            }
            // When the last partition of the previous round is gone or a drop happened, the newest
            // partition known before may have been the last one in between, its files grown by the
            // writer. Any older partition kept a newer one throughout, so the writer never reopened it.
            if (newestKnownPartition != null && (isTruncated || !hasPrevLastPartition)) {
                newestKnownPartition.size = -1;
            }
            lastPartitionTimestamp = partitionCount > 0
                    ? txReader.getPartitionTimestampByIndex(partitionCount - 1)
                    : Numbers.LONG_NULL;

            // List the table root: size the partitions of the snapshot through the cache, and leave the
            // last partition and the other directories to the caller, which walks them without the lock.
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

                        PartitionEntry partition = null;
                        nameSink.clear();
                        if (Utf8s.utf8ToUtf16Z(pName, nameSink)) {
                            final int keyIndex = partitions.keyIndex(nameSink);
                            if (keyIndex < 0) {
                                partition = partitions.valueAtQuick(keyIndex);
                                if (partition.epoch != epoch) {
                                    partition = null;
                                }
                            }
                        }
                        if (partition != null && partition.txnIndex < partitionCount - 1) {
                            total += measurePartition(partition, txReader, path, ff, clock, ttl);
                        } else {
                            if (partition != null) {
                                // appends land in the last partition and grow its files in place
                                partition.size = -1;
                            }
                            // the name, as listed, so that a name that is not UTF-8 resolves too
                            dirNames.put(listedDirName.of(pName));
                        }
                        circuitBreaker.statefulThrowExceptionIfTripped();
                    } while (ff.findNext(pFind) > 0);
                } finally {
                    ff.findClose(pFind);
                }
            }

            if (partitions.size() > partitionCount) {
                evictStalePartitions(epoch);
            }
            return total;
        }

        private long measurePartition(
                PartitionEntry partition,
                TxReader txReader,
                Path path,
                FilesFacade ff,
                MillisecondClock clock,
                long ttl
        ) {
            final int index = partition.txnIndex;
            final long rowCount = txReader.getPartitionSize(index);
            final long versionWord = txReader.getPartitionVersionWord(index);
            long dirMtime = ff.getLastModified(path.$());
            if (txReader.getPartitionHasDelta(index)) {
                // The Delta store changes files below _delta in place and sets the modification time
                // of that directory after each change. A missing directory reads as -1.
                final int partitionLen = path.size();
                dirMtime = Math.max(dirMtime, ff.getLastModified(path.concat(TableUtils.DELTA_DIR_NAME).$()));
                path.trimTo(partitionLen).$();
            }
            final long now = clock.getTicks();
            if (partition.rowCount != rowCount || partition.versionWord != versionWord) {
                if (partition.rowCount > -1 || txReader.isPartitionComposite(index)) {
                    // A commit changed the partition's files in place. The writer may still change the
                    // files right after the commit, which nothing shows: it gives back the space a
                    // merge-append commit reserved and did not write. The cache keeps no size until the
                    // window passes. A composite partition seen for the first time may be right after a
                    // merge-append commit.
                    partition.txnEntryChangedAt = now;
                }
                partition.rowCount = rowCount;
                partition.versionWord = versionWord;
                partition.size = -1;
            }
            if (
                    partition.size > -1
                            && partition.dirMtime == dirMtime
                            // the current TTL applies, a configuration reload may have changed it
                            && now - partition.measuredAt < ttl - partition.expiryJitter % (ttl / 2 + 1)
            ) {
                return partition.size;
            }

            final long size = ff.getDirSize(path);
            // a walk that could not open the directory measures 0 bytes, which no partition with files has
            if (
                    size > 0
                            && dirMtime > 0
                            && now - dirMtime >= RACY_WINDOW_MILLIS
                            && now - partition.txnEntryChangedAt >= RACY_WINDOW_MILLIS
            ) {
                partition.dirMtime = dirMtime;
                partition.size = size;
                partition.measuredAt = now;
                // spread expiry over [ttl/2, ttl] to avoid re-walking all partitions in one call
                partition.expiryJitter = rnd.nextPositiveLong();
            } else {
                partition.size = -1;
            }
            return size;
        }
    }
}
