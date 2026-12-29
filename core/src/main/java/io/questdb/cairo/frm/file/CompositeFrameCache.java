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

package io.questdb.cairo.frm.file;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.frm.Frame;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Files;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The writable and read-only frames a {@link io.questdb.cairo.TableWriter} last ran merge-append plans through, kept
 * open across commits for the few partitions a stream of inserts keeps landing on - the last one and the one before
 * it, typically. A plan that finds its partition here starts with every column file open and every read-only mapping
 * in place, so a commit opens, maps and allocates nothing a previous commit already did.
 * <p>
 * Nothing is kept by default. A plan that went through MARKS its entry; once the insert commit that ran it has landed
 * in {@code _txn}, the writer CERTIFIES the cache: every marked entry is stamped with that table txn, and every other
 * entry is closed. A lookup reuses an entry only when its stamp is the table's current txn - so any commit at all
 * between the two inserts, whatever it was (an ALTER, an UPDATE, a writer command, compaction, a squash, a
 * truncate), leaves the entry unusable without anything having to name it. Within the inserting commit itself the
 * writer certifies nothing when something other than the plans may have written the files the frames hold; see
 * {@link #certify}. On top of the stamp an entry is keyed by the partition's name txn, the table's metadata version and
 * the partition's physical extent, and a lookup under any other key closes it. All of it coarse on purpose: the cache
 * is a fast path for the steady state, and anything that is not the steady state simply reopens.
 * <p>
 * Every table is cached whatever its width: an entry holds up to two files per column in each of its two frames
 * (plus open index files for indexed columns), open while the writer idles in its pool, and
 * {@code cairo.o3.partition.merge.append.frame.cache.size} is what bounds that.
 * <p>
 * Partition tasks run on worker threads, one task per partition at a time, so an entry has at most one user and the
 * lookup is the only thing several threads contend on.
 */
public class CompositeFrameCache implements QuietCloseable {
    private static final Log LOG = LogFactory.getLog(CompositeFrameCache.class);
    private final @Nullable CairoEngine engine;
    private final Entry[] entries;
    private final int partitionBy;
    private final TimestampDriver timestampDriver;
    private final int timestampType;
    private long clock;
    private volatile @Nullable TableToken tableToken;

    public CompositeFrameCache(int capacity, TimestampDriver timestampDriver) {
        this(capacity, timestampDriver, null, null, ColumnType.TIMESTAMP, PartitionBy.NONE);
    }

    public CompositeFrameCache(
            int capacity,
            TimestampDriver timestampDriver,
            @Nullable CairoEngine engine,
            @Nullable TableToken tableToken,
            int timestampType,
            int partitionBy
    ) {
        assert capacity > 0;
        this.engine = engine;
        this.entries = new Entry[capacity];
        this.tableToken = tableToken;
        this.timestampDriver = timestampDriver;
        this.timestampType = timestampType;
        this.partitionBy = partitionBy;
        for (int i = 0; i < capacity; i++) {
            entries[i] = new Entry();
        }
    }

    /**
     * Hands out the entry for {@code partitionTimestamp}: a populated one when the cache holds this version of the
     * partition under this metadata version, at exactly the extent the last plan through it left, certified at the
     * table's current txn - otherwise an empty one for the caller to {@link #fill}. Null when every slot is in use by
     * another partition's task, in which case the caller runs with frames of its own. Every entry returned is in use by
     * the caller until it {@link #release}s it.
     *
     * @param tableTxn the table's committed txn, the one the commit about to write builds on
     */
    public Entry acquire(long partitionTimestamp, long nameTxn, long metadataVersion, long extent, long tableTxn) {
        FrameImpl oldSource = null;
        FrameImpl oldTarget = null;
        long oldPartitionTs = Long.MIN_VALUE;
        long oldNameTxn = -1;
        boolean isTrimOld = false;
        Entry result = null;
        synchronized (this) {
            Entry victim = null;
            for (int i = 0, n = entries.length; i < n; i++) {
                final Entry e = entries[i];
                if (e.inUse) {
                    continue;
                }
                if (e.partitionTimestamp == partitionTimestamp) {
                    if (e.certifiedTxn != tableTxn || e.nameTxn != nameTxn || e.metadataVersion != metadataVersion || e.extent != extent) {
                        // Not certified at the txn this commit builds on - something committed since, or another metadata
                        // version or extent. Detach the old frames under the lock and close/trim outside it: at most one
                        // O3 task runs for this partition at a time, so closing before returning cannot race with another
                        // worker while avoiding holding the monitor across munmap/ftruncate/close on wide tables.
                        oldSource = e.source;
                        oldTarget = e.target;
                        oldPartitionTs = e.partitionTimestamp;
                        oldNameTxn = e.nameTxn;
                        isTrimOld = oldTarget != null && e.nameTxn == nameTxn && extent <= e.extent;
                        e.clear();
                    }
                    result = e.use(partitionTimestamp, nameTxn, metadataVersion, ++clock);
                    break;
                }
                // The empty slot wins over any populated one; among populated ones the longest idle goes.
                if (victim == null || (victim.target != null && (e.target == null || e.lastUsed < victim.lastUsed))) {
                    victim = e;
                }
            }
            if (result == null) {
                if (victim == null) {
                    return null;
                }
                // Victim belongs to a different partition that another worker could target in this commit, so finish
                // closing and trimming it before releasing the lock.
                evictEntry(victim, victim.target != null);
                result = victim.use(partitionTimestamp, nameTxn, metadataVersion, ++clock);
            }
        }
        if (oldSource != null || oldTarget != null) {
            try {
                closeDetachedFrames(oldSource, oldTarget, oldPartitionTs, oldNameTxn, isTrimOld);
            } catch (Throwable th) {
                synchronized (this) {
                    result.clear();
                }
                throw th;
            }
        }
        return result;
    }

    /**
     * Run once the insert commit that ran this commit's plans has landed in {@code _txn}: stamps every marked entry
     * with {@code tableTxn} while keeping its preallocated extents warm for subsequent commits, trims non-preallocating
     * over-reservations immediately, and closes every other entry (trimming any live native partition leaving the cache).
     *
     * @param tableTxn the table's committed txn after this insert commit landed
     * @param canKeep  false when something other than the plans may have written the frames' files in this same
     *                 txn; every entry is closed then
     */
    public synchronized void certify(TxReader txReader, long tableTxn, boolean canKeep) {
        for (int i = 0, n = entries.length; i < n; i++) {
            final Entry e = entries[i];
            if (e.inUse) {
                // Cannot happen at a commit boundary; if it does, the entry closes when it is released.
                e.evictOnRelease = true;
                e.isSkipTrimOnRelease = false;
            } else if (e.target != null) {
                final int partitionIndex = txReader.getPartitionIndex(e.partitionTimestamp);
                final boolean isSameNativePartition = partitionIndex > -1
                        && txReader.getPartitionNameTxn(partitionIndex) == e.nameTxn
                        && !txReader.isPartitionParquet(partitionIndex)
                        && !txReader.isPartitionRemote(partitionIndex)
                        && !txReader.isPartitionReadOnly(partitionIndex)
                        && !txReader.isPartitionDeltaActive(partitionIndex);
                if (canKeep && e.marked && isSameNativePartition) {
                    // Non-preallocating commits (first commit on a freshly opened frame with maxPreallocSize == 0, or
                    // writerDataAppendPageSize <= PAGE_SIZE) allocate exact sizes; trim any dedup-merge over-estimate
                    // now without discarding the known file length. Reused preallocating frames keep their geometric
                    // slack across commits until rollover, eviction, or writer close.
                    if (e.target.getMaxPreallocSize() <= Files.PAGE_SIZE
                            && e.target.hasUnusedReservation()
                            && (engine == null || !engine.isDurabilityFailed())) {
                        // Close e.source's kept read-only mappings before trimming e.target so they do not block
                        // ftruncate on Windows (ERROR_USER_MAPPED_FILE); e.source reopens columns lazily on MERGE.
                        if (e.source != null) {
                            e.source.releaseKeptColumns();
                        }
                        try {
                            e.target.trimUnusedReservation();
                        } finally {
                            evictPartitionDiskSize(e.partitionTimestamp, e.nameTxn);
                        }
                    }
                    if (txReader.isPartitionComposite(partitionIndex)) {
                        e.hasPlainBounds = false;
                    }
                    e.certifiedTxn = tableTxn;
                    e.marked = false;
                } else {
                    // TableWriter is the sole writer for this table and nothing grows a cached frame's open column
                    // files behind the cache, so any live native partition leaving the cache trims its slack safely.
                    evictEntry(e, isSameNativePartition);
                }
            } else {
                evictEntry(e, false);
            }
        }
    }

    @Override
    public void close() {
        evictAll(false);
    }

    /**
     * Closes the entry holding version {@code nameTxn} of partition {@code partitionTimestamp}, if any, ahead of that
     * version's directory being removed: the frames hold every column file of it open, and mapped.
     */
    public synchronized void evict(long partitionTimestamp, long nameTxn) {
        evict(partitionTimestamp, nameTxn, false);
    }

    /**
     * Closes the entry holding version {@code nameTxn} of partition {@code partitionTimestamp}, if any, optionally
     * trimming preallocated column and index append-page slack before closing.
     */
    public synchronized void evict(long partitionTimestamp, long nameTxn, boolean isTrimUnused) {
        for (int i = 0, n = entries.length; i < n; i++) {
            final Entry e = entries[i];
            if (e.partitionTimestamp == partitionTimestamp && e.nameTxn == nameTxn) {
                if (e.inUse) {
                    e.evictOnRelease = true;
                    e.isSkipTrimOnRelease = !isTrimUnused;
                } else {
                    evictEntry(e, isTrimUnused && e.target != null);
                }
            }
        }
    }

    /**
     * Closes every entry nobody is using, optionally trimming preallocated tail space on populated entries, and marks
     * entries in use to close on release.
     */
    public synchronized void evictAll(boolean isTrimUnused) {
        Throwable failure = null;
        for (int i = 0, n = entries.length; i < n; i++) {
            final Entry e = entries[i];
            if (e.inUse) {
                e.evictOnRelease = true;
                e.isSkipTrimOnRelease = !isTrimUnused;
            } else {
                try {
                    evictEntry(e, isTrimUnused && e.target != null);
                } catch (Throwable th) {
                    if (engine != null && engine.isDataSyncFailureFatal(th)) {
                        final CairoError fatal = engine.poisonOnDataSyncFailure(th);
                        failure = Misc.foldCleanupFailurePreferringError(failure, fatal != null ? fatal : th);
                    } else {
                        failure = Misc.foldCleanupFailurePreferringError(failure, th);
                    }
                }
            }
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Populates an empty entry {@link #acquire} handed out with the frames the caller opened for it. The frames
     * belong to the cache from here on: it closes them, the caller does not.
     */
    public synchronized void fill(Entry entry, Frame target, Frame source) {
        assert entry.inUse && entry.target == null;
        entry.target = (FrameImpl) target;
        entry.source = (FrameImpl) source;
    }

    /**
     * The number of entries a commit building on {@code tableTxn} would reuse; for tests.
     */
    public synchronized int getReusableCount(long tableTxn) {
        int count = 0;
        for (int i = 0, n = entries.length; i < n; i++) {
            if (entries[i].target != null && entries[i].certifiedTxn == tableTxn) {
                count++;
            }
        }
        return count;
    }

    /**
     * Copies the certified plain-partition {@code (tsLo, tsHi)} bounds into {@code boundsOut} when this cache holds
     * an idle certified entry matching the partition's version and extent. Avoids opening and mapping {@code ts.d}
     * on steady-state in-order commits.
     */
    public synchronized boolean readPlainBounds(
            long partitionTimestamp,
            long nameTxn,
            long metadataVersion,
            long extent,
            long tableTxn,
            LongList boundsOut
    ) {
        for (int i = 0, n = entries.length; i < n; i++) {
            final Entry e = entries[i];
            if (!e.inUse
                    && e.target != null
                    && e.hasPlainBounds
                    && e.partitionTimestamp == partitionTimestamp
                    && e.certifiedTxn == tableTxn
                    && e.nameTxn == nameTxn
                    && e.metadataVersion == metadataVersion
                    && e.extent == extent) {
                boundsOut.add(e.plainTsLo, e.plainTsHi);
                return true;
            }
        }
        return false;
    }

    /**
     * Returns an entry {@link #acquire} handed out, with the extent the plan left the partition at. A plan that went
     * through MARKS the entry, which keeps it only until {@link #certify}; until then nothing reuses it. With
     * {@code success} false, or after an {@link #evictAll} that ran while the entry was in use, its frames are closed.
     */
    public synchronized void release(
            Entry entry,
            boolean success,
            boolean isSkipTrimOnFailure,
            long extent,
            boolean hasPlainBounds,
            long plainTsLo,
            long plainTsHi
    ) {
        assert entry.inUse;
        entry.inUse = false;
        entry.certifiedTxn = -1;
        if (!success || entry.evictOnRelease) {
            evictEntry(entry, entry.target != null && !entry.isSkipTrimOnRelease && !isSkipTrimOnFailure);
        } else {
            entry.extent = extent;
            entry.hasPlainBounds = hasPlainBounds;
            entry.plainTsLo = plainTsLo;
            entry.plainTsHi = plainTsHi;
            entry.marked = true;
        }
    }

    public synchronized void syncMapped() {
        for (int i = 0, n = entries.length; i < n; i++) {
            final Entry e = entries[i];
            if (!e.inUse && e.target != null) {
                e.target.syncMapped();
            }
        }
    }

    public synchronized void updateTableToken(@Nullable TableToken tableToken) {
        this.tableToken = tableToken;
    }

    private void closeDetachedFrames(
            FrameImpl source,
            FrameImpl target,
            long partitionTimestamp,
            long nameTxn,
            boolean isTrimUnused
    ) {
        final boolean isTrim = isTrimUnused && (engine == null || !engine.isDurabilityFailed());
        boolean hasUnused = false;
        Throwable failure = null;
        if (target != null) {
            LOG.debug().$("closing cached partition frames [partitionTimestamp=").$ts(timestampDriver, partitionTimestamp)
                    .$(", nameTxn=").$(nameTxn)
                    .$(", trim=").$(isTrim)
                    .I$();
        }
        try {
            if (isTrim && target != null) {
                try {
                    hasUnused = target.hasUnusedReservation();
                } catch (Throwable th) {
                    failure = th;
                }
            }
            // Close the read-only source BEFORE trimming target so its read-only mappings do not block ftruncate on Windows.
            failure = Misc.freeBestEffortPreferringError(failure, source);
            if (target != null) {
                try {
                    target.resetReservation(isTrim && failure == null);
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailurePreferringError(failure, th);
                }
                failure = Misc.freeBestEffortPreferringError(failure, target);
            }
        } finally {
            if (hasUnused) {
                evictPartitionDiskSize(partitionTimestamp, nameTxn);
            }
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    private void evictEntry(Entry e, boolean isTrimUnused) {
        final FrameImpl source = e.source;
        final FrameImpl target = e.target;
        final long partitionTs = e.partitionTimestamp;
        final long nameTxn = e.nameTxn;
        e.clear();
        if (source != null || target != null) {
            closeDetachedFrames(source, target, partitionTs, nameTxn, isTrimUnused);
        }
    }

    private void evictPartitionDiskSize(long partitionTs, long nameTxn) {
        final TableToken token = this.tableToken;
        if (engine != null && token != null) {
            engine.getTableDiskSizeCache().evictPartition(token, timestampType, partitionBy, partitionTs, nameTxn);
        }
    }

    public static final class Entry {
        // The table txn certify() stamped this entry with; -1 when not certified, which no lookup matches.
        private long certifiedTxn = -1;
        private boolean evictOnRelease;
        // The partition's physical extent E the last plan through this entry left it at.
        private long extent = -1;
        // True when plainTsLo/plainTsHi hold the exact first/last row timestamps of a plain (non-composite) partition.
        private boolean hasPlainBounds;
        private boolean inUse;
        private boolean isSkipTrimOnRelease;
        private long lastUsed;
        // Set when a plan went through this entry, cleared when certify() stamps it.
        private boolean marked;
        private long metadataVersion;
        private long nameTxn;
        private long partitionTimestamp = Long.MIN_VALUE;
        private long plainTsHi;
        private long plainTsLo;
        private FrameImpl source;
        private FrameImpl target;

        /**
         * The read-only frame over the partition, or null when the entry is empty.
         */
        public FrameImpl getSource() {
            return source;
        }

        /**
         * The writable frame over the partition, or null when the entry is empty.
         */
        public FrameImpl getTarget() {
            return target;
        }

        public boolean isPopulated() {
            return target != null;
        }

        private void clear() {
            source = null;
            target = null;
            partitionTimestamp = Long.MIN_VALUE;
            nameTxn = -1;
            metadataVersion = -1;
            extent = -1;
            hasPlainBounds = false;
            plainTsLo = 0;
            plainTsHi = 0;
            certifiedTxn = -1;
            marked = false;
            inUse = false;
            evictOnRelease = false;
            isSkipTrimOnRelease = false;
        }

        private Entry use(long partitionTimestamp, long nameTxn, long metadataVersion, long clock) {
            this.partitionTimestamp = partitionTimestamp;
            this.nameTxn = nameTxn;
            this.metadataVersion = metadataVersion;
            this.lastUsed = clock;
            this.inUse = true;
            return this;
        }
    }
}
