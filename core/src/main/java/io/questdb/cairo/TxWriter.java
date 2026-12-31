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

import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCMARW;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongHashSet;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.LPSZ;
import org.jetbrains.annotations.Nullable;

import java.io.Closeable;

import static io.questdb.cairo.TableUtils.*;

public final class TxWriter extends TxReader implements Closeable, Mutable, SymbolValueCountCollector {
    private final CairoConfiguration configuration;
    // The writer version that published the committed record currently at readBaseOffset (0 when written by an older
    // binary that does not maintain PARTITION_DEDUP_SORTED_BIT). Used by commitPartitionRange so copied untouched
    // partition entries never launder stale dedup-sorted bits or conversion licences under a fresh writer stamp.
    private int committedWriterVersion;
    // The partition-table part of the body checksum (TableUtils.combineTxnBodyChecksum), one entry per A/B
    // slot, hashed from the bytes that slot's area holds. The fast path rewrites only header words of the
    // area it republishes, so its checksum needs the header hash plus this entry -- O(1) instead of a pass
    // over every partition. An entry stays exact for the bytes in place: commitFullRecord() keeps the target
    // slot's entry only when the record keeps its geometry, and then folds in each partition-table int it
    // changes as it stores it; truncate() drops the entry before writing a body; the two in-place writers
    // that could overrun into a partition table drop it too. Entries are keyed by area geometry, so one never
    // applies to an area it did not hash, and a miss hashes the bytes afresh. With assertions enabled,
    // invalidatePartitionTableHashes() checks every entry it drops against a full recomputation.
    private final PartitionTableHash partitionTableHashA = new PartitionTableHash();
    private final PartitionTableHash partitionTableHashB = new PartitionTableHash();
    private long baseVersion;
    // Adaptive partition-metadata obligations; TableWriter also covers CV changes and active appends.
    // Null outside a consuming writer's lifecycle. Same-size and flag changes still need marking.
    private LongHashSet dirtyPartitions;
    private TableWriter.ExtensionListener extensionListener;
    // Set only for the duration of the load in ofRW(path, true).
    private boolean isTornLiveAreaTolerated;
    private int lastRecordBaseOffset = -1;
    private long lastRecordStructureVersion = -1;
    private long lastSealedPartitionMaxTimestamp = Long.MIN_VALUE;
    private long prevLastSealedPartitionMaxTimestamp = Long.MIN_VALUE;
    private long prevMaxTimestamp;
    private long prevMinTimestamp;
    private long prevPartitionTableVersion = -1;
    private int prevRecordBaseOffset = -2;
    private long prevRecordStructureVersion = -2;
    private long prevTransientRowCount;
    private int readBaseOffset;
    private long readRecordSize;
    private long recordStructureVersion = 0;
    // The commit mode this writer flushes _txn under. Seeded from the instance-global cairo.commit.mode
    // and overridden by TableWriter via setCommitMode() while a table is not yet enrolled in adaptive.
    private int commitMode;
    // The version word of a torn live area that ofRW(path, true) loaded the previous record in place of, or -1
    // when the loaded record is the live one. See rollbackTornLiveArea().
    private long tornLiveVersion = -1;
    private MemoryCMARW txMemBase;
    private int txPartitionCount;
    private int writeAreaSize;
    private int writeBaseOffset;

    public TxWriter(FilesFacade ff, CairoConfiguration configuration) {
        super(ff);
        this.configuration = configuration;
        this.commitMode = configuration.getCommitMode();
    }

    /**
     * Overrides the mode this writer flushes {@code _txn} under. TableWriter uses it to hold a table at
     * SYNC grade until its first save point exists, then to hand it ADAPTIVE.
     */
    public void setCommitMode(int commitMode) {
        this.commitMode = commitMode;
    }

    /**
     * The commit mode for the per-commit {@code _txn} flush. {@link CommitMode#appliesColumnSync} is true
     * only for SYNC and ASYNC. Under ADAPTIVE, {@code _txn} is flushed lazily like the columns: the table
     * files are a rebuildable cache of the durable WAL, and {@link RecoveryCoordinator} restores {@code _txn}
     * and {@code _cv} from the save point ({@code _epoch.manifest.0/1}) and replays the WAL past it. A save
     * point flushes {@code _txn} through {@link #fsync()} whatever the mode.
     */
    private int resolveCommitMode() {
        return commitMode;
    }

    public void append() {
        transientRowCount++;
    }

    public void beginPartitionSizeUpdate() {
        if (maxTimestamp != Long.MIN_VALUE) {
            // Last partition size is usually not stored in attached partitions list
            // but in transientRowCount only.
            // To resolve transientRowCount after out of order partition update
            // let's store it in attached partitions list
            // before out of order partition update happens
            updatePartitionSizeByTimestamp(maxTimestamp, transientRowCount);
        }
    }

    public void bumpColumnStructureVersion(ObjList<? extends SymbolCountProvider> denseSymbolMapWriters) {
        recordStructureVersion++;
        structureVersion = Numbers.encodeLowHighInts(getMetadataVersion(), getColumnStructureVersion() + 1);
        commit(denseSymbolMapWriters);
    }

    public void bumpMetadataAndColumnStructureVersion(ObjList<? extends SymbolCountProvider> denseSymbolMapWriters) {
        recordStructureVersion++;
        structureVersion = Numbers.decodeHighInt(structureVersion) != 0 ? Numbers.encodeLowHighInts(getMetadataVersion() + 1, getColumnStructureVersion() + 1) : structureVersion + 1;
        commit(denseSymbolMapWriters);
    }

    public void bumpMetadataVersion(ObjList<? extends SymbolCountProvider> denseSymbolMapWriters) {
        recordStructureVersion++;
        int colStoreVersion = getColumnStructureVersion();
        if (colStoreVersion == 0) {
            colStoreVersion = NONE_COL_STRUCTURE_VERSION;
        }
        structureVersion = Numbers.encodeLowHighInts(getMetadataVersion() + 1, colStoreVersion);
        commit(denseSymbolMapWriters);
    }

    public void bumpPartitionTableVersion() {
        recordStructureVersion++;
        partitionTableVersion++;
    }

    public void bumpTruncateVersion() {
        truncateVersion++;
    }

    public void cancelRow() {
        boolean allRowsCancelled = transientRowCount <= 1 && fixedRowCount == 0;
        if (transientRowCount == 1 && txPartitionCount > 1) {
            // we have to undo creation of partition
            txPartitionCount--;
            lastSealedPartitionMaxTimestamp = prevLastSealedPartitionMaxTimestamp;
            fixedRowCount -= prevTransientRowCount;
            transientRowCount = prevTransientRowCount + 1; // When row cancel finishes 1 is subtracted. Add 1 to compensate.
            partitionDeltaCount -= getPartitionHasDelta(getPartitionCount() - 1) ? 1 : 0;
            partitionDeltaActiveCount -= isPartitionDeltaActive(getPartitionCount() - 1) ? 1 : 0;
            attachedPartitions.setPos(attachedPartitions.size() - LONGS_PER_TX_ATTACHED_PARTITION);
            prevTransientRowCount = getLong(TX_OFFSET_TRANSIENT_ROW_COUNT_64);
        }

        if (allRowsCancelled) {
            maxTimestamp = Long.MIN_VALUE;
            minTimestamp = Long.MAX_VALUE;
            prevMinTimestamp = minTimestamp;
            prevMaxTimestamp = maxTimestamp;
        } else {
            maxTimestamp = prevMaxTimestamp;
            minTimestamp = prevMinTimestamp;
        }

        recordStructureVersion++;
    }

    public long cancelToMaxTimestamp() {
        return prevMaxTimestamp;
    }

    public long cancelToTransientRowCount() {
        return prevTransientRowCount;
    }

    @Override
    public void clear() {
        dirtyPartitions = null;
        clearData();
        try {
            invalidatePartitionTableHashes();
        } finally {
            tornLiveVersion = -1;
            if (txMemBase != null) {
                // Never trim _txn file to size. Size of the file can only grow up.
                txMemBase.close(false);
            }
            recordStructureVersion = 0L;
            lastRecordStructureVersion = -1L;
            prevRecordStructureVersion = -2L;
            lastRecordBaseOffset = -1;
            prevRecordBaseOffset = -2;
            lastSealedPartitionMaxTimestamp = Long.MIN_VALUE;
            prevLastSealedPartitionMaxTimestamp = Long.MIN_VALUE;
        }
    }

    /**
     * Clears a partition's REMOTE, and its seal stamp when {@code isSealStampCleared}, in place in the
     * current record, with no commit, as {@link #resetLagAppliedRows()} resets the lag. Snapshot restore
     * only, before any writer opens.
     */
    public void clearPartitionStampFlagsUnsafe(int partitionIndex, boolean isSealStampCleared) {
        if (!(isSealStampCleared && isPartitionSealStamped(partitionIndex)) && !isPartitionRemote(partitionIndex)) {
            return;
        }
        final long flags = isSealStampCleared ? PARTITION_SEAL_STAMP_BIT | PARTITION_REMOTE_BIT : PARTITION_REMOTE_BIT;
        final int indexRaw = partitionIndex * LONGS_PER_TX_ATTACHED_PARTITION + PARTITION_VERSION_OFFSET;
        final long oldWord = attachedPartitions.getQuick(indexRaw);
        final long word = oldWord & ~flags;
        final long partitionTableStart = getPartitionTableSizeOffset(symbolColumnCount);
        final long offset = getPartitionTableIndexOffset(partitionTableStart, indexRaw);
        attachedPartitions.setQuick(indexRaw, word);
        txMemBase.putLong(readBaseOffset + offset, word);
        // Unlike the lag and structure resets, this write lands in the body checksum's partition table. The flags
        // sit in the word's high int: fold it into a cached hash of this record, then checksum the record again.
        // A record without a checksum stamp stays without one, so it still loads as a released record.
        final PartitionTableHash partitionTableHash = (baseVersion & 1) == 0 ? partitionTableHashA : partitionTableHashB;
        if (partitionTableHash.isFor(readBaseOffset, readRecordSize, partitionTableStart)) {
            foldPartitionTableInt(
                    partitionTableHash,
                    attachedPartitions.size(),
                    offset - partitionTableStart + Integer.BYTES,
                    (int) (oldWord >>> 32),
                    (int) (word >>> 32)
            );
        }
        if (isLoadedRecordChecksumVerified()) {
            storeBodyChecksum(readBaseOffset, calculateBodyChecksum(readBaseOffset, readRecordSize, partitionTableStart, partitionTableHash));
        }
    }

    /**
     * Clears {@link TxReader#PARTITION_DEDUP_SORTED_BIT} on every partition. The bit claims the order of the table's
     * current dedup keys, so every change of the dedup setting - enabling or disabling dedup, new keys, a dropped key
     * or a key column type change - calls this before the commit that publishes the new setting.
     *
     * @return true when a partition had the bit
     */
    public boolean clearPartitionsDedupSorted() {
        boolean isChanged = false;
        for (int i = 0, n = attachedPartitions.size(); i < n; i += LONGS_PER_TX_ATTACHED_PARTITION) {
            // getPartitionOffset3 folds the legacy all-ones word, which has bit 57 set, to 0.
            final long word = getPartitionOffset3(i);
            if ((word & PARTITION_DEDUP_SORTED_BIT) != 0) {
                attachedPartitions.setQuick(i + PARTITION_VERSION_OFFSET, word & ~PARTITION_DEDUP_SORTED_BIT);
                isChanged = true;
            }
        }
        if (isChanged) {
            recordStructureVersion++;
            // A reader reloads the offset-3 word of the last partition only, unless this version moves.
            partitionTableVersion++;
        }
        return isChanged;
    }

    @Override
    public void close() {
        try {
            clear();
            txMemBase = null;
        } finally {
            super.close();
        }
    }

    @Override
    public void collectValueCount(int symbolIndexInTxWriter, int count) {
        writeTransientSymbolCount(symbolIndexInTxWriter, count);
    }

    public void commit(ObjList<? extends SymbolCountProvider> symbolCountProviders) {
        commit(resolveCommitMode(), symbolCountProviders);
    }

    public void commit(int commitMode, ObjList<? extends SymbolCountProvider> symbolCountProviders) {
        if (prevRecordStructureVersion == recordStructureVersion && prevRecordBaseOffset > 0) {
            // Optimisation for the case where commit appends rows to the last partition only
            // In this case all to be changed is TX_OFFSET_MAX_TIMESTAMP_64 and TX_OFFSET_TRANSIENT_ROW_COUNT_64
            writeBaseOffset = prevRecordBaseOffset;
            putLong(TX_OFFSET_TXN_64, ++txn);
            putLong(TX_OFFSET_SEQ_TXN_64, seqTxn);
            putLong(TX_OFFSET_MAX_TIMESTAMP_64, maxTimestamp);
            putLong(TX_OFFSET_TRANSIENT_ROW_COUNT_64, transientRowCount);
            putLagValues();

            final PartitionTableHash partitionTableHash = partitionTableHashOfNextSlot();
            if (symbolCountProviders.size() > symbolColumnCount) {
                // storeSymbolCounts() runs past the symbol region into the partition table.
                partitionTableHash.invalidate();
            }
            // Store symbol counts. Unfortunately we cannot skip it in here
            storeSymbolCounts(symbolCountProviders);

            // The area's base-header geometry slot still names the txn it was last published under. A reader
            // treats a record whose checksum stamp names it but whose geometry stamp does not as torn, falls
            // back to the previous area and can never acquire this txn, so restamp it for the new txn.
            storeGeometryVersion(writeBaseOffset);
            // Same for the writer stamp, which also makes the area's active-partition stamp count: both still hold
            // what the area was last published with.
            storeWriterStamp(writeBaseOffset);
            storeActivePartitionLastCommit();

            // The fast path keeps the previous record's structure, so the committed size is readRecordSize
            // and the partition table starts at getPartitionTableSizeOffset(symbolColumnCount), the range the
            // reader derives. The checksum goes after the body and before the fence and version bump. Nothing
            // above wrote a partition-table byte unless the slot's cached partition-table hash was dropped, so
            // a valid entry still describes this area.
            storeBodyChecksum(
                    writeBaseOffset,
                    calculateBodyChecksum(writeBaseOffset, readRecordSize, getPartitionTableSizeOffset(symbolColumnCount), partitionTableHash)
            );

            Unsafe.storeFence();
            txMemBase.putLong(TX_BASE_OFFSET_VERSION_64, ++baseVersion);
            committedWriterVersion = TX_WRITER_VERSION_CURRENT;

            super.switchRecord(writeBaseOffset, writeAreaSize); // writeAreaSize should be between records
            readBaseOffset = writeBaseOffset;

            prevTransientRowCount = transientRowCount;
            prevMinTimestamp = minTimestamp;
            prevMaxTimestamp = maxTimestamp;

            prevRecordBaseOffset = lastRecordBaseOffset;
            lastRecordBaseOffset = writeBaseOffset;
            prevPartitionTableVersion = partitionTableVersion;
            if (CommitMode.appliesColumnSync(commitMode)) {
                txMemBase.sync(commitMode == CommitMode.ASYNC);
            }
        } else {
            // Slow path, record structure changed
            commitFullRecord(commitMode, symbolCountProviders);
        }
    }

    /**
     * Commits only a swap of committed entries {@code [lo, committedHi)} for in-memory {@code [lo, lo + count)}; the
     * open transaction's state stays uncommitted. Every other in-memory entry must equal its committed one, as the
     * load keeps it: when a binary that predates the conversion licence published the committed record, the load
     * dropped every licence, and so does the copy, or the swap, which marks its record, would make them hold again.
     */
    public void commitPartitionRange(int commitMode, int lo, int committedHi, int count) {
        final boolean isLicenceStale = committedWriterVersion < TX_WRITER_VERSION_ACTIVE_PARTITION;
        final int symbolCount = txMemBase.getInt(readBaseOffset + TX_OFFSET_MAP_WRITER_COUNT_32);
        final long partitionTableOffset = getPartitionTableSizeOffset(symbolCount);
        final int committedPartitionLongs = txMemBase.getInt(readBaseOffset + partitionTableOffset) / Long.BYTES;
        final int symbolBytes = symbolCount * Long.BYTES;
        final int rawLo = lo * LONGS_PER_TX_ATTACHED_PARTITION;
        final int rawCommittedHi = committedHi * LONGS_PER_TX_ATTACHED_PARTITION;
        final int rawCount = count * LONGS_PER_TX_ATTACHED_PARTITION;
        assert lo <= committedHi && rawCommittedHi <= committedPartitionLongs;
        assert rawLo + rawCount <= attachedPartitions.size();
        final int partitionLongs = committedPartitionLongs - (rawCommittedHi - rawLo) + rawCount;
        final int partitionTableBytes = partitionLongs * Long.BYTES;

        final long committedSeqTxn = getLong(TX_OFFSET_SEQ_TXN_64);
        final int committedLagRowCount = txMemBase.getInt(readBaseOffset + TX_OFFSET_LAG_ROW_COUNT_32);
        final long committedLagMinTimestamp = getLong(TX_OFFSET_LAG_MIN_TIMESTAMP_64);
        final long committedLagMaxTimestamp = getLong(TX_OFFSET_LAG_MAX_TIMESTAMP_64);
        final int committedLagTxnCount = Math.abs(txMemBase.getInt(readBaseOffset + TX_OFFSET_LAG_TXN_COUNT_32));

        final int areaSize = calculateTxRecordSize(symbolBytes, partitionTableBytes);
        final int areaOffset = calculateWriteOffset(areaSize);
        mapWriteArea(areaOffset, areaSize);
        writeAreaSize = areaSize;
        writeBaseOffset = areaOffset;
        // The slot's cached partition-table hash stops describing its area as soon as the body write starts.
        partitionTableHashOfNextSlot().invalidate();
        final long partitionsOffset = getPartitionTableIndexOffset(partitionTableOffset, 0);
        for (long offset = 0; offset < partitionsOffset; offset += Long.BYTES) {
            putLong(offset, txMemBase.getLong(readBaseOffset + offset));
        }
        final boolean stripStaleDedupSorted = committedWriterVersion < TX_WRITER_VERSION_DEDUP_SORT;
        int dst = 0;
        for (int i = 0; i < rawLo; i++) {
            long value = committedPartitionLong(partitionTableOffset, i, isLicenceStale);
            if (stripStaleDedupSorted && (i % LONGS_PER_TX_ATTACHED_PARTITION) == PARTITION_VERSION_OFFSET) {
                value &= ~PARTITION_DEDUP_SORTED_BIT;
            }
            putLong(getPartitionTableIndexOffset(partitionTableOffset, dst++), value);
        }
        for (int i = 0; i < rawCount; i++) {
            putLong(getPartitionTableIndexOffset(partitionTableOffset, dst++), attachedPartitions.getQuick(rawLo + i));
        }
        for (int i = rawCommittedHi; i < committedPartitionLongs; i++) {
            long value = committedPartitionLong(partitionTableOffset, i, isLicenceStale);
            if (stripStaleDedupSorted && (i % LONGS_PER_TX_ATTACHED_PARTITION) == PARTITION_VERSION_OFFSET) {
                value &= ~PARTITION_DEDUP_SORTED_BIT;
            }
            putLong(getPartitionTableIndexOffset(partitionTableOffset, dst++), value);
        }
        assert dst == partitionLongs;
        putInt(partitionTableOffset, partitionTableBytes);
        putLong(TX_OFFSET_TXN_64, ++txn);
        putLong(TX_OFFSET_PARTITION_TABLE_VERSION_64, partitionTableVersion);
        putLong(TX_OFFSET_COLUMN_VERSION_64, columnVersion);
        putInt(TX_OFFSET_GEOMETRY_VERSION_32, geometryVersion);
        putInt(
                TX_OFFSET_CHECKSUM_32,
                calculateTxnLagChecksum(txn, committedSeqTxn, committedLagRowCount, committedLagMinTimestamp, committedLagMaxTimestamp, committedLagTxnCount)
        );
        finishABHeader(writeBaseOffset, symbolBytes, partitionTableBytes, commitMode);

        // Keep the next commit off the in-place fast path: the record before last holds the old entries.
        prevRecordStructureVersion = -2L;
        lastRecordStructureVersion = -1L;
        prevRecordBaseOffset = lastRecordBaseOffset;
        lastRecordBaseOffset = writeBaseOffset;
        prevPartitionTableVersion = partitionTableVersion;
    }

    /**
     * Makes the {@code _txn} file durable whatever the commit mode: msync(MS_SYNC) of the mapping, then an
     * fsync of the fd. A save point ({@link TableWriter#fsyncMaterializedState()}) calls it after the column
     * data and {@code _cv} are durable, so the pointer never lands before the data. Under NOSYNC and ADAPTIVE
     * the last {@link #commit(io.questdb.std.ObjList)} did not sync, so both calls are needed.
     */
    public void fsync() {
        txMemBase.sync(false);
        ff.fsync(txMemBase.getFd());
    }

    public long getCommittedSeqTxn() {
        return getLong(TX_OFFSET_SEQ_TXN_64);
    }

    public long getCommittedTxn() {
        return getLong(TX_OFFSET_TXN_64);
    }

    /**
     * The fd of the backing {@code _txn} file, or {@code -1} if it is not mapped. The file lives in the table
     * directory and stays mapped for the writer's lifetime, so a save point
     * ({@code TableWriter.fsyncMaterializedState()}) uses this fd for its filesystem-wide {@code syncfs},
     * which must not be skipped when every column fd is closed.
     */
    public long getFd() {
        return txMemBase != null ? txMemBase.getFd() : -1;
    }

    public void finishPartitionSizeUpdate(long minTimestamp, long maxTimestamp) {
        this.minTimestamp = minTimestamp;
        this.maxTimestamp = maxTimestamp;
        finishPartitionSizeUpdate();
    }

    public void finishPartitionSizeUpdate() {
        recordStructureVersion++;
        int numPartitions = getPartitionCount();
        transientRowCount = numPartitions > 0 ? getPartitionSize(numPartitions - 1) : 0L;
        fixedRowCount = 0L;
        txPartitionCount = getPartitionCount();
        for (int i = 0, hi = txPartitionCount - 1; i < hi; i++) {
            fixedRowCount += getPartitionSize(i);
        }
    }

    public int getAppendedPartitionCount() {
        return txPartitionCount;
    }

    /**
     * Partitions in the committed record; an open transaction may hold more in memory.
     */
    public int getCommittedPartitionCount() {
        final int symbolCount = txMemBase.getInt(readBaseOffset + TX_OFFSET_MAP_WRITER_COUNT_32);
        final int partitionTableBytes = txMemBase.getInt(readBaseOffset + getPartitionTableSizeOffset(symbolCount));
        return partitionTableBytes / (LONGS_PER_TX_ATTACHED_PARTITION * Long.BYTES);
    }

    public long getLastTxSize() {
        return txPartitionCount == 1 ? transientRowCount - prevTransientRowCount : transientRowCount;
    }

    /**
     * The version word of the torn live area that {@link #ofRW(LPSZ, boolean)} loaded the previous record in
     * place of, or -1 when the loaded record is the live one.
     */
    public long getTornLiveVersion() {
        return tornLiveVersion;
    }

    /**
     * True while this writer holds the previous record in place of a torn live area. Only
     * {@link #rollbackTornLiveArea()} or closing the writer may follow: a commit would publish over a header
     * that still selects the torn area.
     */
    public boolean hasTornLiveArea() {
        return tornLiveVersion != -1;
    }

    public boolean inTransaction() {
        return txPartitionCount > 1 || transientRowCount != prevTransientRowCount || prevPartitionTableVersion != partitionTableVersion;
    }

    public boolean incrementPartitionSquashCounter(int partitionIndex) {
        final int partitionRawIndex = partitionIndex * LONGS_PER_TX_ATTACHED_PARTITION;
        int partitionSquashCounter = getPartitionSquashCountByRawIndex(partitionRawIndex);
        if (partitionSquashCounter == PARTITION_SQUASH_COUNTER_MAX) {
            // This means 16bit unsigned value is overflown.
            // Return false so that the caller can fall back to an alternative way to track squashes.
            return false;
        }
        setPartitionSquashCounterByRawIndex(partitionRawIndex, (short) (partitionSquashCounter + 1));
        // Bump versions to make sure that incremental txn update will save the change
        // and incremental txn read will read it
        recordStructureVersion++;
        partitionTableVersion++;
        return true;
    }

    public void initLastPartition(long timestamp) {
        txPartitionCount = 1;
        updateAttachedPartitionSizeByTimestamp(timestamp, 0L, txn - 1);
    }

    public void insertPartition(int index, long partitionTimestamp, long size, long nameTxn) {
        insertPartitionSizeByTimestamp(index * LONGS_PER_TX_ATTACHED_PARTITION, partitionTimestamp, size, nameTxn);
    }

    public boolean isInsideExistingPartition(long timestamp) {
        int index = attachedPartitions.binarySearchBlock(LONGS_PER_TX_ATTACHED_PARTITION_MSB, timestamp, Vect.BIN_SEARCH_SCAN_UP);
        if (index > -1 && index < attachedPartitions.size()) {
            return true;
        }

        int prevPartition = (-index - 1) - LONGS_PER_TX_ATTACHED_PARTITION;
        if (prevPartition > -1) {
            long prevPartitionTs = attachedPartitions.getQuick(prevPartition + PARTITION_TS_OFFSET);
            return getPartitionFloor(prevPartitionTs) == getPartitionFloor(timestamp);
        }
        return false;
    }

    /**
     * Whether the committed record holds this partition's in-memory entry unchanged.
     */
    public boolean isPartitionEntryCommitted(int partitionIndex) {
        if (partitionIndex < 0 || partitionIndex >= getCommittedPartitionCount()) {
            return false;
        }
        final int symbolCount = txMemBase.getInt(readBaseOffset + TX_OFFSET_MAP_WRITER_COUNT_32);
        final long partitionTableOffset = getPartitionTableSizeOffset(symbolCount);
        final int rawIndex = partitionIndex * LONGS_PER_TX_ATTACHED_PARTITION;
        for (int i = 0; i < LONGS_PER_TX_ATTACHED_PARTITION; i++) {
            final long committed = txMemBase.getLong(readBaseOffset + getPartitionTableIndexOffset(partitionTableOffset, rawIndex + i));
            if (committed != attachedPartitions.getQuick(rawIndex + i)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the open transaction changed the partition table in a way only a whole commit can publish.
     */
    public boolean isPartitionTableChanged() {
        return prevPartitionTableVersion != partitionTableVersion;
    }

    /**
     * Loads the previous record in place of the live one, as {@link #ofRW(LPSZ, boolean)} does for a torn live
     * area, and reports the live version through {@link #getTornLiveVersion()}. For a live record that is
     * intact but names a column version {@code _cv} cannot serve: a crash made that commit's {@code _txn} write
     * durable and lost part of the rest, so the commit is not durable as a whole. The same contract then
     * applies: only {@link #rollbackTornLiveArea()} or closing the writer may follow. Returns false, with the
     * live record loaded again, when the previous record does not verify against a checksum stamp that names it.
     */
    public boolean loadPreviousRecord() {
        assert tornLiveVersion == -1;
        final long liveVersion = getVersion();
        invalidatePartitionTableHashes();
        if (unsafeLoadPreviousArea() && isLoadedRecordChecksumVerified() && getVersion() == liveVersion - 1) {
            tornLiveVersion = liveVersion;
            return onRecordLoaded();
        }
        if (!unsafeLoadAll() || getVersion() != liveVersion) {
            throw CairoException.critical(0)
                    .put("_txn did not load the live transaction again [txn=").put(liveVersion).put(']');
        }
        return false;
    }

    /**
     * Maps the area that {@link #truncate(long, ObjList)} writes its record to: growing _txn is the step of the
     * truncate that can fail. A caller that removes data before it truncates _txn calls this first, so that a _txn
     * that cannot grow fails the caller before it removed anything. Nothing may commit _txn in between: the area
     * depends on the live record.
     */
    public void mapTruncatedRecordArea() {
        final int areaSize = calculateTruncatedRecordSize();
        mapWriteArea(calculateWriteOffset(areaSize), areaSize);
    }

    @Override
    public TxWriter ofRO(@Transient LPSZ path, int timestampType, int partitionBy) {
        throw new IllegalStateException();
    }

    public TxWriter ofRW(@Transient LPSZ path) {
        return ofRW(path, false);
    }

    /**
     * Opens {@code _txn} for writing. By default a torn live A/B area fails the open. With
     * {@code isTornLiveAreaTolerated} the open loads the previous record instead, provided it verifies against
     * a checksum stamp that names it, and reports the torn version through {@link #getTornLiveVersion()}. The
     * caller must then check the table's other files against that record and either publish it with
     * {@link #rollbackTornLiveArea()} or close the writer; nothing may commit in between.
     */
    public TxWriter ofRW(@Transient LPSZ path, boolean isTornLiveAreaTolerated) {
        clear();
        openTxnFile(ff, path);
        try {
            super.initRO(txMemBase);
            this.isTornLiveAreaTolerated = isTornLiveAreaTolerated;
            try {
                unsafeLoadAll();
            } finally {
                this.isTornLiveAreaTolerated = false;
            }
        } catch (Throwable e) {
            if (txMemBase != null) {
                // Do not truncate in case the file cannot be read
                txMemBase.close(false);
                txMemBase = null;
            }
            super.close();
            throw e;
        }
        return this;
    }

    public TxWriter ofRW(@Transient LPSZ path, int timestampType, int partitionBy) {
        TxWriter t = ofRW(path);
        t.initPartitionBy(timestampType, partitionBy);
        return t;
    }

    public void removeAllPartitions() {
        maxTimestamp = Long.MIN_VALUE;
        minTimestamp = Long.MAX_VALUE;
        lastSealedPartitionMaxTimestamp = Long.MIN_VALUE;
        prevLastSealedPartitionMaxTimestamp = Long.MIN_VALUE;
        prevTransientRowCount = 0;
        transientRowCount = 0;
        fixedRowCount = 0;
        attachedPartitions.clear();
        partitionDeltaCount = 0;
        partitionDeltaActiveCount = 0;
        recordStructureVersion++;
        truncateVersion++;
        partitionTableVersion++;
        dataVersion++;
    }

    public int removeAttachedPartitions(long timestamp) {
        recordStructureVersion++;
        final long partitionTimestampLo = getPartitionTimestampByTimestamp(timestamp);
        int indexRaw = findAttachedPartitionRawIndexByLoTimestamp(partitionTimestampLo);
        if (indexRaw > -1) {
            final int size = attachedPartitions.size();
            final int lim = size - LONGS_PER_TX_ATTACHED_PARTITION;
            partitionDeltaCount -= getPartitionHasDeltaByRawIndex(indexRaw) ? 1 : 0;
            partitionDeltaActiveCount -= isPartitionDeltaActiveByRawIndex(indexRaw) ? 1 : 0;
            if (indexRaw < lim) {
                attachedPartitions.arrayCopy(indexRaw + LONGS_PER_TX_ATTACHED_PARTITION, indexRaw, lim - indexRaw);
            }
            attachedPartitions.setPos(lim);
            partitionTableVersion++;
            return indexRaw / LONGS_PER_TX_ATTACHED_PARTITION;
        } else {
            assert false;
            return -1;
        }
    }

    /**
     * Removes all attached partitions whose timestamps appear in {@code sortedUniqueTimestamps} in
     * a single O(P) compaction pass. Every timestamp in {@code sortedUniqueTimestamps} must be
     * strictly ascending and currently attached.
     */
    public void removeAttachedPartitions(LongList sortedUniqueTimestamps) {
        final int dropCount = sortedUniqueTimestamps.size();
        if (dropCount == 0) {
            return;
        }
        recordStructureVersion++;
        final int size = attachedPartitions.size();
        int writePos = 0;
        int dropIdx = 0;
        long dropTs = sortedUniqueTimestamps.getQuick(0);
        for (int readPos = 0; readPos < size; readPos += LONGS_PER_TX_ATTACHED_PARTITION) {
            final long partTs = attachedPartitions.getQuick(readPos + PARTITION_TS_OFFSET);
            if (partTs == dropTs) {
                partitionDeltaCount -= getPartitionHasDeltaByRawIndex(readPos) ? 1 : 0;
                partitionDeltaActiveCount -= isPartitionDeltaActiveByRawIndex(readPos) ? 1 : 0;
                if (++dropIdx == dropCount) {
                    final int nextReadPos = readPos + LONGS_PER_TX_ATTACHED_PARTITION;
                    if (nextReadPos < size) {
                        attachedPartitions.arrayCopy(nextReadPos, writePos, size - nextReadPos);
                        writePos += size - nextReadPos;
                    }
                    attachedPartitions.setPos(writePos);
                    partitionTableVersion++;
                    return;
                }
                dropTs = sortedUniqueTimestamps.getQuick(dropIdx);
                continue;
            }
            if (writePos != readPos) {
                for (int k = 0; k < LONGS_PER_TX_ATTACHED_PARTITION; k++) {
                    attachedPartitions.setQuick(writePos + k, attachedPartitions.getQuick(readPos + k));
                }
            }
            writePos += LONGS_PER_TX_ATTACHED_PARTITION;
        }
        assert dropIdx == dropCount;
        attachedPartitions.setPos(writePos);
        partitionTableVersion++;
    }

    public void reset(
            long fixedRowCount,
            long transientRowCount,
            long maxTimestamp,
            ObjList<? extends SymbolCountProvider> symbolCountProviders
    ) {
        recordStructureVersion++;
        // Keeps the active-partition stamp: the table keeps rows, and an unset stamp reads as a table no commit of this
        // release has touched. The caller restarts the window if the reset changes the live range.
        this.fixedRowCount = fixedRowCount;
        this.maxTimestamp = maxTimestamp;
        this.transientRowCount = transientRowCount;
        commit(symbolCountProviders);
    }

    public void resetLagAppliedRows() {
        txMemBase.putInt(readBaseOffset + TX_OFFSET_LAG_TXN_COUNT_32, 0);
        txMemBase.putInt(readBaseOffset + TX_OFFSET_LAG_ROW_COUNT_32, 0);
        txMemBase.putLong(readBaseOffset + TX_OFFSET_LAG_MIN_TIMESTAMP_64, Long.MAX_VALUE);
        txMemBase.putLong(readBaseOffset + TX_OFFSET_LAG_MAX_TIMESTAMP_64, Long.MIN_VALUE);
        txMemBase.putInt(readBaseOffset + TX_OFFSET_CHECKSUM_32, calculateTxnLagChecksum(txn, 0, 0, Long.MAX_VALUE, Long.MIN_VALUE, 0));
        // The fields above lie in [80,116), outside the body checksum, so this in-place write keeps it valid.
    }

    public void resetLagValuesUnsafe() {
        txMemBase.putLong(readBaseOffset + TX_OFFSET_SEQ_TXN_64, 0);
        txMemBase.putInt(readBaseOffset + TX_OFFSET_CHECKSUM_32, 0);
        resetLagAppliedRows();
    }

    public void resetStructureVersionUnsafe() {
        txMemBase.putLong(readBaseOffset + TX_OFFSET_STRUCT_VERSION_64, 0);
        // The body checksum leaves the structure version out, so this in-place reset keeps it valid.
    }

    public void resetTimestamp() {
        recordStructureVersion++;
        lastSealedPartitionMaxTimestamp = Long.MIN_VALUE;
        prevLastSealedPartitionMaxTimestamp = Long.MIN_VALUE;
        prevMaxTimestamp = Long.MIN_VALUE;
        prevMinTimestamp = Long.MAX_VALUE;
        maxTimestamp = prevMaxTimestamp;
        minTimestamp = prevMinTimestamp;
    }

    /**
     * Makes the {@code _txn} this writer reads durable, also when a failed writeback left its pages clean in the
     * page cache with content the device never got: a sync skips clean pages, so the bytes are written over
     * themselves first. They are written from a copy: on macOS a write whose source is a mapping of the file it
     * writes never returns.
     */
    public void rewriteAndFsync() {
        final long fd = txMemBase.getFd();
        final long size = txMemBase.size();
        final long copy = Unsafe.malloc(size, MemoryTag.NATIVE_TABLE_WRITER);
        try {
            Vect.memcpy(copy, txMemBase.addressOf(0), size);
            if (ff.write(fd, copy, size, 0) != size) {
                throw CairoException.critical(ff.errno()).put("could not rewrite _txn [fd=").put(fd).put(", size=").put(size).put(']');
            }
        } finally {
            Unsafe.free(copy, size, MemoryTag.NATIVE_TABLE_WRITER);
        }
        ff.fsync(fd);
    }

    /**
     * Publishes the previous record that {@link #ofRW(LPSZ, boolean)} loaded in place of a torn live area, and
     * makes it durable whatever the commit mode.
     * <p>
     * A commit writes only its own A/B slot and that slot's geometry before it bumps the version word, so the
     * torn commit left the previous record's slot and geometry as their own commit wrote them, and the load
     * verified both. Moving the version word back one therefore selects that record again: the file reads
     * exactly as it does after a crash that loses every {@code _txn} write of the torn commit, the ordinary
     * outcome of a power loss under NOSYNC. The next commit takes the torn slot, as it would have then.
     * <p>
     * Only the 8-byte version word changes, and the previous record's slot stays untouched until the next
     * commit. A crash before the word is durable finds the same torn area and intact previous record, so the
     * rollback simply repeats.
     */
    public void rollbackTornLiveArea() {
        final long previousVersion = getVersion();
        assert tornLiveVersion == previousVersion + 1;
        txMemBase.putLong(TX_BASE_OFFSET_VERSION_64, previousVersion);
        fsync();
        // Reload through the ordinary path, which must select and verify the record just published.
        if (!unsafeLoadAll() || getVersion() != previousVersion) {
            throw CairoException.critical(0)
                    .put("_txn did not load the previous transaction after rolling back to it [txn=")
                    .put(previousVersion).put(']');
        }
    }

    /**
     * Raises the active-partition stamp to {@code commitMicros}, at the whole-second resolution the base header
     * persists it in (see {@link TableUtils#activePartitionLastCommitMicrosToSeconds(long)}), so this writer holds
     * exactly the value a reader loads from the commit.
     */
    public void setActivePartitionLastCommitMicros(long commitMicros) {
        // The stamp holds whole seconds, so a commit no later than it leaves it as it is: skip the conversions, which
        // every commit within the same second would otherwise pay.
        if (commitMicros > activePartitionLastCommitMicros) {
            final int seconds = activePartitionLastCommitMicrosToSeconds(commitMicros);
            final long roundedMicros = activePartitionLastCommitSecondsToMicros(seconds);
            if (roundedMicros > activePartitionLastCommitMicros) {
                activePartitionLastCommitMicros = roundedMicros;
                activePartitionLastCommitSeconds = seconds;
            }
        }
    }

    public void setColumnVersion(long newVersion) {
        if (columnVersion != newVersion) {
            recordStructureVersion++;
            columnVersion = newVersion;
        }
    }

    /**
     * Partition metadata changed since the last successful epoch, or null when tracking is disabled.
     */
    public @Nullable LongHashSet getDirtyPartitions() {
        return dirtyPartitions;
    }

    /**
     * Drops the accumulated write set. A save point calls this only after its flush succeeded, so a failed
     * save point retries with the same set.
     */
    public void clearDirtyPartitions() {
        if (dirtyPartitions != null) {
            dirtyPartitions.clear();
        }
    }

    public void setDirtyPartitionTracking(boolean isEnabled) {
        if (!isEnabled) {
            dirtyPartitions = null;
        } else if (dirtyPartitions == null) {
            dirtyPartitions = new LongHashSet();
        }
    }

    public void setExtensionListener(TableWriter.ExtensionListener extensionListener) {
        this.extensionListener = extensionListener;
    }

    public void setLagMaxTimestamp(long timestamp) {
        lagMaxTimestamp = timestamp;
    }

    public void setLagMinTimestamp(long timestamp) {
        lagMinTimestamp = timestamp;
    }

    public void setLagOrdered(boolean ordered) {
        lagOrdered = ordered;
    }

    public void setLagRowCount(int rowCount) {
        lagRowCount = rowCount;
    }

    public void setLagTxnCount(int txnCount) {
        lagTxnCount = txnCount;
    }

    public void setMaxTimestamp(long timestamp) {
        this.maxTimestamp = timestamp;
    }

    public void setMinTimestamp(long timestamp) {
        recordStructureVersion++;
        minTimestamp = timestamp;
        if (prevMinTimestamp == Long.MAX_VALUE) {
            prevMinTimestamp = minTimestamp;
        }
    }

    /**
     * Marks the partition's current rows as licensed for TO PARQUET, or clears the mark, preserving the rest of the
     * offset-3 word. The next write of the rows clears it too, see {@link TxReader#PARTITION_CONVERSION_LICENCE_BIT}.
     */
    public void setPartitionConversionLicensed(int partitionIndex, boolean isLicensed) {
        final int indexRaw = partitionIndex * LONGS_PER_TX_ATTACHED_PARTITION;
        final long word = getPartitionOffset3(indexRaw);
        final long updated = isLicensed
                ? word | PARTITION_CONVERSION_LICENCE_BIT
                : word & ~PARTITION_CONVERSION_LICENCE_BIT;
        if (updated != word) {
            markPartitionDirtyByRawIndex(indexRaw);
            attachedPartitions.setQuick(indexRaw + PARTITION_VERSION_OFFSET, updated);
            // The commit's fast path rewrites no partition entry, and a reader reloads the entries of all but the
            // newest partition only when the partition table version moves, so the flag alone has to bump both.
            bumpPartitionTableVersion();
        }
    }

    /**
     * Sets or clears {@link TxReader#PARTITION_DEDUP_SORTED_BIT} of a plain native partition. A seqTxn stamp clears
     * the bit, so a write that keeps the dedup key order sets it after its stamp. No-op when the partition is absent.
     */
    public void setPartitionDedupSorted(long timestamp, boolean isDedupSorted) {
        setPartitionDedupSortedByRawIndex(findAttachedPartitionRawIndexByLoTimestamp(timestamp), isDedupSorted);
    }

    public void setPartitionDedupSortedByRawIndex(int indexRaw, boolean isDedupSorted) {
        if (indexRaw < 0) {
            return;
        }
        final long word = getPartitionOffset3(indexRaw);
        // Parquet and composite partitions carry the claim elsewhere, the bit stays clear on them.
        final boolean isSet = isDedupSorted
                && !isPartitionParquetByRawIndex(indexRaw)
                && (word & PARTITION_COMPOSITE_FLAG) == 0;
        final long updated = isSet ? word | PARTITION_DEDUP_SORTED_BIT : word & ~PARTITION_DEDUP_SORTED_BIT;
        if (updated != word) {
            attachedPartitions.setQuick(indexRaw + PARTITION_VERSION_OFFSET, updated);
            recordStructureVersion++;
            if (indexRaw + LONGS_PER_TX_ATTACHED_PARTITION < attachedPartitions.size()) {
                // A reader reloads the offset-3 word of the last partition only, unless this version moves.
                partitionTableVersion++;
            }
        }
    }

    /**
     * Sets the delta-write bit, preserving REMOTE, VALID and the offset-3 value. Set-only: the bit
     * is the replicated delta-mode gate and is never cleared in place -- DROP PARTITION removes the
     * whole record.
     */
    public void setPartitionDeltaActiveByRawIndex(int indexRaw) {
        if (indexRaw < 0) {
            throw CairoException.nonCritical().put("bad partition index -1");
        }
        if (!isPartitionDeltaActiveByRawIndex(indexRaw)) {
            partitionDeltaActiveCount++;
        }
        attachedPartitions.setQuick(indexRaw + PARTITION_VERSION_OFFSET, getPartitionOffset3(indexRaw) | PARTITION_DELTA_WRITE_BIT);
    }

    public void setPartitionDeltaActiveByTimestamp(long timestamp) {
        setPartitionDeltaActiveByRawIndex(findAttachedPartitionRawIndex(timestamp));
    }

    public void setPartitionHasDelta(int partitionIndex, boolean hasDelta) {
        setPartitionHasDeltaByRawIndex(partitionIndex * LONGS_PER_TX_ATTACHED_PARTITION, hasDelta);
    }

    public void setPartitionHasDeltaByRawIndex(int indexRaw, boolean hasDelta) {
        if (indexRaw < 0) {
            throw CairoException.nonCritical().put("bad partition index -1");
        }
        final int offset = indexRaw + PARTITION_VERSION_OFFSET;
        final long raw = attachedPartitions.getQuick(offset);
        if (raw == -1L) {
            // The legacy cleared word carries no flag bits.
            throw CairoException.nonCritical().put("cannot set HAS_DELTA on partition with a cleared offset-3 word");
        }
        // Keyed on delta mode, not base format: a delta-active base may be native (offset-3
        // holds its seqTxn word) or parquet. A partition outside delta mode has no business
        // setting the catalog bit.
        if (hasDelta && (raw & PARTITION_DELTA_WRITE_BIT) == 0) {
            throw CairoException.nonCritical().put("cannot set HAS_DELTA on partition without delta-write mode");
        }
        if (getPartitionHasDeltaByRawIndex(indexRaw) != hasDelta) {
            partitionDeltaCount += hasDelta ? 1 : -1;
        }
        attachedPartitions.setQuick(offset, hasDelta ? raw | PARTITION_HAS_DELTA_BIT : raw & ~PARTITION_HAS_DELTA_BIT);
    }

    /**
     * Publishes a partition's geometry pointer into its {@code _txn} record - the offset-3 word, whose VALUE field a
     * composite NATIVE partition spends on the pointer instead of on a seqTxn stamp.
     */
    public void setPartitionGeometryRef(long timestamp, long geometryRef) {
        final int indexRaw = findAttachedPartitionRawIndexByLoTimestamp(timestamp);
        if (indexRaw > -1) {
            assert !isPartitionParquetByRawIndex(indexRaw) : "slot 3 of a parquet partition is its file size";
            assert (geometryRef & PARTITION_VERSION_FLAGS_MASK & ~PARTITION_COMPOSITE_FLAG) == 0
                    : "a geometry ref must not carry foreign flag bits";
            // A composite partition takes its writes as geometry, not as seqTxn stamps.
            revokePartitionConversionLicenceByRawIndex(indexRaw);
            final long oldOffset3 = getPartitionOffset3(indexRaw);
            long flags = oldOffset3 & PARTITION_VERSION_FLAGS_MASK
                    & ~(PARTITION_COMPOSITE_FLAG | PARTITION_SEQ_TXN_VALID_BIT);
            if ((geometryRef & PARTITION_COMPOSITE_FLAG) != 0) {
                // A composite partition carries the dedup sort claim per piece, in its geometry record.
                flags &= ~PARTITION_DEDUP_SORTED_BIT;
            }
            if ((geometryRef & PARTITION_COMPOSITE_FLAG) != 0
                    && ((oldOffset3 & PARTITION_COMPOSITE_FLAG) == 0
                    || TxReader.geometryGeneration(oldOffset3) != TxReader.geometryGeneration(geometryRef))) {
                // Wrap within [0, Integer.MAX_VALUE] instead of overflowing: a reader takes a negative geometry
                // version for a torn record, and a version loaded from a released record can start anywhere in
                // that range. The value must still change, or PartitionGeometry keeps a superseded resolution.
                geometryVersion = (geometryVersion + 1) & Integer.MAX_VALUE;
            }
            attachedPartitions.setQuick(indexRaw + PARTITION_VERSION_OFFSET, flags | geometryRef);
            recordStructureVersion++;
            partitionTableVersion++;
        }
    }

    public void setPartitionNative(long timestamp, long seqTxn) {
        setPartitionFormat(timestamp, false, seqTxn);
    }

    public void setPartitionParquet(long timestamp, long fileLength) {
        setPartitionFormat(timestamp, true, fileLength);
    }

    public void setPartitionParquetFileSize(int partitionIndex, long size) {
        setPartitionParquetFileSizeByRawIndex(partitionIndex * LONGS_PER_TX_ATTACHED_PARTITION, size);
    }

    public void setPartitionParquetFileSizeByRawIndex(int indexRaw, long size) {
        markPartitionDirtyByRawIndex(indexRaw);
        if (indexRaw < 0) {
            throw CairoException.nonCritical().put("bad partition index -1");
        }
        revokePartitionConversionLicenceByRawIndex(indexRaw);
        long flags = getPartitionOffset3(indexRaw) & PARTITION_VERSION_FLAGS_MASK & ~PARTITION_REMOTE_BIT;
        attachedPartitions.setQuick(indexRaw + PARTITION_VERSION_OFFSET, (size & PARTITION_VERSION_VALUE_MASK) | flags);
    }

    public void setPartitionParquetGenerated(int partitionIndex, boolean parquetGenerated) {
        int indexRaw = partitionIndex * LONGS_PER_TX_ATTACHED_PARTITION;
        setPartitionParquetGeneratedByRawIndex(indexRaw, parquetGenerated);
    }

    public void setPartitionParquetGenerated(long timestamp, boolean parquetGenerated) {
        setPartitionParquetGeneratedByRawIndex(findAttachedPartitionRawIndex(timestamp), parquetGenerated);
    }

    public void setPartitionParquetGeneratedByRawIndex(int indexRaw, boolean parquetGenerated) {
        markPartitionDirtyByRawIndex(indexRaw);
        if (indexRaw < 0) {
            throw CairoException.nonCritical().put("bad partition index -1");
        }
        // Symmetric with setPartitionGeometryRef's !parquet assert. isPartitionCompositeByRawIndex reads false
        // as soon as this bit is set, while the geometry pointer stays in offset 3 untouched: the partition would
        // resolve as a flat [0, liveRows) range over a multi-piece layout - wrong rows, no error - and the next
        // setPartitionSeqTxnByRawIndex would no longer take its composite early-out and would overwrite the
        // pointer. Fold the partition to the ordinary shape before generating a parquet copy for it.
        assert !parquetGenerated || !isPartitionCompositeByRawIndex(indexRaw)
                : "parquet_generated would mask a composite partition's geometry pointer";
        int offset = indexRaw + PARTITION_MASKED_SIZE_OFFSET;
        long maskedSize = attachedPartitions.getQuick(offset);
        attachedPartitions.setQuick(offset, updatePartitionHasParquetGenerated(maskedSize, parquetGenerated));
    }

    public void setPartitionReadOnly(int partitionIndex, boolean isReadOnly) {
        setPartitionReadOnlyByRawIndex(partitionIndex * LONGS_PER_TX_ATTACHED_PARTITION, isReadOnly);
    }

    public void setPartitionReadOnlyByRawIndex(int indexRaw, boolean isReadOnly) {
        markPartitionDirtyByRawIndex(indexRaw);
        if (indexRaw < 0) {
            throw CairoException.nonCritical().put("bad partition index -1");
        }
        int offset = indexRaw + PARTITION_MASKED_SIZE_OFFSET;
        long maskedSize = attachedPartitions.getQuick(offset);
        attachedPartitions.setQuick(offset, updatePartitionIsReadOnly(maskedSize, isReadOnly));
    }

    public void setPartitionReadOnlyByTimestamp(long timestamp, boolean isReadOnly) {
        setPartitionReadOnlyByRawIndex(findAttachedPartitionRawIndex(timestamp), isReadOnly);
    }

    public void setPartitionRemote(int partitionIndex, boolean isRemote) {
        setPartitionRemoteByRawIndex(partitionIndex * LONGS_PER_TX_ATTACHED_PARTITION, isRemote);
    }

    public void setPartitionRemoteByRawIndex(int indexRaw, boolean isRemote) {
        markPartitionDirtyByRawIndex(indexRaw);
        if (indexRaw < 0) {
            throw CairoException.nonCritical().put("bad partition index -1");
        }
        // A composite partition spends the offset-3 value field on its geometry pointer, so it carries no version
        // for REMOTE to sit on top of (setPartitionSeqTxnByRawIndex skips it), and nothing can clear the bit again
        // while the partition stays composite - setPartitionGeometryRef preserves the flag bits. UPLOADED would
        // then outlive the bytes it claims are in the bucket. Clearing is always allowed.
        assert !isRemote || !isPartitionCompositeByRawIndex(indexRaw)
                : "UPLOADED cannot be set on a composite partition, which records no version";
        final long word = getPartitionOffset3(indexRaw);
        final long updated = isRemote
                ? word | PARTITION_REMOTE_BIT
                : word & ~PARTITION_REMOTE_BIT;
        attachedPartitions.setQuick(indexRaw + PARTITION_VERSION_OFFSET, updated);
    }

    public void setPartitionRemoteByTimestamp(long timestamp, boolean isRemote) {
        setPartitionRemoteByRawIndex(findAttachedPartitionRawIndex(timestamp), isRemote);
    }

    /**
     * Marks the partition's current stamp as one a PARTITION_SEAL wrote, or clears the mark. The
     * next seqTxn stamp or flip to native clears it too.
     */
    public void setPartitionSealStamped(int partitionIndex, boolean isSealStamped) {
        final int indexRaw = partitionIndex * LONGS_PER_TX_ATTACHED_PARTITION;
        assert !isSealStamped || !isPartitionCompositeByRawIndex(indexRaw) : "a composite partition records no stamp";
        final long word = getPartitionOffset3(indexRaw);
        attachedPartitions.setQuick(
                indexRaw + PARTITION_VERSION_OFFSET,
                isSealStamped ? word | PARTITION_SEAL_STAMP_BIT : word & ~PARTITION_SEAL_STAMP_BIT
        );
    }

    public boolean setPartitionSeqTxn(int partitionIndex, long seqTxn) {
        return setPartitionSeqTxnByRawIndex(partitionIndex * LONGS_PER_TX_ATTACHED_PARTITION, seqTxn);
    }

    /**
     * Stamps a native partition's last-modifying seqTxn into the offset-3 word, preserving
     * reserved flag bits. Clears REMOTE, the seal stamp, parquet_generated and the dedup sort bit: the
     * stamp records a data change, so no remote or generated copy matches the bytes anymore, and the
     * rows are not known to be in dedup key order. A positive stamp
     * carries {@link TxReader#PARTITION_SEQ_TXN_VALID_BIT}, marking the word a trusted seqTxn
     * (untrusted legacy words read as -1). The non-WAL path stamps 0, the cleared word, which
     * reads back as the -1 "no version" sentinel.
     *
     * @return false when the partition is composite and the stamp was skipped, so a caller whose next step assumes
     * a recorded version (setting UPLOADED, say) can tell instead of committing over a word with none
     */
    public boolean setPartitionSeqTxnByRawIndex(int indexRaw, long seqTxn) {
        markPartitionDirtyByRawIndex(indexRaw);
        // A stamp records a change of the rows, composite ones included, so no licence of the old rows stands.
        revokePartitionConversionLicenceByRawIndex(indexRaw);
        if (isPartitionCompositeByRawIndex(indexRaw)) {
            // A composite partition spends the offset-3 value field on its geometry pointer, so there is nowhere here
            // to put a stamp; its seqTxn goes into the _geometry record instead.
            return false;
        }
        setPartitionParquetGeneratedByRawIndex(indexRaw, false);
        // The stamp records a data change, and nothing here knows the change kept the dedup key order: the
        // writes that do set PARTITION_DEDUP_SORTED_BIT again after the stamp.
        long flags = getPartitionOffset3(indexRaw) & PARTITION_VERSION_FLAGS_MASK
                & ~(PARTITION_REMOTE_BIT | PARTITION_SEQ_TXN_VALID_BIT | PARTITION_SEAL_STAMP_BIT | PARTITION_DEDUP_SORTED_BIT);
        final long valid = seqTxn > 0 ? PARTITION_SEQ_TXN_VALID_BIT : 0L;
        attachedPartitions.setQuick(indexRaw + PARTITION_VERSION_OFFSET, (seqTxn & PARTITION_VERSION_VALUE_MASK) | flags | valid);
        return true;
    }

    /**
     * Stamps a seqTxn that records no change of the partition's rows - a seal, a base watermark, an upload - so the
     * dedup sort bit, which a stamp clears, stays as it was.
     *
     * @return false when the partition is composite and the stamp was skipped, as {@link #setPartitionSeqTxn}
     */
    public boolean setPartitionSeqTxnOfSameRows(int partitionIndex, long seqTxn) {
        final int indexRaw = partitionIndex * LONGS_PER_TX_ATTACHED_PARTITION;
        final boolean wasDedupSorted = isPartitionDedupSortedByRawIndex(indexRaw);
        final boolean isStamped = setPartitionSeqTxnByRawIndex(indexRaw, seqTxn);
        setPartitionDedupSortedByRawIndex(indexRaw, wasDedupSorted);
        return isStamped;
    }

    public void setSeqTxn(long seqTxn) {
        this.seqTxn = seqTxn;
    }

    public void switchPartitions(long timestamp) {
        recordStructureVersion++;
        prevLastSealedPartitionMaxTimestamp = lastSealedPartitionMaxTimestamp;
        lastSealedPartitionMaxTimestamp = maxTimestamp;
        fixedRowCount += transientRowCount;
        prevTransientRowCount = transientRowCount;
        long partitionTimestampLo = getPartitionTimestampByTimestamp(maxTimestamp);
        int indexRaw = findAttachedPartitionRawIndexByLoTimestamp(partitionTimestampLo);
        updatePartitionSizeByRawIndex(indexRaw, transientRowCount);

        indexRaw += LONGS_PER_TX_ATTACHED_PARTITION;

        attachedPartitions.setPos(indexRaw + LONGS_PER_TX_ATTACHED_PARTITION);
        long newTimestampLo = getPartitionTimestampByTimestamp(timestamp);
        initPartitionAt(indexRaw, newTimestampLo, 0L, txn - 1);
        transientRowCount = 0L;
        txPartitionCount++;
        if (extensionListener != null) {
            extensionListener.onTableExtended(newTimestampLo);
        }
    }

    public void truncate(long columnVersion, ObjList<? extends SymbolCountProvider> symbolCountProviders) {
        final int areaSize = calculateTruncatedRecordSize();
        final int areaOffset = calculateWriteOffset(areaSize);
        mapWriteArea(areaOffset, areaSize);

        removeAllPartitions();
        if (!PartitionBy.isPartitioned(partitionBy)) {
            attachedPartitions.setPos(LONGS_PER_TX_ATTACHED_PARTITION);
            initPartitionAt(0, DEFAULT_PARTITION_TIMESTAMP, 0L, -1L);
        }
        assert areaSize == calculateWriteSize(symbolColumnCount);
        writeAreaSize = areaSize;
        writeBaseOffset = areaOffset;
        activePartitionLastCommitMicros = Numbers.LONG_NULL;
        activePartitionLastCommitSeconds = 0;
        // The slot's cached partition-table hash stops describing its area as soon as the body write starts.
        partitionTableHashOfNextSlot().invalidate();
        resetTxn(
                txMemBase,
                writeBaseOffset,
                getSymbolColumnCount(),
                ++txn,
                seqTxn,
                dataVersion,
                partitionTableVersion,
                geometryVersion,
                structureVersion,
                columnVersion,
                truncateVersion
        );
        prevPartitionTableVersion = partitionTableVersion;
        storeSymbolCounts(symbolCountProviders);
        finishABHeader(writeBaseOffset, symbolColumnCount * Long.BYTES, 0, CommitMode.NOSYNC);
    }

    public boolean unsafeLoadAll() {
        // Writer reopen/rollback must validate the persisted record, even on an already-open mapping.
        requireInitialChecksumVerification();
        invalidatePartitionTableHashes();
        if (!super.unsafeLoadAll()) {
            return false;
        }
        final long selectedVersion = unsafeReadVersion();
        if (getVersion() != selectedVersion) {
            // TxWriter has exclusive ownership: a prior A/B area is not a concurrent-reader retry.
            // Publishing from it discards the latest commit, potentially against newer metadata and column
            // versions, so only ofRW(path, true), whose caller checks the table's other files first, may take
            // it. The record must also be verified: an unstamped one loads without its checksum, and a rollback
            // publishes what it loads. For an adaptive table, recovery restores the save point instead.
            final long fallbackVersion = getVersion();
            if (!isTornLiveAreaTolerated || !isLoadedRecordChecksumVerified()) {
                clearData();
                throw CairoException.critical(0)
                        .put("_txn live area is torn; refusing to write from the previous transaction [txn=")
                        .put(selectedVersion).put(", previousTxn=").put(fallbackVersion).put(']');
            }
            tornLiveVersion = selectedVersion;
        } else {
            tornLiveVersion = -1;
        }
        return onRecordLoaded();
    }

    public void updateAttachedPartitionSizeByRawIndex(int partitionIndex, long partitionTimestampLo, long partitionSize, long partitionNameTxn) {
        if (partitionIndex > -1) {
            updatePartitionSizeByRawIndex(partitionIndex, partitionSize);
        } else {
            insertPartitionSizeByTimestamp(-(partitionIndex + 1), partitionTimestampLo, partitionSize, partitionNameTxn);
        }
    }

    public void updateMaxTimestamp(long timestamp) {
        prevMaxTimestamp = maxTimestamp;
        maxTimestamp = timestamp;
    }

    public void updatePartitionSizeAndTxnByRawIndex(int index, long partitionSize) {
        if (isPartitionDeltaActiveByRawIndex(index)) {
            // The Delta state lives in this partition version and freezes its base.
            throw CairoException.critical(0)
                    .put("cannot write a new version of a delta-active partition [partition=")
                    .ts(ColumnType.getTimestampDriver(timestampType), attachedPartitions.getQuick(index + PARTITION_TS_OFFSET))
                    .put(']');
        }
        recordStructureVersion++;
        markPartitionDirtyByRawIndex(index);
        updatePartitionSizeByRawIndex(index, partitionSize);
        // New partition version is written, reset the squash counter.
        setPartitionSquashCounterByRawIndex(index, (short) 0);
        attachedPartitions.set(index + PARTITION_NAME_TX_OFFSET, txn);
    }

    public void updatePartitionSizeByRawIndex(int partitionIndex, long partitionTimestampLo, long rowCount) {
        updateAttachedPartitionSizeByRawIndex(partitionIndex, partitionTimestampLo, rowCount, txn - 1);
    }

    public void updatePartitionSizeByTimestamp(long timestamp, long rowCount) {
        recordStructureVersion++;
        updateAttachedPartitionSizeByTimestamp(timestamp, rowCount, txn - 1);
    }

    public void updatePartitionSizeByTimestamp(long timestamp, long rowCount, long partitionNameTxn) {
        recordStructureVersion++;
        updateAttachedPartitionSizeByTimestamp(timestamp, rowCount, partitionNameTxn);
    }

    private static long updatePartitionFlagAt(long maskedSize, boolean flag, int bitOffset) {
        if (flag) {
            maskedSize |= 1L << bitOffset;
        } else {
            maskedSize &= ~(1L << bitOffset);
        }
        return maskedSize;
    }

    private static long updatePartitionHasParquetFormat(long maskedSize, boolean isParquetFormat) {
        return updatePartitionFlagAt(maskedSize, isParquetFormat, PARTITION_MASK_PARQUET_FORMAT_BIT_OFFSET);
    }

    private static long updatePartitionHasParquetGenerated(long maskedSize, boolean parquetGenerated) {
        return updatePartitionFlagAt(maskedSize, parquetGenerated, PARTITION_MASK_PARQUET_GENERATED_BIT_OFFSET);
    }

    private static long updatePartitionIsReadOnly(long maskedSize, boolean isReadOnly) {
        return updatePartitionFlagAt(maskedSize, isReadOnly, PARTITION_MASK_READ_ONLY_BIT_OFFSET);
    }

    // Body checksum of the record at areaOffset, which is being written into the slot that owns
    // partitionTableHash. Hashes the header words every time and the partition table only when the slot's
    // cached hash is not for this exact area geometry, then assembles the value calculateTxnBodyChecksum()
    // returns over the same bytes.
    private long calculateBodyChecksum(int areaOffset, long recordSize, long partitionTableStart, PartitionTableHash partitionTableHash) {
        final long areaAddr = txMemBase.addressOf(areaOffset);
        if (!partitionTableHash.isFor(areaOffset, recordSize, partitionTableStart)) {
            partitionTableHash.of(
                    areaOffset,
                    recordSize,
                    partitionTableStart,
                    hashTxnBodyPartitionTable(areaAddr, recordSize, partitionTableStart),
                    txnBodyPartitionTablePower(recordSize, partitionTableStart)
            );
        }
        return combineTxnBodyChecksum(hashTxnBodyHeader(areaAddr), partitionTableHash.power, partitionTableHash.hash);
    }

    // The truncated record keeps no partitions but the default one of a non-partitioned table.
    private int calculateTruncatedRecordSize() {
        return calculateTxRecordSize(
                symbolColumnCount * Long.BYTES,
                PartitionBy.isPartitioned(partitionBy) ? 0 : LONGS_PER_TX_ATTACHED_PARTITION * Long.BYTES
        );
    }

    private int calculateWriteOffset(int areaSize) {
        boolean currentIsA = (baseVersion & 1L) == 0L;
        int currentOffset = currentIsA ? txMemBase.getInt(TX_BASE_OFFSET_A_32) : txMemBase.getInt(TX_BASE_OFFSET_B_32);
        if (TX_BASE_HEADER_SIZE + areaSize <= currentOffset) {
            return TX_BASE_HEADER_SIZE;
        }
        int currentSizeSymbols = currentIsA ? txMemBase.getInt(TX_BASE_OFFSET_SYMBOLS_SIZE_A_32) : txMemBase.getInt(TX_BASE_OFFSET_SYMBOLS_SIZE_B_32);
        int currentSizePartitions = currentIsA ? txMemBase.getInt(TX_BASE_OFFSET_PARTITIONS_SIZE_A_32) : txMemBase.getInt(TX_BASE_OFFSET_PARTITIONS_SIZE_B_32);
        int currentSize = calculateTxRecordSize(currentSizeSymbols, currentSizePartitions);
        return currentOffset + currentSize;
    }

    private int calculateWriteSize(int symbolCount) {
        final int partitionLongs = isPartitionTableDropped() ? 0 : attachedPartitions.size();
        return calculateTxRecordSize(symbolCount * Long.BYTES, partitionLongs * Long.BYTES);
    }

    private void commitFullRecord(int commitMode, ObjList<? extends SymbolCountProvider> symbolCountProviders) {
        final int symbolCount = symbolCountProviders.size();
        final int areaSize = calculateWriteSize(symbolCount);
        final int areaOffset = calculateWriteOffset(areaSize);
        mapWriteArea(areaOffset, areaSize);

        if (isPartitionTableDropped()) {
            // If by any action data is reset and table is partitioned, clear attachedPartitions
            attachedPartitions.clear();
            partitionDeltaCount = 0;
            partitionDeltaActiveCount = 0;
        }
        symbolColumnCount = symbolCount;
        writeAreaSize = areaSize;
        writeBaseOffset = areaOffset;
        final long partitionTableOffset = getPartitionTableSizeOffset(symbolColumnCount);
        final PartitionTableHash partitionTableHash = partitionTableHashOfNextSlot();
        if (!partitionTableHash.isFor(writeBaseOffset, writeAreaSize, partitionTableOffset)) {
            // The entry describes another area or layout, which the body write is about to overwrite.
            partitionTableHash.invalidate();
        }
        putLong(TX_OFFSET_TXN_64, ++txn);
        putLong(TX_OFFSET_TRANSIENT_ROW_COUNT_64, transientRowCount);
        putLong(TX_OFFSET_FIXED_ROW_COUNT_64, fixedRowCount);
        putLong(TX_OFFSET_MIN_TIMESTAMP_64, minTimestamp);
        putLong(TX_OFFSET_MAX_TIMESTAMP_64, maxTimestamp);
        putLong(TX_OFFSET_STRUCT_VERSION_64, structureVersion);
        putLong(TX_OFFSET_DATA_VERSION_64, dataVersion);
        putLong(TX_OFFSET_PARTITION_TABLE_VERSION_64, partitionTableVersion);
        putLong(TX_OFFSET_COLUMN_VERSION_64, columnVersion);
        putLong(TX_OFFSET_TRUNCATE_VERSION_64, truncateVersion);
        putLong(TX_OFFSET_SEQ_TXN_64, seqTxn);
        putLagValues();
        putInt(TX_OFFSET_MAP_WRITER_COUNT_32, symbolColumnCount);
        putInt(TX_OFFSET_CHECKSUM_32, calculateTxnLagChecksum(txn, seqTxn, lagRowCount, lagMinTimestamp, lagMaxTimestamp, lagTxnCount));

        // store symbol counts
        storeSymbolCounts(symbolCountProviders);

        // store attached partitions
        txPartitionCount = 1;
        saveAttachedPartitionsToTx(partitionTableOffset, partitionTableHash);
        finishABHeader(writeBaseOffset, symbolColumnCount * Long.BYTES, attachedPartitions.size() * Long.BYTES, commitMode);

        prevTransientRowCount = transientRowCount;
        prevMinTimestamp = minTimestamp;
        prevMaxTimestamp = maxTimestamp;
        lastSealedPartitionMaxTimestamp = Long.MIN_VALUE;
        prevLastSealedPartitionMaxTimestamp = Long.MIN_VALUE;

        prevRecordStructureVersion = lastRecordStructureVersion;
        lastRecordStructureVersion = recordStructureVersion;
        prevRecordBaseOffset = lastRecordBaseOffset;
        lastRecordBaseOffset = writeBaseOffset;
        prevPartitionTableVersion = partitionTableVersion;
    }

    private long committedPartitionLong(long partitionTableOffset, int rawIndex, boolean isLicenceStale) {
        final long word = txMemBase.getLong(readBaseOffset + getPartitionTableIndexOffset(partitionTableOffset, rawIndex));
        return isLicenceStale && rawIndex % LONGS_PER_TX_ATTACHED_PARTITION == PARTITION_VERSION_OFFSET
                ? dropConversionLicence(word)
                : word;
    }

    private void finishABHeader(int areaOffset, int bytesSymbols, int bytesPartitions, int commitMode) {
        boolean currentIsA = (baseVersion & 1) == 0;

        // When current is A, write to B
        long offsetOffset = currentIsA ? TX_BASE_OFFSET_B_32 : TX_BASE_OFFSET_A_32;
        long symbolSizeOffset = currentIsA ? TX_BASE_OFFSET_SYMBOLS_SIZE_B_32 : TX_BASE_OFFSET_SYMBOLS_SIZE_A_32;
        long partitionsSizeOffset = currentIsA ? TX_BASE_OFFSET_PARTITIONS_SIZE_B_32 : TX_BASE_OFFSET_PARTITIONS_SIZE_A_32;

        txMemBase.putInt(offsetOffset, areaOffset);
        txMemBase.putInt(symbolSizeOffset, bytesSymbols);
        txMemBase.putInt(partitionsSizeOffset, bytesPartitions);
        storeGeometryVersion(areaOffset);
        storeWriterStamp(areaOffset);
        storeActivePartitionLastCommit();

        // The size comes from calculateTxRecordSize and the partition-table start from TX_RECORD_HEADER_SIZE +
        // bytesSymbols (== getPartitionTableSizeOffset(symbolCount)), as the reader derives them. The checksum
        // goes before the fence and version bump, so a torn body never hides behind a valid version word. The
        // slot's cached hash is still valid only if the body write kept it exact; otherwise the partition table
        // is hashed afresh, which also refills the entry for the fast-path commits that republish this area.
        long recordSize = calculateTxRecordSize(bytesSymbols, bytesPartitions);
        storeBodyChecksum(
                areaOffset,
                calculateBodyChecksum(areaOffset, recordSize, TX_RECORD_HEADER_SIZE + bytesSymbols, partitionTableHashOfNextSlot())
        );

        Unsafe.storeFence();
        txMemBase.putLong(TX_BASE_OFFSET_VERSION_64, ++baseVersion);
        committedWriterVersion = TX_WRITER_VERSION_CURRENT;

        readRecordSize = recordSize;
        readBaseOffset = areaOffset;

        assert readBaseOffset + readRecordSize <= txMemBase.size();
        super.switchRecord(readBaseOffset, readRecordSize);

        // SYNC and ASYNC only: under ADAPTIVE, _txn is durable lazily like the columns it exposes, and the save
        // point (fsync()) and recovery make it crash-safe. See resolveCommitMode().
        if (CommitMode.appliesColumnSync(commitMode)) {
            txMemBase.sync(commitMode == CommitMode.ASYNC);
        }
    }

    // Folds one changed int of the partition table, at tableOffset from its start, into the slot's cached hash.
    private void foldPartitionTableInt(PartitionTableHash partitionTableHash, int longCount, long tableOffset, int oldValue, int newValue) {
        if (newValue != oldValue) {
            partitionTableHash.hash += txnBodyPartitionTableIntDelta(longCount, tableOffset, oldValue, newValue);
        }
    }

    private long getLong(long offset) {
        assert offset + 8 <= readRecordSize;
        return txMemBase.getLong(readBaseOffset + offset);
    }

    private void insertPartitionSizeByTimestamp(int index, long partitionTimestamp, long partitionSize, long partitionNameTxn) {
        int size = attachedPartitions.size();
        attachedPartitions.setPos(size + LONGS_PER_TX_ATTACHED_PARTITION);
        if (index < size) {
            // insert in the middle
            attachedPartitions.arrayCopy(index, index + LONGS_PER_TX_ATTACHED_PARTITION, size - index);
            partitionTableVersion++;
        } else if (extensionListener != null) {
            extensionListener.onTableExtended(partitionTimestamp);
        }
        recordStructureVersion++;
        if (dirtyPartitions != null) {
            dirtyPartitions.add(partitionTimestamp);
        }
        initPartitionAt(index, partitionTimestamp, partitionSize, partitionNameTxn);
    }

    // Drops both cached entries. This happens on close, reopen, rollback and reload, which already cost a pass
    // over the partitions, so with assertions enabled each entry is first checked against the bytes it hashed:
    // a stale one means a partition-table write that did not keep its slot's entry exact.
    private void invalidatePartitionTableHashes() {
        try {
            assert isPartitionTableHashExact(partitionTableHashA)
                    : "stale _txn partition-table hash [slot=A, areaOffset=" + partitionTableHashA.areaOffset + ']';
            assert isPartitionTableHashExact(partitionTableHashB)
                    : "stale _txn partition-table hash [slot=B, areaOffset=" + partitionTableHashB.areaOffset + ']';
        } finally {
            partitionTableHashA.invalidate();
            partitionTableHashB.invalidate();
        }
    }

    private boolean isPartitionTableDropped() {
        return maxTimestamp == Long.MIN_VALUE && PartitionBy.isPartitioned(partitionBy);
    }

    // An entry exists only for an area this writer mapped, and the mapping never shrinks while it is open.
    private boolean isPartitionTableHashExact(PartitionTableHash partitionTableHash) {
        if (!partitionTableHash.isValid()) {
            return true;
        }
        final long areaAddr = txMemBase.addressOf(partitionTableHash.areaOffset);
        return partitionTableHash.hash == hashTxnBodyPartitionTable(areaAddr, partitionTableHash.recordSize, partitionTableHash.partitionTableStart);
    }

    // Maps the area a record write is about to fill before its caller changes any state, as ColumnVersionWriter
    // reserves its area before it writes one. Growing _txn is the step of a commit that can fail - disk full, a
    // failed remap - and failing here leaves the file, the mapping and this writer at the last committed record,
    // with the open transaction intact for the owner to roll back. Every write of the record then lands inside the
    // mapping.
    private void mapWriteArea(int areaOffset, int areaSize) {
        txMemBase.extend((long) areaOffset + areaSize);
    }

    // Resets the commit bookkeeping to the record just loaded. False when the file has never committed.
    private boolean onRecordLoaded() {
        this.baseVersion = getVersion();
        this.txPartitionCount = 1;
        this.lastSealedPartitionMaxTimestamp = Long.MIN_VALUE;
        this.prevLastSealedPartitionMaxTimestamp = Long.MIN_VALUE;
        if (baseVersion >= 0) {
            this.readBaseOffset = getBaseOffset();
            this.readRecordSize = getRecordSize();
            this.prevTransientRowCount = this.transientRowCount;
            this.prevMaxTimestamp = maxTimestamp;
            this.prevMinTimestamp = minTimestamp;
            this.committedWriterVersion = writerVersion;
            if (writerVersion < TX_WRITER_VERSION_DEDUP_SORT) {
                // An older binary wrote this record and may have kept stale PARTITION_DEDUP_SORTED_BIT flags
                // across writes. Clear them in memory (which also bumps recordStructureVersion and
                // partitionTableVersion so both A and B areas are rewritten cleanly and readers reload)
                // before this writer can publish a fresh writer stamp.
                clearPartitionsDedupSorted();
            }
            // The load dropped every conversion licence of a record below TX_WRITER_VERSION_ACTIVE_PARTITION (see
            // TxReader.unsafeLoadAreaFields()), so the state in memory is that of the current writer version.
            writerVersion = TX_WRITER_VERSION_CURRENT;
            // Sync after clearPartitionsDedupSorted() so the in-memory cleanup does not leave inTransaction() == true.
            this.prevPartitionTableVersion = partitionTableVersion;
            return true;
        }
        this.prevPartitionTableVersion = partitionTableVersion;
        this.committedWriterVersion = 0;
        return false;
    }

    private void openTxnFile(FilesFacade ff, LPSZ path) {
        if (ff.exists(path)) {
            if (txMemBase == null) {
                txMemBase = Vm.getSmallCMARWInstance(ff, path, MemoryTag.MMAP_DEFAULT, CairoConfiguration.O_NONE);
                // A commit that fails to grow _txn leaves the committed record mapped, for the rollback to reload.
                txMemBase.setMappingKeptOnFailedRemap(true);
            } else {
                txMemBase.of(ff, path, ff.getPageSize(), MemoryTag.MMAP_DEFAULT, CairoConfiguration.O_NONE);
            }
            return;
        }
        throw CairoException.critical(ff.errno()).put("Cannot append. File does not exist: ").put(path);
    }

    // The slot the next commit writes, full or fast path: the one the next version's parity selects.
    private PartitionTableHash partitionTableHashOfNextSlot() {
        return ((baseVersion + 1) & 1) == 0 ? partitionTableHashA : partitionTableHashB;
    }

    private void putInt(long offset, int value) {
        assert offset + Integer.BYTES <= writeAreaSize;
        txMemBase.putInt(writeBaseOffset + offset, value);
    }

    private void putLagValues() {
        putLong(TX_OFFSET_LAG_MIN_TIMESTAMP_64, lagMinTimestamp);
        putLong(TX_OFFSET_LAG_MAX_TIMESTAMP_64, lagMaxTimestamp);
        putInt(TX_OFFSET_LAG_ROW_COUNT_32, lagRowCount);
        int lagTxnRaw = lagOrdered ? lagTxnCount : -lagTxnCount;
        putInt(TX_OFFSET_LAG_TXN_COUNT_32, lagTxnRaw);
        putInt(TX_OFFSET_CHECKSUM_32, calculateTxnLagChecksum(txn, seqTxn, lagRowCount, lagMinTimestamp, lagMaxTimestamp, lagTxnRaw));
    }

    private void putLong(long offset, long value) {
        txMemBase.putLong(writeBaseOffset + offset, value);
    }

    /**
     * Clears the conversion licence of a partition whose rows or geometry are about to change, or which flips back to
     * native. A licence covers the rows it was granted for, no later ones. Bumps the versions, as
     * {@link #setPartitionConversionLicensed} does.
     */
    private void revokePartitionConversionLicenceByRawIndex(int indexRaw) {
        if (indexRaw < 0) {
            return;
        }
        final long word = getPartitionOffset3(indexRaw);
        if ((word & PARTITION_CONVERSION_LICENCE_BIT) != 0) {
            attachedPartitions.setQuick(indexRaw + PARTITION_VERSION_OFFSET, word & ~PARTITION_CONVERSION_LICENCE_BIT);
            bumpPartitionTableVersion();
        }
    }

    // Writes the partition table. A valid partitionTableHash describes the bytes in place, which have this
    // record's geometry; each int that changes is folded into it right after its store, so it stays exact for
    // the bytes in place even if the write stops midway, and costs what changed instead of a second pass.
    private void saveAttachedPartitionsToTx(long partitionTableOffset, PartitionTableHash partitionTableHash) {
        final int size = attachedPartitions.size();
        if (partitionTableHash.isValid()) {
            final int oldSize = txMemBase.getInt(writeBaseOffset + partitionTableOffset);
            putInt(partitionTableOffset, size * Long.BYTES);
            foldPartitionTableInt(partitionTableHash, size, 0, oldSize, size * Long.BYTES);
            if (maxTimestamp != Long.MIN_VALUE) {
                for (int i = 0; i < size; i++) {
                    final long offset = getPartitionTableIndexOffset(partitionTableOffset, i);
                    final long oldValue = txMemBase.getLong(writeBaseOffset + offset);
                    final long value = attachedPartitions.getQuick(i);
                    putLong(offset, value);
                    if (value != oldValue) {
                        final long tableOffset = offset - partitionTableOffset;
                        foldPartitionTableInt(partitionTableHash, size, tableOffset, (int) oldValue, (int) value);
                        foldPartitionTableInt(partitionTableHash, size, tableOffset + Integer.BYTES, (int) (oldValue >>> 32), (int) (value >>> 32));
                    }
                }
            }
            return;
        }
        putInt(partitionTableOffset, size * Long.BYTES);
        // change partition count only when we have something to save to the partition table
        if (maxTimestamp != Long.MIN_VALUE) {
            for (int i = 0; i < size; i++) {
                putLong(getPartitionTableIndexOffset(partitionTableOffset, i), attachedPartitions.getQuick(i));
            }
        }
    }

    private void setPartitionFormat(long timestamp, boolean isParquetFormat, long version) {
        int indexRaw = findAttachedPartitionRawIndex(timestamp);
        markPartitionDirtyByRawIndex(indexRaw);
        if (indexRaw < 0) {
            throw CairoException.nonCritical().put("bad partition index -1");
        }
        if (!isParquetFormat) {
            // A conversion keeps the licence of the rows it copies, as the merge does. A flip back to native undoes
            // what the licence was for, so the walk decides afresh.
            revokePartitionConversionLicenceByRawIndex(indexRaw);
        }
        int offset = indexRaw + PARTITION_MASKED_SIZE_OFFSET;
        long maskedSize = attachedPartitions.getQuick(offset);

        maskedSize = updatePartitionHasParquetFormat(maskedSize, isParquetFormat);

        attachedPartitions.setQuick(offset, maskedSize);

        // A parquet partition is materialized whole and is never composite; the value field it is
        // about to take is its file size, not a geometry pointer.
        // The dedup sort bit describes the native bytes the flip replaces, in either direction.
        long flags = getPartitionOffset3(indexRaw) & PARTITION_VERSION_FLAGS_MASK
                & ~(PARTITION_SEQ_TXN_VALID_BIT | PARTITION_COMPOSITE_FLAG | PARTITION_DEDUP_SORTED_BIT);
        if (!isParquetFormat) {
            // A flip to native stamps a new seqTxn, which no seal wrote.
            flags &= ~PARTITION_SEAL_STAMP_BIT;
            if (version > 0) {
                flags |= PARTITION_SEQ_TXN_VALID_BIT;
            }
        }
        attachedPartitions.setQuick(indexRaw + PARTITION_VERSION_OFFSET, (version & PARTITION_VERSION_VALUE_MASK) | flags);
    }

    private void setPartitionSquashCounterByRawIndex(int partitionRawIndex, short partitionSquashCounter) {
        markPartitionDirtyByRawIndex(partitionRawIndex);
        int rawIndex = partitionRawIndex + PARTITION_MASKED_SIZE_OFFSET;
        long partitionSizeMasked = attachedPartitions.getQuick(rawIndex);
        // Clear the existing squash counter bits
        partitionSizeMasked &= ~PARTITION_SQUASH_COUNTER_MASK;
        // Set the new squash counter value
        partitionSizeMasked |= ((long) (partitionSquashCounter & PARTITION_SQUASH_COUNTER_MAX) << PARTITION_SQUASH_COUNTER_BIT_OFFSET);
        attachedPartitions.setQuick(rawIndex, partitionSizeMasked);
    }

    // Stores the active-partition stamp in the base-header slot of the area about to go live, before the storeFence()
    // and version bump, like storeGeometryVersion(). A reader takes it only under a writer stamp of
    // TX_WRITER_VERSION_ACTIVE_PARTITION or later that names the record (see storeWriterStamp()), so every
    // publication of an area must restamp both, the fast path included.
    private void storeActivePartitionLastCommit() {
        final boolean currentIsA = (baseVersion & 1) == 0;
        txMemBase.putInt(
                currentIsA ? TX_BASE_OFFSET_ACTIVE_PARTITION_LAST_COMMIT_SECONDS_B_32 : TX_BASE_OFFSET_ACTIVE_PARTITION_LAST_COMMIT_SECONDS_A_32,
                activePartitionLastCommitSeconds
        );
    }

    // Stores the body checksum and its stamp. Compute the checksum after the covered fields are written and
    // store it before the storeFence() and version bump, so a reader can detect a torn body under a valid
    // version word. Its recordSize must be the committed size (calculateTxRecordSize) and its
    // partitionTableStart getPartitionTableSizeOffset(symbolCount), as the reader derives them, or every
    // verify fails.
    private void storeBodyChecksum(int baseOffset, long checksum) {
        txMemBase.putLong(baseOffset + TX_OFFSET_BODY_CHECKSUM_64, checksum);
        // Stamp the checksum with the record it belongs to. Read from the record rather than the `txn` field
        // so the two cannot disagree: this is the value a reader compares against.
        txMemBase.putInt(
                baseOffset + TX_OFFSET_BODY_CHECKSUM_STAMP_32,
                (int) txMemBase.getLong(baseOffset + TX_OFFSET_TXN_64) ^ TX_BODY_CHECKSUM_STAMP_XOR
        );
    }

    // Stores geometryVersion and its stamp in the base-header slot of the area about to go live (the slot
    // opposite the current version's parity), before the storeFence() and version bump. The stamp names the
    // record at areaOffset, read from the record itself like the body-checksum stamp; a reader rejects a
    // checksummed record whose geometry stamp names another txn, so every publication of an area must
    // restamp it, the fast path included.
    private void storeGeometryVersion(int areaOffset) {
        boolean currentIsA = (baseVersion & 1) == 0;
        long geometryVersionOffset = currentIsA ? TX_BASE_OFFSET_GEOMETRY_VERSION_B_32 : TX_BASE_OFFSET_GEOMETRY_VERSION_A_32;
        long geometryVersionStampOffset = currentIsA
                ? TX_BASE_OFFSET_GEOMETRY_VERSION_STAMP_B_32
                : TX_BASE_OFFSET_GEOMETRY_VERSION_STAMP_A_32;
        txMemBase.putInt(geometryVersionOffset, geometryVersion);
        txMemBase.putInt(
                geometryVersionStampOffset,
                (int) txMemBase.getLong(areaOffset + TX_OFFSET_TXN_64) ^ TX_GEOMETRY_VERSION_STAMP_XOR
        );
    }

    // Stores the current writer-version stamp in the base-header slot of the area about to go live, before the
    // storeFence() and version bump. Older binaries never write this offset, so any commit by an older binary
    // leaves the stamp behind areaTxn and invalidates bits it does not maintain.
    private void storeWriterStamp(int areaOffset) {
        boolean currentIsA = (baseVersion & 1) == 0;
        long stampOffset = currentIsA ? TX_BASE_OFFSET_WRITER_STAMP_B_32 : TX_BASE_OFFSET_WRITER_STAMP_A_32;
        txMemBase.putInt(
                stampOffset,
                txnWriterVersionStamp(txMemBase.getLong(areaOffset + TX_OFFSET_TXN_64), TX_WRITER_VERSION_CURRENT)
        );
    }

    private void storeSymbolCounts(ObjList<? extends SymbolCountProvider> symbolCountProviders) {
        for (int i = 0, n = symbolCountProviders.size(); i < n; i++) {
            long offset = getSymbolWriterIndexOffset(i);
            int symCount = symbolCountProviders.getQuick(i).getSymbolCount();
            putInt(offset, symCount);
            offset += Integer.BYTES;
            putInt(offset, symCount);
        }
    }

    private void updateAttachedPartitionSizeByTimestamp(long timestamp, long partitionSize, long partitionNameTxn) {
        final long partitionTimestampLo = getPartitionTimestampByTimestamp(timestamp);
        updateAttachedPartitionSizeByRawIndex(findAttachedPartitionRawIndexByLoTimestamp(partitionTimestampLo), partitionTimestampLo, partitionSize, partitionNameTxn);
    }

    // Records a partition whose on-disk bytes this writer changed. Marks whether or not a value differs: an
    // over-broad set costs one extra fsync, an under-broad one leaves data non-durable behind a save point
    // that references it.
    private void markPartitionDirtyByRawIndex(int indexRaw) {
        if (dirtyPartitions != null && indexRaw > -1) {
            dirtyPartitions.add(attachedPartitions.getQuick(indexRaw + PARTITION_TS_OFFSET));
        }
    }

    private void updatePartitionSizeByRawIndex(int index, long partitionSize) {
        markPartitionDirtyByRawIndex(index);
        int offset = index + PARTITION_MASKED_SIZE_OFFSET;
        long maskedSize = attachedPartitions.getQuick(offset);
        if ((maskedSize & PARTITION_SIZE_MASK) != partitionSize) {
            attachedPartitions.setQuick(offset, (maskedSize & PARTITION_FLAGS_MASK) | (partitionSize));
            recordStructureVersion++;
        }
    }

    private void writeTransientSymbolCount(int symbolIndex, int symCount) {
        // This updates into current record
        long recordOffset = getSymbolWriterTransientIndexOffset(symbolIndex);
        assert recordOffset + Integer.BYTES <= readRecordSize;
        if (symbolIndex >= symbolColumnCount) {
            // Past the symbol region, into the partition table of the live area.
            ((baseVersion & 1) == 0 ? partitionTableHashA : partitionTableHashB).invalidate();
        }
        txMemBase.putInt(readBaseOffset + recordOffset, symCount);
    }

    // It is possible that O3 commit will create partition just before
    // the last one, leaving last partition row count 0 when doing ic().
    // That's when the data from the last partition is moved to in-memory lag.
    // One way to detect this is to check if index of the "last" partition is not
    // last partition in the attached partition list.
    void reconcileOptimisticPartitions() {
        int lastPartitionTsIndex = attachedPartitions.size() - LONGS_PER_TX_ATTACHED_PARTITION + PARTITION_TS_OFFSET;
        if (lastPartitionTsIndex > 0 && maxTimestamp < attachedPartitions.getQuick(lastPartitionTsIndex)) {
            int maxTimestampPartitionIndex = getPartitionIndex(getLastPartitionTimestamp());
            if (maxTimestampPartitionIndex < getPartitionCount() - 1) {
                // accumulate value, which we have to subtract
                // from fixedRowCount (total count of rows of non-active partitions)
                long rowCount = 0;
                for (int i = maxTimestampPartitionIndex, n = getPartitionCount() - 1; i < n; i++) {
                    rowCount += getPartitionSize(i);
                    partitionDeltaCount -= getPartitionHasDelta(i + 1) ? 1 : 0;
                    partitionDeltaActiveCount -= isPartitionDeltaActive(i + 1) ? 1 : 0;
                }
                attachedPartitions.setPos((maxTimestampPartitionIndex + 1) * LONGS_PER_TX_ATTACHED_PARTITION);
                recordStructureVersion++;

                // remove partitions
                this.fixedRowCount -= rowCount;
                this.transientRowCount = getPartitionSize(maxTimestampPartitionIndex);
            }
        }
    }

    void resetToLastPartition(long committedTransientRowCount, long newMaxTimestamp) {
        recordStructureVersion++;
        updatePartitionSizeByTimestamp(maxTimestamp, committedTransientRowCount);
        prevMaxTimestamp = newMaxTimestamp;
        maxTimestamp = prevMaxTimestamp;
        transientRowCount = committedTransientRowCount;
    }

    void resetToLastPartition(long committedTransientRowCount) {
        resetToLastPartition(
                committedTransientRowCount,
                Math.max(getLong(TX_OFFSET_MAX_TIMESTAMP_64), lastSealedPartitionMaxTimestamp)
        );
    }

    long unsafeCommittedFixedRowCount() {
        return getLong(TX_OFFSET_FIXED_ROW_COUNT_64);
    }

    long unsafeCommittedTransientRowCount() {
        return getLong(TX_OFFSET_TRANSIENT_ROW_COUNT_64);
    }

    // The partition-table part of one A/B slot's body checksum, valid for exactly one area geometry.
    private static final class PartitionTableHash {
        private int areaOffset = -1;
        private long hash;
        private long partitionTableStart;
        private long power;
        private long recordSize;

        private void invalidate() {
            areaOffset = -1;
        }

        private boolean isFor(int areaOffset, long recordSize, long partitionTableStart) {
            return this.areaOffset == areaOffset && this.recordSize == recordSize && this.partitionTableStart == partitionTableStart;
        }

        private boolean isValid() {
            return areaOffset != -1;
        }

        private void of(int areaOffset, long recordSize, long partitionTableStart, long hash, long power) {
            this.areaOffset = areaOffset;
            this.recordSize = recordSize;
            this.partitionTableStart = partitionTableStart;
            this.hash = hash;
            this.power = power;
        }
    }
}
