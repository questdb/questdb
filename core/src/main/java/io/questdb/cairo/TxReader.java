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
import io.questdb.cairo.vm.api.MemoryMR;
import io.questdb.cairo.vm.api.MemoryW;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.Transient;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.TestOnly;

import java.io.Closeable;

import static io.questdb.cairo.TableUtils.*;

public class TxReader implements Closeable, Mutable {
    // Counts stable-version loads that fell back from a torn selected area to the other A/B area.
    @TestOnly
    static volatile long bodyChecksumFallbackCount = 0;
    public static final long DEFAULT_PARTITION_TIMESTAMP = 0L;
    // Bit 56: a storage policy licensed TO PARQUET of the partition's current rows. While it holds, the newest partition
    // converts though it is not frozen, and the conversion carries it to the parquet copy, which thus reads as converted
    // under a licence and not written since. A write of the rows clears it: a seqTxn stamp, a geometry pointer or a
    // file size. So does a flip back to native. A binary that predates the licence keeps the bit when it writes the
    // rows, so the load drops every licence of a record that a writer version below
    // TableUtils.TX_WRITER_VERSION_ACTIVE_PARTITION published, see unsafeLoadAreaFields().
    public static final long PARTITION_CONVERSION_LICENCE_BIT = 1L << 56;
    // Bit 57 of the offset-3 word: within each designated timestamp the partition's rows are in the order of the
    // table's CURRENT dedup keys - the non-timestamp keys in column order, compared as WAL apply compares them. One
    // bit and no version: every change of the dedup setting clears it on all partitions (TxWriter
    // #clearPartitionsDedupSorted), and so does any write that does not prove the order - a seqTxn stamp, a format
    // flip, a geometry pointer. Meaningful for a plain native partition only: a composite partition carries the
    // claim per piece in _geometry, a parquet one per row group in _pm.
    public static final long PARTITION_DEDUP_SORTED_BIT = 1L << 57;
    // bit 60 within the offset-3 reserved flag region: delta-write mode
    public static final long PARTITION_DELTA_WRITE_BIT = 1L << 60;
    public static final long PARTITION_FLAGS_MASK = 0x7FFFF00000000000L;
    // Bit 59 routes reads through the local Delta catalog after publication.
    // It is independent of delta-write mode; catalog purge does not clear this bit.
    public static final long PARTITION_HAS_DELTA_BIT = 1L << 59;
    // Flag in the high byte of the offset-3 partition-version word: a remote copy of the
    // partition's parquet data exists. Set on parquet partitions and on native partitions
    // uploaded while native (upload-while-native keeps the format bit 0).
    public static final long PARTITION_REMOTE_BIT = 1L << 63;
    // Bit 58: a PARTITION_SEAL stamped the partition, so it holds exactly the rows at its stamp.
    public static final long PARTITION_SEAL_STAMP_BIT = 1L << 58;
    // Flag in the high byte of the offset-3 word: the value was written as a native seqTxn
    // stamp by a stamp-aware binary. Released binaries stored a parquet file size in this slot
    // for parquet_generated native partitions; without this bit such a legacy word is
    // indistinguishable from a seqTxn, so the native read quarantines it (returns -1) instead
    // of trusting it. Meaningful for native-format words only; a parquet word holds the file
    // size and is valid without it.
    public static final long PARTITION_SEQ_TXN_VALID_BIT = 1L << 62;
    public static final long PARTITION_SIZE_MASK = 0x80000FFFFFFFFFFFL;
    public static final int PARTITION_SQUASH_COUNTER_MAX = 0xFFFF;
    public static final long PARTITION_VERSION_FLAGS_MASK = 0xFFL << 56;
    public static final long PARTITION_VERSION_VALUE_MASK = ~PARTITION_VERSION_FLAGS_MASK;
    protected static final int NONE_COL_STRUCTURE_VERSION = Integer.MIN_VALUE;
    // COMPOSITE re-reads the offset-3 word's VALUE field (the 56 bits under PARTITION_VERSION_VALUE_MASK) as a pointer
    // into the partition's own _geometry.<generation> file.
    protected static final long PARTITION_COMPOSITE_FLAG = 1L << 61;
    protected static final int PARTITION_GEOMETRY_GENERATION_BIT_OFFSET = 24;
    protected static final long PARTITION_GEOMETRY_GENERATION_MASK = 0x0F000000L; // bits 24-27 (4 bits)
    protected static final int PARTITION_GEOMETRY_MAX_GENERATION = 15;
    protected static final long PARTITION_GEOMETRY_OFFSET_MASK = 0x00FFFFFFL; // bits 0-23 (24 bits, 8-byte units)
    // Every packed offset is this many bits narrower than the byte offset it represents.
    protected static final int PARTITION_GEOMETRY_OFFSET_UNIT_SHIFT = 3;
    protected static final int PARTITION_MASKED_SIZE_OFFSET = 1;
    protected static final int PARTITION_MASK_PARQUET_FORMAT_BIT_OFFSET = 61;
    protected static final int PARTITION_MASK_PARQUET_GENERATED_BIT_OFFSET = 60;
    protected static final int PARTITION_MASK_READ_ONLY_BIT_OFFSET = 62;
    protected static final int PARTITION_NAME_TX_OFFSET = 2;
    protected static final int PARTITION_SQUASH_COUNTER_BIT_OFFSET = 44;
    protected static final long PARTITION_SQUASH_COUNTER_MASK = 0xFFFFL << PARTITION_SQUASH_COUNTER_BIT_OFFSET;
    // partition size's highest possible value is 0xFFFFFFFFFFFL (15 Tera Rows):
    //
    // | reserved | read-only | parquet format | parquet generated | squash counter | partition size |
    // +----------+-----------+----------------+-------------------+----------------+----------------+
    // |  1 bit   |  1 bit    |  1 bit         |  1 bit            |   16 bit       |      44 bits   |
    //
    // when read-only bit is set, the partition is read only.
    // we reserve the highest bit to allow negative values to
    // have meaning (in future). For instance the table reader uses
    // a negative size value to mean that the partition is not open.
    // the parquet format bit indicates that the partition has been converted to parquet format
    // the parquet generated bit indicates that a parquet file has been generated for the partition
    // the last long (PARTITION_VERSION_OFFSET) holds, for a parquet partition the parquet file
    // size, for a native one its last-modifying seqTxn:
    //
    // | remote | valid | composite | delta-write | has_delta | seal stamp | dedup sorted | licence | parquet size / native seqTxn |
    // +--------+-------+-----------+-------------+-----------+------------+--------------+---------+------------------------------+
    // | 1 bit  | 1 bit |   1 bit   |    1 bit    |   1 bit   |   1 bit    |    1 bit     |  1 bit  |           56 bits            |
    //
    // remote is cleared by the value writes that supersede the bytes (setPartitionParquetFileSize, setPartitionSeqTxn),
    // so it can't outlive them; setPartitionFormat preserves it, leaving REMOTE to caller discipline on a format flip.
    // valid (PARTITION_SEQ_TXN_VALID_BIT) accompanies every positive native seqTxn stamp; a native word without it is
    // untrusted and reads as -1 (quarantines the released-binary file-size poison). A 0 stamp writes the cleared word,
    // so "valid with value 0" is unrepresentable. setPartitionFormat sets it flipping to native, clears it flipping to
    // parquet (a parquet word is valid without it).
    // has_delta (PARTITION_HAS_DELTA_BIT, bit 59) selects the initialized catalog, which may contain no Delta rows.
    // delta-write (PARTITION_DELTA_WRITE_BIT, bit 60) is the replicated mode gate, set before any Delta data exists.
    // Value writes preserve both flags across file-size/seqTxn rewrites.
    // seal stamp (PARTITION_SEAL_STAMP_BIT, bit 58) marks a stamp a PARTITION_SEAL wrote: the copy holds exactly the
    // rows at that seqTxn. A seqTxn stamp, a flip to native and a new record clear it; file-size writes keep it.
    // dedup sorted (PARTITION_DEDUP_SORTED_BIT, bit 57) says the rows of each timestamp are in the current dedup key
    // order. A seqTxn stamp, a format flip, a geometry pointer and a new record clear it; the writes that keep the
    // order set it again after the stamp.
    // licence (PARTITION_CONVERSION_LICENCE_BIT, bit 56) marks rows a storage policy licensed TO PARQUET. Every write of
    // the value, a geometry pointer included, a flip to native and a new record clear it; a conversion to parquet and a
    // merge of licensed folders carry it. A record a binary that predates it published loads without it.
    // legacy: a cleared slot reads as 0L (written today) or -1L (older binaries), both folded by isPartitionOffset3Cleared().
    protected static final int PARTITION_TS_OFFSET = 0;
    protected static final int PARTITION_VERSION_OFFSET = 3;
    protected final LongList attachedPartitions = new LongList();
    protected final FilesFacade ff;
    private final IntList symbolCountSnapshot = new IntList();
    protected long activePartitionLastCommitMicros = Numbers.LONG_NULL;
    protected int activePartitionLastCommitSeconds = 0;
    protected int attachedPartitionsSize = 0;
    protected long columnVersion;
    protected long dataVersion;
    protected long fixedRowCount;
    protected int geometryVersion;
    protected long lagMaxTimestamp;
    protected long lagMinTimestamp;
    protected boolean lagOrdered;
    protected int lagRowCount;
    protected int lagTxnCount;
    protected long maxTimestamp;
    protected long minTimestamp;
    protected int partitionBy;
    // Delta-write partitions, kept like partitionDeltaCount. At zero, WAL apply skips its partition walks.
    protected int partitionDeltaActiveCount;
    // In-memory aggregate of attachedPartitions, maintained by loads and TxWriter mutations.
    protected int partitionDeltaCount;
    protected long partitionTableVersion;
    protected long seqTxn;
    protected long structureVersion;
    protected int symbolColumnCount;
    protected int timestampType;
    protected long transientRowCount;
    protected long truncateVersion;
    protected long txn;
    // Writer version decoded from TX_BASE_OFFSET_WRITER_STAMP_A_32/_B_32 for the active slot (0 when the
    // stamp is absent or stale, meaning an older binary wrote the record).
    protected int writerVersion;
    private int baseOffset;
    // Verify once per open mapping. Ordinary reloads rely on the transaction publication protocol.
    // A failed initial load (including A/B fallback) must not consume this check.
    private boolean isInitialChecksumVerificationRequired = true;
    private TimestampDriver.TimestampCeilMethod partitionCeilMethod;
    private TimestampDriver.TimestampFloorMethod partitionFloorMethod;
    private int partitionSegmentSize;
    private MemoryMR roTxMemBase;
    private long size;
    private int symbolsSize;
    private long version;

    public TxReader(FilesFacade ff) {
        this.ff = ff;
    }

    public boolean attachedPartitionsContains(long ts) {
        return findAttachedPartitionRawIndexByLoTimestamp(ts) > -1L;
    }

    @Override
    public void clear() {
        requireInitialChecksumVerification();
        clearData();
        Misc.free(roTxMemBase);
    }

    @Override
    public void close() {
        roTxMemBase = Misc.free(roTxMemBase);
        clear();
    }

    /**
     * Unmaps and closes {@code _txn} while keeping the snapshot already loaded in memory.
     */
    public void closeTxnFile() {
        requireInitialChecksumVerification();
        Misc.free(roTxMemBase);
    }

    public void dumpRawTxPartitionInfo(LongList container) {
        container.add(attachedPartitions);
    }

    public void dumpTo(MemoryW mem) {
        mem.putLong(TX_BASE_OFFSET_VERSION_64, version);
        boolean isA = (version & 1L) == 0L;
        final int baseOffset = TX_BASE_HEADER_SIZE;
        mem.putInt(isA ? TX_BASE_OFFSET_A_32 : TX_BASE_OFFSET_B_32, baseOffset);
        mem.putInt(isA ? TX_BASE_OFFSET_SYMBOLS_SIZE_A_32 : TX_BASE_OFFSET_SYMBOLS_SIZE_B_32, symbolsSize);
        mem.putInt(isA ? TX_BASE_OFFSET_PARTITIONS_SIZE_A_32 : TX_BASE_OFFSET_PARTITIONS_SIZE_B_32, partitionSegmentSize);
        mem.putInt(
                isA ? TX_BASE_OFFSET_ACTIVE_PARTITION_LAST_COMMIT_SECONDS_A_32 : TX_BASE_OFFSET_ACTIVE_PARTITION_LAST_COMMIT_SECONDS_B_32,
                activePartitionLastCommitSeconds
        );
        mem.putInt(TX_BASE_OFFSET_WRITER_STAMP_A_32, 0);
        mem.putInt(TX_BASE_OFFSET_WRITER_STAMP_B_32, 0);
        if (writerVersion >= TX_WRITER_VERSION_DEDUP_SORT) {
            // The stamp of the version the record was loaded as: the load dropped the conversion licences of a record
            // below TX_WRITER_VERSION_ACTIVE_PARTITION and holds no active-partition stamp for it.
            mem.putInt(
                    isA ? TX_BASE_OFFSET_WRITER_STAMP_A_32 : TX_BASE_OFFSET_WRITER_STAMP_B_32,
                    txnWriterVersionStamp(txn, writerVersion)
            );
        }

        mem.putLong(baseOffset + TX_OFFSET_TXN_64, txn);
        mem.putLong(baseOffset + TX_OFFSET_TRANSIENT_ROW_COUNT_64, transientRowCount);
        mem.putLong(baseOffset + TX_OFFSET_FIXED_ROW_COUNT_64, fixedRowCount);
        mem.putLong(baseOffset + TX_OFFSET_MIN_TIMESTAMP_64, minTimestamp);
        mem.putLong(baseOffset + TX_OFFSET_MAX_TIMESTAMP_64, maxTimestamp);
        mem.putLong(baseOffset + TX_OFFSET_STRUCT_VERSION_64, structureVersion);
        mem.putLong(baseOffset + TX_OFFSET_DATA_VERSION_64, dataVersion);
        mem.putLong(baseOffset + TX_OFFSET_PARTITION_TABLE_VERSION_64, partitionTableVersion);
        mem.putLong(baseOffset + TX_OFFSET_COLUMN_VERSION_64, columnVersion);
        mem.putLong(baseOffset + TX_OFFSET_TRUNCATE_VERSION_64, truncateVersion);
        mem.putLong(baseOffset + TX_OFFSET_SEQ_TXN_64, seqTxn);
        mem.putInt(baseOffset + TX_OFFSET_GEOMETRY_VERSION_32, geometryVersion);
        mem.putInt(baseOffset + TX_OFFSET_LAG_ROW_COUNT_32, lagRowCount);
        mem.putLong(baseOffset + TX_OFFSET_LAG_MIN_TIMESTAMP_64, lagMinTimestamp);
        mem.putLong(baseOffset + TX_OFFSET_LAG_MAX_TIMESTAMP_64, lagMaxTimestamp);
        mem.putInt(baseOffset + TX_OFFSET_LAG_TXN_COUNT_32, lagOrdered ? lagTxnCount : -lagTxnCount);
        // A dump has no base header for the merged geometry slot, so it keeps geometryVersion in the legacy
        // body field and clears the overlapping checksum stamp. The first commit migrates both pieces.
        mem.putInt(baseOffset + TX_OFFSET_BODY_CHECKSUM_STAMP_32, 0);
        mem.putInt(baseOffset + TX_OFFSET_MAP_WRITER_COUNT_32, symbolColumnCount);

        int symbolMapCount = symbolCountSnapshot.size();
        for (int i = 0; i < symbolMapCount; i++) {
            long offset = TableUtils.getSymbolWriterIndexOffset(i);
            int symCount = symbolCountSnapshot.getQuick(i);
            mem.putInt(baseOffset + offset, symCount);
            offset += Integer.BYTES;
            mem.putInt(baseOffset + offset, symCount);
        }

        final int size = attachedPartitions.size();
        final long partitionTableOffset = TableUtils.getPartitionTableSizeOffset(symbolMapCount);
        mem.putInt(baseOffset + partitionTableOffset, size * Long.BYTES);
        for (int i = 0; i < size; i++) {
            long value = attachedPartitions.getQuick(i);
            // A native partition's generated data.parquet only duplicates its native columns and is not
            // part of a snapshot, so a checkpoint must not record the partition as parquet_generated --
            // else the restored _txn claims a data.parquet that was never backed up. The masked-size
            // word carries both the format and generated bits.
            if (i % LONGS_PER_TX_ATTACHED_PARTITION == PARTITION_MASKED_SIZE_OFFSET) {
                final int partitionIndex = i / LONGS_PER_TX_ATTACHED_PARTITION;
                if (!isPartitionParquet(partitionIndex) && isPartitionParquetGenerated(partitionIndex)) {
                    value &= ~(1L << PARTITION_MASK_PARQUET_GENERATED_BIT_OFFSET);
                }
            } else if (i % LONGS_PER_TX_ATTACHED_PARTITION == PARTITION_VERSION_OFFSET) {
                // A native offset-3 word without the VALID bit is untrusted (a released binary
                // stored a parquet file size there): scrub it to the cleared sentinel so a backup
                // never carries the ambiguous word. The whole word goes, including bit 63 -- a
                // native slot cannot legitimately be REMOTE without a valid stamp. Parquet words
                // hold the file size and are valid without the bit; leave them. The cleared 0L/-1L
                // sentinels scrub to the canonical 0L, a no-op in meaning.
                final int partitionIndex = i / LONGS_PER_TX_ATTACHED_PARTITION;
                // A COMPOSITE word legitimately lacks the VALID bit - it spends the value field on
                // its geometry pointer, not on a stamp - and scrubbing it would strand the partition's
                // _geometry record, losing its piece layout for good. Its seqTxn lives in that record.
                if (!isPartitionParquet(partitionIndex)
                        && !isPartitionCompositeByRawIndex(i - PARTITION_VERSION_OFFSET)
                        && (isPartitionOffset3Cleared(value) || (value & PARTITION_SEQ_TXN_VALID_BIT) == 0)) {
                    value = 0L;
                } else if (writerVersion < TX_WRITER_VERSION_DEDUP_SORT) {
                    value &= ~PARTITION_DEDUP_SORTED_BIT;
                }
            }
            long offset = TableUtils.getPartitionTableIndexOffset(partitionTableOffset, i);
            mem.putLong(baseOffset + offset, value);
        }
    }

    public int findAttachedPartitionIndexByLoTimestamp(long ts) {
        // Start from the end, usually it will be last partition searched / appended
        int index = attachedPartitions.binarySearchBlock(LONGS_PER_TX_ATTACHED_PARTITION_MSB, ts, Vect.BIN_SEARCH_SCAN_UP);
        if (index < 0) {
            return -((-index - 1) / LONGS_PER_TX_ATTACHED_PARTITION) - 1;
        }
        return index / LONGS_PER_TX_ATTACHED_PARTITION;
    }

    /**
     * Returns the wall-clock time of the last successful commit that affected the storage-policy live
     * range (see {@link TableUtils#getStoragePolicyLiveFloor}), rounded up to a whole second, or
     * {@link Numbers#LONG_NULL} for a legacy or otherwise uninitialized transaction record.
     */
    public long getActivePartitionLastCommitMicros() {
        return activePartitionLastCommitMicros;
    }

    public int getBaseOffset() {
        return baseOffset;
    }

    public int getColumnStructureVersion() {
        int columnStructureVersion = Numbers.decodeHighInt(structureVersion);
        // if columnStructureVersion == 0 then the version is the same as metadata version
        // if columnStructureVersion == NONE_COL_STRUCTURE_VERSION then column structure version is 0.
        return columnStructureVersion == 0 ? getMetadataVersion() :
                columnStructureVersion == NONE_COL_STRUCTURE_VERSION ? 0 : columnStructureVersion;
    }

    public long getColumnVersion() {
        return columnVersion;
    }

    public long getCurrentPartitionMaxTimestamp(long timestamp) {
        return getNextPartitionTimestamp(timestamp) - 1;
    }

    public long getDataVersion() {
        return dataVersion;
    }

    public int getFirstNativePartitionIndex() {
        for (int i = 0, n = getPartitionCount(); i < n; i++) {
            if (!isPartitionParquet(i)) {
                return i;
            }
        }
        return -1;
    }

    public int getFirstNativePartitionWithoutParquetGenerated() {
        for (int i = 0, n = getPartitionCount(); i < n; i++) {
            if (!isPartitionParquetGenerated(i) && !isPartitionParquet(i)) {
                return i;
            }
        }
        return -1;
    }

    public long getFixedRowCount() {
        return fixedRowCount;
    }

    public long getLagMaxTimestamp() {
        return lagMaxTimestamp;
    }

    public long getLagMinTimestamp() {
        return lagMinTimestamp;
    }

    public int getLagRowCount() {
        return lagRowCount;
    }

    public int getLagTxnCount() {
        return lagTxnCount;
    }

    public long getLastPartitionTimestamp() {
        if (PartitionBy.isPartitioned(partitionBy)) {
            return getPartitionTimestampByTimestamp(maxTimestamp);
        }
        return DEFAULT_PARTITION_TIMESTAMP;
    }

    /**
     * Returns the index of the first attached partition of the logical partition containing
     * {@code timestamp}, or -1. Unlike {@link #getPartitionIndex(long)}, finds a split whose
     * parent a replace-range commit removed, e.g. '2024-02-24T12' without '2024-02-24'.
     */
    public int getLogicalPartitionFirstIndex(long timestamp) {
        final long logicalTimestamp = getPartitionFloor(timestamp);
        int index = findAttachedPartitionIndexByLoTimestamp(logicalTimestamp);
        if (index > -1) {
            return index;
        }
        // The insertion point is the first partition above the floor. It belongs to this
        // logical partition only when it is a split whose parent is gone.
        index = -index - 1;
        if (index < getPartitionCount() && getPartitionFloor(getPartitionTimestampByIndex(index)) == logicalTimestamp) {
            return index;
        }
        return -1;
    }

    /**
     * Returns the index one past the last attached partition of the logical partition that the attached partition at
     * {@code index} belongs to. The pieces of a split logical partition are adjacent.
     */
    public int getLogicalPartitionRunEnd(int index) {
        final long logicalTimestamp = getPartitionFloor(getPartitionTimestampByIndex(index));
        int hi = index + 1;
        while (hi < getPartitionCount() && getPartitionFloor(getPartitionTimestampByIndex(hi)) == logicalTimestamp) {
            hi++;
        }
        return hi;
    }

    public long getLogicalPartitionTimestamp(long timestamp) {
        return getPartitionFloor(timestamp);
    }

    public long getMaxTimestamp() {
        return maxTimestamp;
    }

    public int getMetadataVersion() {
        return Numbers.decodeLowInt(structureVersion);
    }

    public long getMinTimestamp() {
        return minTimestamp;
    }

    /**
     * Returns a native partition's last-modifying seqTxn from the offset-3 word
     * (flag bits masked off), or -1 when the version is unknown or untrusted. Native-only:
     * for a parquet partition offset 3 holds the file size, read it via the parquet accessor.
     * <p>
     * A word without {@link #PARTITION_SEQ_TXN_VALID_BIT} is quarantined to -1: released
     * binaries stored a parquet file size in this slot for {@code parquet_generated} native
     * partitions, and after an upgrade such a word is indistinguishable from a seqTxn by value
     * alone. Quarantined slots heal with a real stamp on the next write or at parquet
     * generation; callers needing a version sooner must stamp one themselves.
     * <p>
     * Contract: the highest of a logical partition's parts is the seqTxn of the last transaction
     * that changed its rows, whichever way the WAL apply grouped the transactions into blocks. It
     * can be higher, never lower: rows that waited in the WAL lag take the seqTxn that flushed
     * them, a merge with a part of unknown version takes the table's, a replace commit stamps
     * every partition its range overlaps, and released versions stamped a whole block with its
     * last seqTxn. So it is not identical across instances applying the same WAL: only compare
     * it where an over-estimate is harmless.
     */
    public long getNativePartitionSeqTxn(int partitionIndex) {
        assert !isPartitionParquet(partitionIndex);
        final int rawIndex = partitionIndex * LONGS_PER_TX_ATTACHED_PARTITION;
        if (isPartitionCompositeByRawIndex(rawIndex)) {
            // The value field is this partition's geometry pointer, not a stamp.
            return -1L;
        }
        // getPartitionOffset3 folds the cleared 0L/-1L sentinels to 0 before the bit test;
        // the legacy all-ones word has bit 62 set and must not read as a valid stamp.
        if ((getPartitionOffset3(rawIndex) & PARTITION_SEQ_TXN_VALID_BIT) == 0) {
            return -1L;
        }
        final long seqTxn = getPartitionVersionByRawIndex(rawIndex);
        // a positive stamp is guaranteed by the writer; fold a corrupt non-positive word
        return seqTxn > 0 ? seqTxn : -1L;
    }

    public long getNextExistingPartitionTimestamp(long timestamp) {
        if (partitionBy == PartitionBy.NONE) {
            return Long.MAX_VALUE;
        }

        int index = attachedPartitions.binarySearchBlock(LONGS_PER_TX_ATTACHED_PARTITION_MSB, timestamp, Vect.BIN_SEARCH_SCAN_UP);
        if (index < 0) {
            index = -index - 1;
        } else {
            index += LONGS_PER_TX_ATTACHED_PARTITION;
        }
        int nextIndex = index + PARTITION_TS_OFFSET;
        if (nextIndex < attachedPartitions.size()) {
            return attachedPartitions.get(nextIndex);
        }
        return Long.MAX_VALUE;
    }

    public long getNextLogicalPartitionTimestamp(long timestamp) {
        if (partitionCeilMethod != null) {
            return partitionCeilMethod.ceil(timestamp);
        }
        assert partitionBy == PartitionBy.NONE;
        return Long.MAX_VALUE;
    }

    public long getNextPartitionTimestamp(long timestamp) {
        if (partitionBy == PartitionBy.NONE) {
            return Long.MAX_VALUE;
        }

        int index = attachedPartitions.binarySearchBlock(LONGS_PER_TX_ATTACHED_PARTITION_MSB, timestamp, Vect.BIN_SEARCH_SCAN_UP);
        if (index < 0) {
            index = -index - 1;
        } else {
            index += LONGS_PER_TX_ATTACHED_PARTITION;
        }
        int nextIndex = index + PARTITION_TS_OFFSET;
        if (nextIndex < attachedPartitions.size()) {
            long nextPartitionTs = attachedPartitions.getQuick(nextIndex);
            if (partitionFloorMethod.floor(timestamp) == partitionFloorMethod.floor(nextPartitionTs)) {
                return nextPartitionTs;
            }
        }
        return partitionCeilMethod.ceil(timestamp);
    }

    public int getPartitionCount() {
        return attachedPartitions.size() / LONGS_PER_TX_ATTACHED_PARTITION;
    }

    public int getPartitionDeltaCount() {
        return partitionDeltaCount;
    }

    public long getPartitionFloor(long timestamp) {
        return partitionFloorMethod != null
                ? (timestamp != Long.MIN_VALUE ? partitionFloorMethod.floor(timestamp) : Long.MIN_VALUE)
                : DEFAULT_PARTITION_TIMESTAMP;
    }

    public boolean getPartitionHasDelta(int partitionIndex) {
        return getPartitionHasDeltaByRawIndex(partitionIndex * LONGS_PER_TX_ATTACHED_PARTITION);
    }

    public boolean getPartitionHasDeltaByPartitionTimestamp(long ts) {
        int indexRaw = findAttachedPartitionRawIndexByLoTimestamp(ts);
        if (indexRaw > -1) {
            return getPartitionHasDeltaByRawIndex(indexRaw);
        }
        return false;
    }

    public boolean getPartitionHasDeltaByRawIndex(int indexRaw) {
        final long raw = attachedPartitions.getQuick(indexRaw + PARTITION_VERSION_OFFSET);
        return raw != -1L && (raw & PARTITION_HAS_DELTA_BIT) != 0;
    }

    public int getPartitionIndex(long ts) {
        int index = findAttachedPartitionRawIndexByLoTimestamp(getPartitionTimestampByTimestamp(ts));
        if (index > -1) {
            return index / LONGS_PER_TX_ATTACHED_PARTITION;
        }
        return -1;
    }

    public long getPartitionNameTxn(int i) {
        return getPartitionNameTxnByRawIndex(i * LONGS_PER_TX_ATTACHED_PARTITION);
    }

    public long getPartitionNameTxnByPartitionTimestamp(long ts) {
        return getPartitionNameTxnByPartitionTimestamp(ts, -1);
    }

    public long getPartitionNameTxnByPartitionTimestamp(long ts, long defaultValue) {
        final int index = findAttachedPartitionRawIndexByLoTimestamp(ts);
        if (index > -1) {
            return attachedPartitions.getQuick(index + PARTITION_NAME_TX_OFFSET);
        }
        return defaultValue;
    }

    public long getPartitionNameTxnByRawIndex(int index) {
        return getPartitionNameTxnByRawIndex(attachedPartitions, index);
    }

    public long getPartitionParquetFileSize(int partitionIndex) {
        assert isPartitionParquet(partitionIndex) : "parquet file size read on a native partition";
        final long fileSize = getPartitionVersionByRawIndex(partitionIndex * LONGS_PER_TX_ATTACHED_PARTITION);
        assert fileSize > 0;
        return fileSize;
    }

    public long getPartitionParquetFileSizeByRawIndex(int indexRaw) {
        assert isPartitionParquetByRawIndex(indexRaw) : "parquet file size read on a native partition";
        final long fileSize = getPartitionVersionByRawIndex(indexRaw);
        assert fileSize > 0;
        return fileSize;
    }

    public long getPartitionRowCountByTimestamp(long ts) {
        final int indexRaw = findAttachedPartitionRawIndexByLoTimestamp(ts);
        if (indexRaw > -1) {
            return attachedPartitions.getQuick(indexRaw + PARTITION_MASKED_SIZE_OFFSET) & PARTITION_SIZE_MASK;
        }
        return -1;
    }

    public long getPartitionSize(int i) {
        return getPartitionSizeByRawIndex(i * LONGS_PER_TX_ATTACHED_PARTITION);
    }

    public long getPartitionSizeByRawIndex(int index) {
        return getPartitionSizeByRawIndex(attachedPartitions, index);
    }

    public int getPartitionSquashCount(int i) {
        return getPartitionSquashCountByRawIndex(i * LONGS_PER_TX_ATTACHED_PARTITION);
    }

    public int getGeometryVersion() {
        return geometryVersion;
    }

    public long getPartitionTableVersion() {
        return partitionTableVersion;
    }

    public long getPartitionTimestampByIndex(int i) {
        return attachedPartitions.getQuick(i * LONGS_PER_TX_ATTACHED_PARTITION + PARTITION_TS_OFFSET);
    }

    public long getPartitionTimestampByTimestamp(long timestamp) {
        int indexRaw = findAttachedPartitionRawIndex(timestamp);
        if (indexRaw > -1) {
            return attachedPartitions.getQuick(indexRaw + PARTITION_TS_OFFSET);
        }
        return getPartitionFloor(timestamp);
    }

    /**
     * Returns the partition-version value from the offset-3 word (flag bits masked off): the
     * parquet file size for a parquet-format partition, or the last-modifying seqTxn for a native
     * one. Distinct from {@link #getPartitionTableVersion()}, which versions the partition list.
     */
    public long getPartitionVersion(int partitionIndex) {
        return getPartitionVersionByRawIndex(partitionIndex * LONGS_PER_TX_ATTACHED_PARTITION);
    }

    /**
     * Returns the fourth word of the partition's entry as {@code _txn} stores it: the flag bits and,
     * under them, the file size of a Parquet partition, the geometry pointer of a composite one, or
     * the last-modifying seqTxn of any other native one. Every commit that changes the files of a WAL
     * table's partition in place changes this word, so it serves as an opaque change signal. Compare
     * it for equality only.
     */
    public long getPartitionVersionWord(int partitionIndex) {
        return attachedPartitions.getQuick(partitionIndex * LONGS_PER_TX_ATTACHED_PARTITION + PARTITION_VERSION_OFFSET);
    }

    public long getRecordSize() {
        return size;
    }

    public long getRowCount() {
        return transientRowCount + fixedRowCount;
    }

    public long getSeqTxn() {
        return seqTxn;
    }

    public int getSymbolColumnCount() {
        return symbolColumnCount;
    }

    public int getSymbolValueCount(int i) {
        return symbolCountSnapshot.get(i);
    }

    public int getTimestampType() {
        return timestampType;
    }

    public long getTransientRowCount() {
        return transientRowCount;
    }

    public long getTruncateVersion() {
        return truncateVersion;
    }

    public long getTxn() {
        return txn;
    }

    public long getVersion() {
        return version;
    }

    public boolean hasAnyDelta() {
        return partitionDeltaCount > 0;
    }

    public boolean hasAnyDeltaActive() {
        return partitionDeltaActiveCount > 0;
    }

    public boolean hasCompositePartitions() {
        for (int i = 0, n = attachedPartitions.size(); i < n; i += LONGS_PER_TX_ATTACHED_PARTITION) {
            if (isPartitionCompositeByRawIndex(i)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns whether any partition is Delta-active or contains Delta data.
     */
    public boolean hasDeltaState() {
        if (hasAnyDelta()) {
            return true;
        }
        for (int i = 0, n = getPartitionCount(); i < n; i++) {
            if (isPartitionDeltaActive(i)) {
                return true;
            }
        }
        return false;
    }

    @TestOnly
    public static long getBodyChecksumFallbackCount() {
        return bodyChecksumFallbackCount;
    }

    @TestOnly
    public static void resetBodyChecksumFallbackCount() {
        bodyChecksumFallbackCount = 0;
    }

    public boolean hasParquetPartitions() {
        for (int i = 0, n = attachedPartitions.size(); i < n; i += LONGS_PER_TX_ATTACHED_PARTITION) {
            if (isPartitionParquetByRawIndex(i)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Exclusive upper timestamp bound of the highest attached read-only partition, or
     * {@link SeqTxnTracker#READ_ONLY_PARTITION_CEIL_NONE} when no attached partition is read-only.
     * Any timestamp {@code >= ceil} lands strictly past every read-only partition.
     */
    public long getMaxReadOnlyPartitionCeil() {
        for (int i = attachedPartitions.size() - LONGS_PER_TX_ATTACHED_PARTITION; i >= 0; i -= LONGS_PER_TX_ATTACHED_PARTITION) {
            if (isPartitionReadOnlyByRawIndex(i)) {
                return getNextLogicalPartitionTimestamp(attachedPartitions.getQuick(i + PARTITION_TS_OFFSET));
            }
        }
        return SeqTxnTracker.READ_ONLY_PARTITION_CEIL_NONE;
    }

    public boolean hasReadOnlyPartitions() {
        return getMaxReadOnlyPartitionCeil() != SeqTxnTracker.READ_ONLY_PARTITION_CEIL_NONE;
    }

    /**
     * Whether a partition carries a remote copy or a seal stamp: local evidence that cold storage
     * holds objects keyed by this table's seqTxns.
     */
    public boolean hasUploadedPartitions() {
        for (int i = 0, n = getPartitionCount(); i < n; i++) {
            if ((getPartitionOffset3(i * LONGS_PER_TX_ATTACHED_PARTITION) & (PARTITION_REMOTE_BIT | PARTITION_SEAL_STAMP_BIT)) != 0) {
                return true;
            }
        }
        return false;
    }

    public void initPartitionBy(int timestampType, int partitionBy) {
        this.timestampType = timestampType;
        this.partitionBy = partitionBy;
        this.partitionFloorMethod = PartitionBy.getPartitionFloorMethod(timestampType, partitionBy);
        this.partitionCeilMethod = PartitionBy.getPartitionCeilMethod(timestampType, partitionBy);

        if (!PartitionBy.isPartitioned(partitionBy)) {
            // Add transient row count as the only partition in attached partitions list
            partitionDeltaCount = 0;
            partitionDeltaActiveCount = 0;
            attachedPartitions.setPos(LONGS_PER_TX_ATTACHED_PARTITION);
            initPartitionAt(0, DEFAULT_PARTITION_TIMESTAMP, transientRowCount, -1L);
        }
    }

    public void initRO(MemoryMR txnFile) {
        requireInitialChecksumVerification();
        this.roTxMemBase = txnFile;
    }

    public boolean isLagOrdered() {
        return lagOrdered;
    }

    /**
     * Whether the newest partition is frozen: read-only, so the writer appends nothing more to it, and with no WAL LAG
     * parked in its files past the committed rows. Its files then hold exactly the rows {@code _txn} records, as an
     * older partition's do, so a copy built off a reader snapshot misses nothing.
     */
    public boolean isLastPartitionFrozen() {
        final int partitionCount = getPartitionCount();
        return partitionCount > 0
                && isPartitionReadOnly(partitionCount - 1)
                && lagRowCount == 0
                && lagTxnCount == 0;
    }

    /**
     * Whether every folder from {@code lo} to the newest one is read-only, with the newest one frozen as
     * {@link #isLastPartitionFrozen()} requires. A seal folds the newest logical partition into one folder, but a copy
     * of the whole run misses nothing only when none of its folders takes rows.
     */
    public boolean isLastPartitionRunFrozen(int lo) {
        if (lo < 0 || !isLastPartitionFrozen()) {
            return false;
        }
        for (int i = lo, n = getPartitionCount() - 1; i < n; i++) {
            if (!isPartitionReadOnly(i)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether every folder from {@code lo} to the newest one carries a conversion licence, with no WAL LAG parked in the
     * newest one. A licence lapses at the first write of the rows it covers, so while it holds, the run's files hold
     * exactly the rows {@code _txn} records, as a frozen run's do (see {@link #isLastPartitionRunFrozen}), and a copy
     * built off a reader snapshot misses nothing. A storage policy licenses the newest partition of a WAL table, whose
     * every write stamps the rows it changes.
     */
    public boolean isLastPartitionRunLicensed(int lo) {
        final int partitionCount = getPartitionCount();
        if (lo < 0 || lo >= partitionCount || lagRowCount != 0 || lagTxnCount != 0) {
            return false;
        }
        for (int i = lo; i < partitionCount; i++) {
            if (!isPartitionConversionLicensed(i)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the rows of each designated timestamp of this plain native partition are in the order of the table's
     * current dedup keys, see {@link #PARTITION_DEDUP_SORTED_BIT}. Always false for a parquet or composite partition.
     */
    public boolean isPartitionDedupSorted(int i) {
        return isPartitionDedupSortedByRawIndex(i * LONGS_PER_TX_ATTACHED_PARTITION);
    }

    public boolean isPartitionDedupSortedByRawIndex(int indexRaw) {
        if (writerVersion < TX_WRITER_VERSION_DEDUP_SORT || isPartitionParquetByRawIndex(indexRaw)) {
            return false;
        }
        // getPartitionOffset3 folds the legacy all-ones word, which has bit 57 set, to 0.
        final long word = getPartitionOffset3(indexRaw);
        return (word & PARTITION_DEDUP_SORTED_BIT) != 0 && (word & PARTITION_COMPOSITE_FLAG) == 0;
    }

    public boolean isPartitionDeltaActive(int i) {
        return isPartitionDeltaActiveByRawIndex(i * LONGS_PER_TX_ATTACHED_PARTITION);
    }

    public boolean isPartitionDeltaActiveByPartitionTimestamp(long ts) {
        int indexRaw = findAttachedPartitionRawIndexByLoTimestamp(ts);
        if (indexRaw > -1) {
            return isPartitionDeltaActiveByRawIndex(indexRaw);
        }
        return false;
    }

    public boolean isPartitionDeltaActiveByRawIndex(int indexRaw) {
        return (getPartitionOffset3(indexRaw) & PARTITION_DELTA_WRITE_BIT) != 0;
    }

    /**
     * Whether {@code _txn} is mapped: not before {@code ofRO()}, or after {@link #close()}.
     */
    public boolean isOpen() {
        return roTxMemBase != null && roTxMemBase.isOpen();
    }

    /**
     * The {@code _geometry.<generation>} file a slot-3 geometry pointer names.
     */
    public static int geometryGeneration(long geometryRef) {
        return (int) ((geometryRef & PARTITION_GEOMETRY_GENERATION_MASK) >>> PARTITION_GEOMETRY_GENERATION_BIT_OFFSET);
    }

    public static long geometryOffset(long geometryRef) {
        return (geometryRef & PARTITION_GEOMETRY_OFFSET_MASK) << PARTITION_GEOMETRY_OFFSET_UNIT_SHIFT;
    }

    /**
     * Whether the {@code _txn} image of {@code size} bytes at {@code addr} lists the partition version, in the area
     * its version word selects. The partition table is sorted by timestamp, as {@link TxWriter} keeps it. An image
     * too short for that area, or whose partition table is not a whole number of entries, counts as listing it.
     */
    public static boolean imageListsPartition(long addr, long size, long partitionTimestamp, long partitionNameTxn) {
        if (size < TX_BASE_HEADER_SIZE) {
            return true;
        }
        final boolean isA = (Unsafe.getUnsafe().getLong(addr + TX_BASE_OFFSET_VERSION_64) & 1) == 0;
        final long baseOffset = Unsafe.getUnsafe().getInt(addr + (isA ? TX_BASE_OFFSET_A_32 : TX_BASE_OFFSET_B_32));
        final int symbolsSize = Unsafe.getUnsafe().getInt(addr + (isA ? TX_BASE_OFFSET_SYMBOLS_SIZE_A_32 : TX_BASE_OFFSET_SYMBOLS_SIZE_B_32));
        final int partitionsSize = Unsafe.getUnsafe().getInt(addr + (isA ? TX_BASE_OFFSET_PARTITIONS_SIZE_A_32 : TX_BASE_OFFSET_PARTITIONS_SIZE_B_32));
        final long lo = baseOffset + getPartitionTableSizeOffset(symbolsSize / Long.BYTES) + Integer.BYTES;
        final int entryBytes = LONGS_PER_TX_ATTACHED_PARTITION * Long.BYTES;
        if (baseOffset < 0 || symbolsSize < 0 || partitionsSize < 0 || partitionsSize % entryBytes != 0 || lo + partitionsSize > size) {
            return true;
        }
        // Lower bound: the first entry whose timestamp is not below the one sought.
        final long tableAddr = addr + lo;
        int low = 0;
        int high = partitionsSize / entryBytes;
        while (low < high) {
            final int mid = (low + high) >>> 1;
            if (Unsafe.getUnsafe().getLong(tableAddr + (long) mid * entryBytes + PARTITION_TS_OFFSET * Long.BYTES) < partitionTimestamp) {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        for (long p = tableAddr + (long) low * entryBytes, hi = tableAddr + partitionsSize;
             p < hi && Unsafe.getUnsafe().getLong(p + PARTITION_TS_OFFSET * Long.BYTES) == partitionTimestamp;
             p += entryBytes) {
            if (Unsafe.getUnsafe().getLong(p + PARTITION_NAME_TX_OFFSET * Long.BYTES) == partitionNameTxn) {
                return true;
            }
        }
        return false;
    }

    /**
     * Packs a slot-3 geometry pointer from its components.
     *
     * @param byteOffset must be 8-byte aligned, as every real geometry record start is
     */
    @TestOnly
    public static long packGeometryRef(int generation, long byteOffset) {
        assert generation >= 0 && generation <= PARTITION_GEOMETRY_MAX_GENERATION : "generation out of range";
        assert (byteOffset & ((1L << PARTITION_GEOMETRY_OFFSET_UNIT_SHIFT) - 1)) == 0 : "byteOffset must be 8-byte aligned";
        final long packedOffset = byteOffset >>> PARTITION_GEOMETRY_OFFSET_UNIT_SHIFT;
        assert (packedOffset & ~PARTITION_GEOMETRY_OFFSET_MASK) == 0 : "byteOffset out of range";
        return PARTITION_COMPOSITE_FLAG
                | ((long) generation << PARTITION_GEOMETRY_GENERATION_BIT_OFFSET)
                | packedOffset;
    }

    public long getGeometryRef(int partitionIndex) {
        final int rawIndex = partitionIndex * LONGS_PER_TX_ATTACHED_PARTITION;
        if (!isPartitionCompositeByRawIndex(rawIndex)) {
            // -1 is the "no committed geometry record yet" sentinel that starts a chain at offset 0 of the first
            // generation with no file in the directory - see PartitionGeometry#publish.
            return -1L;
        }
        // Strip the flags that are not ours - REMOTE and SEQ_TXN_VALID share this word - so a ref only
        // ever carries COMPOSITE, its generation and its offset.
        return getPartitionOffset3(rawIndex)
                & (PARTITION_COMPOSITE_FLAG | PARTITION_GEOMETRY_GENERATION_MASK | PARTITION_GEOMETRY_OFFSET_MASK);
    }

    /**
     * Whether the partition is composite - has a {@code _geometry} record to resolve.
     */
    public boolean isPartitionComposite(int partitionIndex) {
        return isPartitionCompositeByRawIndex(partitionIndex * LONGS_PER_TX_ATTACHED_PARTITION);
    }

    public boolean isPartitionCompositeByRawIndex(int indexRaw) {
        if (isPartitionParquetByRawIndex(indexRaw) || isPartitionParquetGeneratedByRawIndex(indexRaw)) {
            return false;
        }
        // getPartitionOffset3 folds the cleared 0L/-1L sentinels to 0, so a legacy all-ones word
        // (which has bit 61 set) never reads as composite.
        return (getPartitionOffset3(indexRaw) & PARTITION_COMPOSITE_FLAG) != 0;
    }

    /**
     * Whether a storage policy licensed TO PARQUET of the partition's current rows, see
     * {@link #PARTITION_CONVERSION_LICENCE_BIT}.
     */
    public boolean isPartitionConversionLicensed(int i) {
        // getPartitionOffset3 folds the legacy all-ones word, which has bit 56 set, to 0.
        return (getPartitionOffset3(i * LONGS_PER_TX_ATTACHED_PARTITION) & PARTITION_CONVERSION_LICENCE_BIT) != 0;
    }

    public boolean isPartitionParquet(int i) {
        return isPartitionParquetByRawIndex(i * LONGS_PER_TX_ATTACHED_PARTITION);
    }

    public boolean isPartitionParquetByPartitionTimestamp(long ts) {
        int indexRaw = findAttachedPartitionRawIndexByLoTimestamp(ts);
        if (indexRaw > -1) {
            return isPartitionParquetByRawIndex(indexRaw);
        }
        return false;
    }

    public boolean isPartitionParquetByRawIndex(int indexRaw) {
        return checkPartitionOptionBit(indexRaw, PARTITION_MASK_PARQUET_FORMAT_BIT_OFFSET);
    }

    public boolean isPartitionParquetGenerated(int i) {
        return isPartitionParquetGeneratedByRawIndex(i * LONGS_PER_TX_ATTACHED_PARTITION);
    }

    public boolean isPartitionReadOnly(int i) {
        return isPartitionReadOnlyByRawIndex(i * LONGS_PER_TX_ATTACHED_PARTITION);
    }

    public boolean isPartitionReadOnlyByPartitionTimestamp(long ts) {
        int indexRaw = findAttachedPartitionRawIndexByLoTimestamp(ts);
        if (indexRaw > -1) {
            return isPartitionReadOnlyByRawIndex(indexRaw);
        }
        return false;
    }

    public boolean isPartitionReadOnlyByRawIndex(int indexRaw) {
        return checkPartitionOptionBit(indexRaw, PARTITION_MASK_READ_ONLY_BIT_OFFSET);
    }

    public boolean isPartitionRemote(int i) {
        return isPartitionRemoteByRawIndex(i * LONGS_PER_TX_ATTACHED_PARTITION);
    }

    public boolean isPartitionRemoteByPartitionTimestamp(long ts) {
        int indexRaw = findAttachedPartitionRawIndexByLoTimestamp(ts);
        if (indexRaw > -1) {
            return isPartitionRemoteByRawIndex(indexRaw);
        }
        return false;
    }

    public boolean isPartitionRemoteByRawIndex(int indexRaw) {
        return (getPartitionOffset3(indexRaw) & PARTITION_REMOTE_BIT) != 0;
    }

    public boolean isPartitionRemotelyServed(int i) {
        return isPartitionParquet(i) && !isPartitionParquetGenerated(i) && isPartitionRemote(i);
    }

    /**
     * Whether a PARTITION_SEAL stamped the partition, so that it holds exactly the rows at its stamp:
     * the native seqTxn, or for a parquet partition the {@code _pm} base seqTxn.
     */
    public boolean isPartitionSealStamped(int i) {
        // getPartitionOffset3 folds the legacy all-ones word, which has bit 58 set, to 0.
        return (getPartitionOffset3(i * LONGS_PER_TX_ATTACHED_PARTITION) & PARTITION_SEAL_STAMP_BIT) != 0;
    }

    /**
     * Copies all _txn values from the given reader.
     */
    public void loadAllFrom(TxReader srcReader) {
        // The following three fields are temporary fields used when reading mmapped _txn file,
        // so they're not mandatory to copy. Yet, we include them for the sake of copy completeness.
        this.baseOffset = srcReader.baseOffset;
        this.size = srcReader.size;
        this.attachedPartitionsSize = srcReader.attachedPartitionsSize;

        this.partitionBy = srcReader.partitionBy;
        this.partitionFloorMethod = srcReader.partitionFloorMethod;
        this.partitionCeilMethod = srcReader.partitionCeilMethod;

        this.version = srcReader.version;
        this.symbolsSize = srcReader.symbolsSize;
        this.partitionSegmentSize = srcReader.partitionSegmentSize;

        this.txn = srcReader.txn;
        this.transientRowCount = srcReader.transientRowCount;
        this.fixedRowCount = srcReader.fixedRowCount;
        this.minTimestamp = srcReader.minTimestamp;
        this.maxTimestamp = srcReader.maxTimestamp;
        this.structureVersion = srcReader.structureVersion;
        this.dataVersion = srcReader.dataVersion;
        this.partitionTableVersion = srcReader.partitionTableVersion;
        this.geometryVersion = srcReader.geometryVersion;
        this.writerVersion = srcReader.writerVersion;
        this.columnVersion = srcReader.columnVersion;
        this.truncateVersion = srcReader.truncateVersion;
        this.seqTxn = srcReader.seqTxn;
        this.lagRowCount = srcReader.lagRowCount;
        this.lagMinTimestamp = srcReader.lagMinTimestamp;
        this.lagMaxTimestamp = srcReader.lagMaxTimestamp;
        this.activePartitionLastCommitMicros = srcReader.activePartitionLastCommitMicros;
        this.activePartitionLastCommitSeconds = srcReader.activePartitionLastCommitSeconds;
        this.lagOrdered = srcReader.lagOrdered;
        this.lagTxnCount = srcReader.lagTxnCount;
        this.symbolColumnCount = srcReader.symbolColumnCount;

        symbolCountSnapshot.clear();
        symbolCountSnapshot.addAll(srcReader.symbolCountSnapshot);

        attachedPartitions.clear();
        attachedPartitions.addAll(srcReader.attachedPartitions);
        partitionDeltaCount = srcReader.partitionDeltaCount;
        partitionDeltaActiveCount = srcReader.partitionDeltaActiveCount;
    }

    public TxReader ofRO(@Transient LPSZ path, int timestampType, int partitionBy) {
        clear();
        try {
            openTxnFile(ff, path);
            initPartitionBy(timestampType, partitionBy);
        } catch (Throwable e) {
            close();
            throw e;
        }
        return this;
    }

    @Override
    public String toString() {
        // Used for debugging, don't use Misc.getThreadLocalSink() to not mess with other debugging values
        TimestampDriver timestampDriver = ColumnType.getTimestampDriver(timestampType);
        StringSink sink = new StringSink();
        sink.put("{");
        sink.put("txn: ").put(txn);
        sink.put(", attachedPartitions: [");
        for (int i = 0; i < attachedPartitions.size(); i += LONGS_PER_TX_ATTACHED_PARTITION) {
            long timestamp = getPartitionTimestampByIndex(i / LONGS_PER_TX_ATTACHED_PARTITION);
            long rowCount = attachedPartitions.getQuick(i + PARTITION_MASKED_SIZE_OFFSET) & PARTITION_SIZE_MASK;

            if (i / LONGS_PER_TX_ATTACHED_PARTITION == getPartitionCount()) {
                rowCount = transientRowCount;
            }

            long nameTxn = getPartitionNameTxnByRawIndex(i);
            long parquetSize = getPartitionVersionByRawIndex(i);

            if (i > 0) {
                sink.put(",");
            }
            sink.put("\n{ts: '");

            timestampDriver.append(sink, timestamp);
            sink.put("', rowCount: ").put(rowCount);
            sink.put(", nameTxn: ").put(nameTxn);
            if (isPartitionParquet(i / LONGS_PER_TX_ATTACHED_PARTITION)) {
                sink.put(", parquetSize: ").put(parquetSize);
            }
            if (isPartitionReadOnlyByRawIndex(i)) {
                sink.put(", readOnly=true");
            }
            sink.put("}");
        }
        sink.put("\n], transientRowCount: ").put(transientRowCount);
        sink.put(", fixedRowCount: ").put(fixedRowCount);
        sink.put(", minTimestamp: '");
        timestampDriver.append(sink, minTimestamp);
        sink.put("', maxTimestamp: '");
        timestampDriver.append(sink, maxTimestamp);
        sink.put("', dataVersion: ").put(dataVersion);
        sink.put(", structureVersion: ").put(structureVersion);
        sink.put(", partitionTableVersion: ").put(partitionTableVersion);
        sink.put(", geometryVersion: ").put(geometryVersion);
        sink.put(", columnVersion: ").put(columnVersion);
        sink.put(", truncateVersion: ").put(truncateVersion);
        sink.put(", seqTxn: ").put(seqTxn);
        sink.put(", symbolColumnCount: ").put(symbolColumnCount);
        sink.put(", lagRowCount: ").put(lagRowCount);
        sink.put(", lagMinTimestamp: '");
        timestampDriver.append(sink, lagMinTimestamp);
        sink.put("', lagMaxTimestamp: '");
        timestampDriver.append(sink, lagMaxTimestamp);
        sink.put("', lagTxnCount: ").put(lagTxnCount);
        sink.put(", lagOrdered: ").put(lagOrdered);
        sink.put("}");
        return sink.toString();
    }

    public boolean unsafeLoadAll() {
        if (unsafeReadLiveAreaGeometry()) {
            final long selectedVersion = version;
            final int liveBaseOffset = baseOffset;
            final long liveSize = size;
            if (isInitialChecksumVerificationRequired) {
                // A prior row-count-only read or copied snapshot is not initial integrity validation.
                partitionTableVersion = -1;
                attachedPartitionsSize = -1;
            }
            if (unsafeMapArea(baseOffset, size)
                    && unsafeLoadAreaFields()
                    && (!isInitialChecksumVerificationRequired || unsafeVerifyBodyChecksum())) {
                Unsafe.loadFence();
                if (selectedVersion == unsafeReadVersion()) {
                    isInitialChecksumVerificationRequired = false;
                    return true;
                }
            } else {
                Unsafe.loadFence();
                if (selectedVersion == unsafeReadVersion()) {
                    // Stable version with a torn selected area: try the settled previous A/B record.
                    //noinspection NonAtomicOperationOnVolatileField
                    bodyChecksumFallbackCount++;
                    final boolean otherOk = unsafeLoadAndVerifyOtherArea(selectedVersion);
                    Unsafe.loadFence();
                    if (selectedVersion == unsafeReadVersion()) {
                        if (otherOk) {
                            return true;
                        }
                        clearData();
                        throw CairoException.critical(0)
                                .put("_txn body checksum mismatch in both A and B areas [baseOffset=").put(liveBaseOffset)
                                .put(", size=").put(liveSize)
                                .put(", version=").put(selectedVersion)
                                .put(']');
                    }
                }
            }
        }

        clearData();
        return false;
    }

    /**
     * Loads all fields, symbol counts and partitions for the area currently described by
     * {@link #baseOffset}/{@link #symbolsSize}/{@link #partitionSegmentSize}/{@link #size}/{@link #version}
     * into {@code this}. Returns {@code false} if the area fails its internal txn guard
     * (stored txn != version), which indicates a torn/garbage area.
     */
    private boolean unsafeLoadAreaFields() {
        txn = version;
        if (txn != getLong(TX_OFFSET_TXN_64)) {
            return false;
        }

        transientRowCount = getLong(TX_OFFSET_TRANSIENT_ROW_COUNT_64);
        fixedRowCount = getLong(TX_OFFSET_FIXED_ROW_COUNT_64);
        minTimestamp = getLong(TX_OFFSET_MIN_TIMESTAMP_64);
        maxTimestamp = getLong(TX_OFFSET_MAX_TIMESTAMP_64);
        dataVersion = getLong(TX_OFFSET_DATA_VERSION_64);
        structureVersion = getLong(TX_OFFSET_STRUCT_VERSION_64);
        final long prevPartitionTableVersion = partitionTableVersion;
        partitionTableVersion = getLong(TableUtils.TX_OFFSET_PARTITION_TABLE_VERSION_64);
        final long prevColumnVersion = this.columnVersion;
        columnVersion = unsafeReadColumnVersion();
        truncateVersion = getLong(TableUtils.TX_OFFSET_TRUNCATE_VERSION_64);
        seqTxn = getLong(TX_OFFSET_SEQ_TXN_64);
        geometryVersion = unsafeReadGeometryVersion();
        if (geometryVersion < 0) {
            return false;
        }
        writerVersion = unsafeReadWriterVersion(txn);
        symbolColumnCount = symbolsSize / Long.BYTES;
        lagRowCount = getInt(TX_OFFSET_LAG_ROW_COUNT_32);
        lagMinTimestamp = getLong(TX_OFFSET_LAG_MIN_TIMESTAMP_64);
        lagMaxTimestamp = getLong(TX_OFFSET_LAG_MAX_TIMESTAMP_64);
        // A binary that predates the active-partition stamp published the record when its writer stamp names an
        // earlier writer version. Such a binary also predates the conversion licence and keeps the licence bit when it
        // writes a partition's rows, so no licence of the record still covers the rows: the load drops them all. A
        // writer makes that durable: the first commit after it opens writes the whole partition table, and a swap
        // around an open transaction drops them from the entries it copies, see TxWriter.commitPartitionRange().
        final boolean isLicenceStale = writerVersion < TX_WRITER_VERSION_ACTIVE_PARTITION;
        activePartitionLastCommitSeconds = isLicenceStale
                ? 0
                : unsafeReadActivePartitionLastCommitSeconds(txn);
        activePartitionLastCommitMicros = activePartitionLastCommitSecondsToMicros(activePartitionLastCommitSeconds);
        int lagTxnCountRaw = getInt(TX_OFFSET_LAG_TXN_COUNT_32);
        lagTxnCount = Math.abs(lagTxnCountRaw);
        lagOrdered = lagTxnCountRaw > -1;
        unsafeLoadSymbolCounts(symbolColumnCount);
        unsafeLoadPartitions(prevPartitionTableVersion, prevColumnVersion, partitionSegmentSize, isLicenceStale);
        return true;
    }

    /**
     * Points the geometry at the other A/B area (the previous commit) and loads and verifies it: the fallback
     * when the selected area is torn under a stable version. Forces a full partition reload, since the failed
     * load may have left the partition list partial. Returns true only if the other area loads and its body
     * checksum matches, or its stamp is absent or stale. Call it only after confirming the version is stable,
     * so the other area is the settled previous commit, not one the writer is writing.
     */
    private boolean unsafeLoadAndVerifyOtherArea(long selectedVersion) {
        // Recovering the previous area does not validate the live one. Keep checking until a stable,
        // valid live record loads, even if the fallback itself succeeds.
        requireInitialChecksumVerification();
        // The selected area used slot (selectedVersion & 1); the prior commit lives in the opposite slot
        // and carries selectedVersion - 1. Re-point geometry at it.
        boolean otherIsA = (selectedVersion & 1) != 0;
        long otherBaseOffset = otherIsA ? roTxMemBase.getInt(TX_BASE_OFFSET_A_32) : roTxMemBase.getInt(TX_BASE_OFFSET_B_32);
        int otherSymbolsSize = otherIsA ? roTxMemBase.getInt(TX_BASE_OFFSET_SYMBOLS_SIZE_A_32) : roTxMemBase.getInt(TX_BASE_OFFSET_SYMBOLS_SIZE_B_32);
        int otherPartitionSegmentSize = otherIsA ? roTxMemBase.getInt(TX_BASE_OFFSET_PARTITIONS_SIZE_A_32) : roTxMemBase.getInt(TX_BASE_OFFSET_PARTITIONS_SIZE_B_32);
        long otherSize = calculateTxRecordSize(otherSymbolsSize, otherPartitionSegmentSize);
        // The load mapped the file only up to the end of the live area. Once a table has enough partitions,
        // the previous area lies past it, so map it too: skipping it would call an intact record torn.
        if (!unsafeMapArea(otherBaseOffset, otherSize)) {
            return false;
        }

        baseOffset = (int) otherBaseOffset;
        symbolsSize = otherSymbolsSize;
        partitionSegmentSize = otherPartitionSegmentSize;
        size = otherSize;
        // The prior commit's txn equals its version (selectedVersion - 1); unsafeLoadAreaFields uses `version`
        // for its stored-txn guard.
        version = selectedVersion - 1;
        // Force a full partition reload: the failed primary load may have left attachedPartitions partial.
        partitionTableVersion = -1;
        attachedPartitionsSize = -1;

        return unsafeLoadAreaFields() && unsafeVerifyBodyChecksum();
    }

    /**
     * Verifies the complete commit-immutable body on first open and A/B fallback. Live reader reloads
     * use the transaction publication protocol without continuous corruption detection.
     * {@link #unsafeIsLiveAreaTorn()} also performs full verification for explicit diagnosis.
     * <p>
     * A missing or stale stamp leaves the record unverified. A matching stamp names both this record and
     * its checksum coverage; a zero or mismatched checksum then means tearing, not legacy data.
     * <p>
     * Race-free with concurrent writers: every covered byte and the stamp changes only ahead of a version
     * bump, and the caller re-checks the version after this returns.
     */
    private boolean unsafeVerifyBodyChecksum() {
        // The stamp decides. If it does not name this record, no checksum was written for it (a released
        // record), so the slot says nothing about it. If it does, a checksum was written, and a zero or wrong
        // slot is a torn write.
        if (!unsafeChecksumStampNamesThisRecord(baseOffset, roTxMemBase.getLong(baseOffset + TX_OFFSET_TXN_64))) {
            return true;
        }
        return roTxMemBase.getLong(baseOffset + TX_OFFSET_BODY_CHECKSUM_64) == calculateTxnBodyChecksum(
                roTxMemBase.addressOf(baseOffset),
                size,
                getPartitionTableSizeOffset(symbolColumnCount)
        );
    }

    /**
     * True when the checksum slot at {@code areaBaseOffset} was written for the record now occupying that
     * area. A released record never wrote the slot, see {@link TableUtils#TX_BODY_CHECKSUM_STAMP_XOR}.
     * <p>
     * 0 remains the "no stamp" sentinel for legacy and freshly reset records. One txn in 2^32 therefore
     * goes unverified, when its encoded stamp is zero.
     */
    private boolean unsafeChecksumStampNamesThisRecord(long areaBaseOffset, long areaTxn) {
        final int stamp = roTxMemBase.getInt(areaBaseOffset + TX_OFFSET_BODY_CHECKSUM_STAMP_32);
        return stamp != 0 && (stamp == ((int) areaTxn ^ TX_BODY_CHECKSUM_STAMP_XOR)
                || stamp == ((int) areaTxn ^ TX_BODY_CHECKSUM_LEGACY_STAMP_XOR));
    }

    /**
     * Diagnosis for a reader that has already given up: is the version-selected (live) A/B area of {@code _txn}
     * torn? True when that area fails its internal txn guard or its body checksum <i>under a version that does
     * not move across the check</i>, the standard {@link #unsafeLoadAll()} uses to tell genuine tearing
     * from a concurrent commit. A moving version means contention, and this returns false.
     * <p>
     * A torn live area is not a dead end for {@code unsafeLoadAll()}: it falls back to the intact previous area
     * and returns that. But the previous area carries the previous txn, which a live scoreboard refuses, so the
     * caller's retry loop cannot make progress and times out looking like contention. Callers use this on their
     * deadline path to name the corruption instead.
     * <p>
     * Touches none of the load state, so a caller may use it on an in-use reader. Like a load, it may grow the
     * mapping to reach the live area. The healthy path never calls it.
     */
    public boolean unsafeIsLiveAreaTorn() {
        final long selectedVersion = unsafeReadVersion();
        Unsafe.loadFence();

        final boolean isA = (selectedVersion & 1) == 0;
        final long areaBaseOffset = isA ? roTxMemBase.getInt(TX_BASE_OFFSET_A_32) : roTxMemBase.getInt(TX_BASE_OFFSET_B_32);
        final int areaSymbolsSize = isA ? roTxMemBase.getInt(TX_BASE_OFFSET_SYMBOLS_SIZE_A_32) : roTxMemBase.getInt(TX_BASE_OFFSET_SYMBOLS_SIZE_B_32);
        final int areaPartitionSegmentSize = isA ? roTxMemBase.getInt(TX_BASE_OFFSET_PARTITIONS_SIZE_A_32) : roTxMemBase.getInt(TX_BASE_OFFSET_PARTITIONS_SIZE_B_32);
        final long areaSize = calculateTxRecordSize(areaSymbolsSize, areaPartitionSegmentSize);

        final boolean intact;
        if (!unsafeMapArea(areaBaseOffset, areaSize)) {
            // The header's own geometry does not fit the file: torn, and not something to read further. The
            // file length decides, not this reader's mapping: a commit since the last load can move the live
            // area past the mapping, and that area is not torn.
            intact = false;
        } else if (roTxMemBase.getLong(areaBaseOffset + TX_OFFSET_TXN_64) != selectedVersion) {
            intact = false;
        } else if (unsafeReadGeometryVersion(areaBaseOffset, selectedVersion) < 0) {
            // The load path rejects a checksummed record whose geometry stamp names another txn; agree with it.
            intact = false;
        } else {
            // Explicit diagnosis checks the full body even after initial verification has completed.
            intact = !unsafeChecksumStampNamesThisRecord(areaBaseOffset, selectedVersion)
                    || roTxMemBase.getLong(areaBaseOffset + TX_OFFSET_BODY_CHECKSUM_64) == calculateTxnBodyChecksum(
                    roTxMemBase.addressOf(areaBaseOffset),
                    areaSize,
                    getPartitionTableSizeOffset(areaSymbolsSize / Long.BYTES)
            );
        }

        Unsafe.loadFence();
        // Only a mismatch under a stable version is tearing; if the version moved, a writer was mid-commit.
        return !intact && selectedVersion == unsafeReadVersion();
    }

    /**
     * Selects the version-selected area and maps it. Returns false when the version moves while its geometry
     * is read, and also when that geometry points past the end of the file, which only a crash leaves behind.
     */
    public boolean unsafeLoadBaseOffset() {
        return unsafeReadLiveAreaGeometry() && unsafeMapArea(baseOffset, size);
    }

    public long unsafeLoadRowCount() {
        if (unsafeLoadBaseOffset()) {
            txn = version;
            if (txn != getLong(TX_OFFSET_TXN_64)) {
                return -1;
            }

            final long prevPartitionTableVersion = partitionTableVersion;
            final long prevColumnVersion = this.columnVersion;
            // The partition table follows the symbol counts.
            symbolColumnCount = symbolsSize / Long.BYTES;
            unsafeLoadPartitions(
                    prevPartitionTableVersion,
                    prevColumnVersion,
                    partitionSegmentSize,
                    unsafeReadWriterVersion(txn) < TX_WRITER_VERSION_ACTIVE_PARTITION
            );
            transientRowCount = getLong(TX_OFFSET_TRANSIENT_ROW_COUNT_64);
            fixedRowCount = getLong(TX_OFFSET_FIXED_ROW_COUNT_64);

            Unsafe.loadFence();
            if (version == unsafeReadVersion()) {
                return getRowCount();
            }
        }

        clearData();
        return -1;
    }

    /**
     * The active-partition stamp of the record whose txn is {@code areaTxn}, which a writer version of at least
     * {@link TableUtils#TX_WRITER_VERSION_ACTIVE_PARTITION} must have published, see {@link #unsafeReadWriterVersion}.
     * Touches no load state.
     */
    private int unsafeReadActivePartitionLastCommitSeconds(long areaTxn) {
        return roTxMemBase.getInt((areaTxn & 1) == 0
                ? TX_BASE_OFFSET_ACTIVE_PARTITION_LAST_COMMIT_SECONDS_A_32
                : TX_BASE_OFFSET_ACTIVE_PARTITION_LAST_COMMIT_SECONDS_B_32);
    }

    public long unsafeReadColumnVersion() {
        return getLong(TX_OFFSET_COLUMN_VERSION_64);
    }

    private int unsafeReadGeometryVersion() {
        return unsafeReadGeometryVersion(baseOffset, txn);
    }

    /**
     * The geometry version of the record at {@code areaBaseOffset}, whose txn (equal to the version that
     * selects it, so also its A/B slot parity) is {@code areaTxn}. Returns -1 for a record that carries a
     * body-checksum stamp but whose base-header geometry slot does not name it: every publication of an
     * area stamps both, so that is tearing. Every other record yields a value in [0, Integer.MAX_VALUE], so a
     * negative result means tearing and nothing else. Touches no load state.
     */
    private int unsafeReadGeometryVersion(long areaBaseOffset, long areaTxn) {
        final boolean isA = (areaTxn & 1) == 0;
        final long geometryOffset = isA
                ? TX_BASE_OFFSET_GEOMETRY_VERSION_A_32
                : TX_BASE_OFFSET_GEOMETRY_VERSION_B_32;
        final long stampOffset = isA
                ? TX_BASE_OFFSET_GEOMETRY_VERSION_STAMP_A_32
                : TX_BASE_OFFSET_GEOMETRY_VERSION_STAMP_B_32;
        final int stamp = roTxMemBase.getInt(stampOffset);
        if (stamp != 0 && stamp == ((int) areaTxn ^ TX_GEOMETRY_VERSION_STAMP_XOR)) {
            return roTxMemBase.getInt(geometryOffset);
        }
        final int bodyStamp = roTxMemBase.getInt(areaBaseOffset + TX_OFFSET_BODY_CHECKSUM_STAMP_32);
        if (bodyStamp != 0 && bodyStamp == ((int) areaTxn ^ TX_BODY_CHECKSUM_STAMP_XOR)) {
            // A merged-format record must have a matching base-header geometry slot. Treat its absence as tearing.
            return -1;
        }
        // A pre-merge adaptive record has the legacy body-checksum stamp and no geometry field.
        if (bodyStamp != 0 && bodyStamp == ((int) areaTxn ^ TX_BODY_CHECKSUM_LEGACY_STAMP_XOR)) {
            return 0;
        }
        // A record without a stamp keeps geometryVersion in the legacy body slot, which only 10.1.0 writes. Older
        // releases never write [116,128), so their records hold stale bytes of an older, overlapping record there
        // (often -1, the low word of an unset lagMinTimestamp), and 10.1.0 copies whatever it loaded into every
        // later record. The value only keys the composite geometry cache, and the first commit moves it into the
        // stamped base-header slot, so fold a negative value to 0 instead of reading it as tearing.
        return Math.max(0, roTxMemBase.getInt(areaBaseOffset + TX_OFFSET_GEOMETRY_VERSION_32));
    }

    /**
     * Decodes the writer version that published the active A/B slot for {@code areaTxn}.
     * Returns {@code 0} when the slot's stamp does not match any known writer version (meaning an older
     * binary that does not write the stamp published this record).
     */
    private int unsafeReadWriterVersion(long areaTxn) {
        final boolean isA = (areaTxn & 1) == 0;
        return txnWriterVersion(
                areaTxn,
                roTxMemBase.getInt(isA ? TX_BASE_OFFSET_WRITER_STAMP_A_32 : TX_BASE_OFFSET_WRITER_STAMP_B_32)
        );
    }

    public int unsafeReadSymbolColumnCount() {
        return getInt(TX_OFFSET_MAP_WRITER_COUNT_32);
    }

    public int unsafeReadSymbolCount(int symbolIndex) {
        return getInt(TableUtils.getSymbolWriterIndexOffset(symbolIndex));
    }

    public int unsafeReadSymbolTransientCount(int symbolIndex) {
        return getInt(getSymbolWriterTransientIndexOffset(symbolIndex));
    }

    public long unsafeReadVersion() {
        return roTxMemBase.getLong(TX_BASE_OFFSET_VERSION_64);
    }

    private boolean checkPartitionOptionBit(int indexRaw, int bitOffset) {
        long maskedSize = attachedPartitions.getQuick(indexRaw + PARTITION_MASKED_SIZE_OFFSET);
        return ((maskedSize >>> bitOffset) & 1) == 1;
    }

    private int getInt(long readOffset) {
        assert readOffset + Integer.BYTES <= size : "offset " + readOffset + ", size " + size + ", txn=" + txn;
        return roTxMemBase.getInt(baseOffset + readOffset);
    }

    private long getLong(long readOffset) {
        assert readOffset + Long.BYTES <= size : "offset " + readOffset + ", size " + size + ", txn=" + txn;
        return roTxMemBase.getLong(baseOffset + readOffset);
    }

    private long getPartitionVersionByRawIndex(int partitionRawIndex) {
        final long word = attachedPartitions.getQuick(partitionRawIndex + PARTITION_VERSION_OFFSET);
        return isPartitionOffset3Cleared(word) ? -1L : (word & PARTITION_VERSION_VALUE_MASK);
    }

    private boolean isPartitionParquetGeneratedByRawIndex(int indexRaw) {
        return checkPartitionOptionBit(indexRaw, PARTITION_MASK_PARQUET_GENERATED_BIT_OFFSET);
    }

    private void openTxnFile(FilesFacade ff, LPSZ path) {
        long len = ff.length(path);
        // we check for length rather than file existence to account for possible delay
        // in FS updating its catalog under pressure. Logically, the size of TXN file
        // can never be less than the header. But async nature of FS updates have to be
        // accounted for.
        if (len >= TableUtils.TX_BASE_HEADER_SIZE) {
            // This method is called from constructor, and it's possible that
            // the code will run concurrently with table truncation. For that reason,
            // we must not rely on the file size but only assume that header is present.
            // The reload method will extend the file if needed.
            long size = TableUtils.TX_BASE_HEADER_SIZE;
            if (roTxMemBase == null) {
                roTxMemBase = Vm.getCMRInstance(ff, path, size, MemoryTag.MMAP_DEFAULT);
            } else {
                roTxMemBase.of(ff, path, ff.getPageSize(), size, MemoryTag.MMAP_DEFAULT);
            }
            return;
        }
        throw CairoException.fileNotFound()
                .put("could not open txn file [path=").put(path)
                .put(", len=").put(len)
                .put(", errno=").put(ff.errno())
                .put(']');
    }

    // A partition's offset-3 word as the load keeps it: with the legacy Delta flag normalized, and with no conversion
    // licence when isLicenceStale, see unsafeLoadAreaFields().
    private static long loadPartitionOffset3(long word, boolean isLicenceStale) {
        final long normalized = normalizePartitionVersion(word);
        return isLicenceStale ? dropConversionLicence(normalized) : normalized;
    }

    private static long normalizePartitionVersion(long word) {
        // Earlier Delta builds used bit 61, now reserved for composite geometry. The delta-write
        // gate distinguishes those catalogs from composite partitions without changing either payload.
        final long legacyDeltaFlags = PARTITION_DELTA_WRITE_BIT | PARTITION_COMPOSITE_FLAG;
        if (isPartitionOffset3Cleared(word) || (word & legacyDeltaFlags) != legacyDeltaFlags) {
            return word;
        }
        return (word & ~PARTITION_COMPOSITE_FLAG) | PARTITION_HAS_DELTA_BIT;
    }

    // Drops the licence of every entry this loads when isLicenceStale. An entry kept from an earlier load is one no record
    // since then has changed: the partition table version did not move, and only the last entry, which this reloads,
    // takes writes in place.
    private void unsafeLoadPartitions(
            long prevPartitionTableVersion,
            long prevColumnVersion,
            int partitionTableSize,
            boolean isLicenceStale
    ) {
        if (PartitionBy.isPartitioned(partitionBy)) {
            int txAttachedPartitionsSize = partitionTableSize / Long.BYTES;
            if (txAttachedPartitionsSize > 0) {
                if (prevPartitionTableVersion != partitionTableVersion || prevColumnVersion != columnVersion) {
                    attachedPartitions.clear();
                    partitionDeltaCount = 0;
                    partitionDeltaActiveCount = 0;
                    unsafeLoadPartitions0(0, txAttachedPartitionsSize, isLicenceStale);
                } else {
                    // A writer reload can discard an uncommitted tail without a version change.
                    if (partitionDeltaCount > 0 || partitionDeltaActiveCount > 0) {
                        for (int i = txAttachedPartitionsSize, n = attachedPartitions.size(); i < n; i += LONGS_PER_TX_ATTACHED_PARTITION) {
                            partitionDeltaCount -= getPartitionHasDeltaByRawIndex(i) ? 1 : 0;
                            partitionDeltaActiveCount -= isPartitionDeltaActiveByRawIndex(i) ? 1 : 0;
                        }
                    }
                    if (attachedPartitionsSize < txAttachedPartitionsSize) {
                        unsafeLoadPartitions0(
                                Math.max(attachedPartitionsSize - LONGS_PER_TX_ATTACHED_PARTITION, 0),
                                txAttachedPartitionsSize,
                                isLicenceStale
                        );
                    }
                }
                final int lastPartitionRawIndex = txAttachedPartitionsSize - LONGS_PER_TX_ATTACHED_PARTITION;
                final long partitionTableOffset = getPartitionTableSizeOffset(symbolColumnCount) + Integer.BYTES;
                // WAL appends can update the active partition's offset-1 flags and offset-3 word
                // without changing partitionTableVersion, so refresh them alongside the transient row count.
                partitionDeltaCount -= getPartitionHasDeltaByRawIndex(lastPartitionRawIndex) ? 1 : 0;
                partitionDeltaActiveCount -= isPartitionDeltaActiveByRawIndex(lastPartitionRawIndex) ? 1 : 0;
                attachedPartitions.setQuick(
                        lastPartitionRawIndex + PARTITION_VERSION_OFFSET,
                        loadPartitionOffset3(
                                getLong(partitionTableOffset + (lastPartitionRawIndex + PARTITION_VERSION_OFFSET) * Long.BYTES),
                                isLicenceStale
                        )
                );
                partitionDeltaCount += getPartitionHasDeltaByRawIndex(lastPartitionRawIndex) ? 1 : 0;
                partitionDeltaActiveCount += isPartitionDeltaActiveByRawIndex(lastPartitionRawIndex) ? 1 : 0;
                final int sizeOffset = lastPartitionRawIndex + PARTITION_MASKED_SIZE_OFFSET;
                final long mask = getLong(partitionTableOffset + 8L * sizeOffset) & PARTITION_FLAGS_MASK;
                attachedPartitions.setQuick(sizeOffset, mask | (transientRowCount & PARTITION_SIZE_MASK)); // preserve mask
                attachedPartitions.setPos(txAttachedPartitionsSize);
            } else {
                attachedPartitionsSize = 0;
                attachedPartitions.clear();
                partitionDeltaCount = 0;
                partitionDeltaActiveCount = 0;
            }
        } else {
            // If partitionBy is NONE, we have no partitions, but we still need to
            // have a single partition with transient row count.
            partitionDeltaCount = 0;
            partitionDeltaActiveCount = 0;
            attachedPartitions.setPos(LONGS_PER_TX_ATTACHED_PARTITION);
            initPartitionAt(0, DEFAULT_PARTITION_TIMESTAMP, transientRowCount, -1L);
            attachedPartitionsSize = 1;
        }
    }

    private void unsafeLoadPartitions0(int lo, int hi, boolean isLicenceStale) {
        final int previousSize = attachedPartitions.size();
        attachedPartitions.setPos(hi);
        final long baseOffset = getPartitionTableSizeOffset(symbolColumnCount) + Integer.BYTES;
        for (int i = lo; i < hi; i += LONGS_PER_TX_ATTACHED_PARTITION) {
            // An incremental load also replaces the former last partition.
            if (i < previousSize && getPartitionHasDeltaByRawIndex(i)) {
                partitionDeltaCount--;
            }
            if (i < previousSize && isPartitionDeltaActiveByRawIndex(i)) {
                partitionDeltaActiveCount--;
            }
            final long partitionOffset = baseOffset + (long) Long.BYTES * i;
            attachedPartitions.setQuick(i + PARTITION_TS_OFFSET, getLong(partitionOffset + Long.BYTES * PARTITION_TS_OFFSET));
            attachedPartitions.setQuick(i + PARTITION_MASKED_SIZE_OFFSET, getLong(partitionOffset + Long.BYTES * PARTITION_MASKED_SIZE_OFFSET));
            attachedPartitions.setQuick(i + PARTITION_NAME_TX_OFFSET, getLong(partitionOffset + Long.BYTES * PARTITION_NAME_TX_OFFSET));
            attachedPartitions.setQuick(
                    i + PARTITION_VERSION_OFFSET,
                    loadPartitionOffset3(getLong(partitionOffset + Long.BYTES * PARTITION_VERSION_OFFSET), isLicenceStale)
            );
            partitionDeltaCount += getPartitionHasDeltaByRawIndex(i) ? 1 : 0;
            partitionDeltaActiveCount += isPartitionDeltaActiveByRawIndex(i) ? 1 : 0;
        }
        attachedPartitionsSize = hi;
    }

    private void unsafeLoadSymbolCounts(int symbolMapCount) {
        symbolCountSnapshot.clear();
        // No need to call setSize here, file mapped beyond symbol section already
        // while reading attached partition count
        for (int i = 0; i < symbolMapCount; i++) {
            symbolCountSnapshot.add(getInt(TableUtils.getSymbolWriterIndexOffset(i)));
        }
    }

    /**
     * Extends the mapping to cover the A/B area at {@code [areaOffset, areaOffset + areaSize)}. Returns false,
     * mapping nothing, when the area overlaps the header or reaches a page that lies wholly past the end of
     * the file. The geometry comes from the header page, which a crash can make durable before the file grows
     * to hold the area, and a read-only mapping faults on the first touch of such a page. The tail of the last
     * page reads as zeros, as it always has. Only a growing mapping asks the file system for the length.
     */
    private boolean unsafeMapArea(long areaOffset, long areaSize) {
        if (areaOffset < TX_BASE_HEADER_SIZE || areaSize < TX_RECORD_HEADER_SIZE) {
            return false;
        }
        final long areaEnd = areaOffset + areaSize;
        if (areaEnd > roTxMemBase.size()) {
            if (areaEnd > Files.ceilPageSize(ff.length(roTxMemBase.getFd()))) {
                return false;
            }
            roTxMemBase.extend(areaEnd);
        }
        return true;
    }

    /**
     * Reads the version word and the geometry of the area it selects into {@link #version}, {@link #baseOffset},
     * {@link #symbolsSize}, {@link #partitionSegmentSize} and {@link #size}. Returns false when the version
     * moved while the geometry was read. Maps nothing: see {@link #unsafeMapArea(long, long)}.
     */
    private boolean unsafeReadLiveAreaGeometry() {
        version = unsafeReadVersion();
        Unsafe.loadFence();

        boolean isA = (version & 1) == 0;
        baseOffset = isA ? roTxMemBase.getInt(TX_BASE_OFFSET_A_32) : roTxMemBase.getInt(TX_BASE_OFFSET_B_32);
        symbolsSize = isA ? roTxMemBase.getInt(TX_BASE_OFFSET_SYMBOLS_SIZE_A_32) : roTxMemBase.getInt(TX_BASE_OFFSET_SYMBOLS_SIZE_B_32);
        partitionSegmentSize = isA ? roTxMemBase.getInt(TX_BASE_OFFSET_PARTITIONS_SIZE_A_32) : roTxMemBase.getInt(TX_BASE_OFFSET_PARTITIONS_SIZE_B_32);

        // Before mapping the area, check that values read are not dirty
        Unsafe.loadFence();
        if (unsafeReadVersion() != version) {
            return false;
        }

        size = calculateTxRecordSize(symbolsSize, partitionSegmentSize);
        return true;
    }

    // An offset-3 word without its conversion licence. A cleared word carries none: older binaries leave every bit set
    // in one.
    static long dropConversionLicence(long word) {
        return isPartitionOffset3Cleared(word) ? word : word & ~PARTITION_CONVERSION_LICENCE_BIT;
    }

    static int findPartitionRawIndex(LongList attachedPartitions, long partitionTimestamp) {
        return attachedPartitions.binarySearchBlock(LONGS_PER_TX_ATTACHED_PARTITION_MSB, partitionTimestamp, Vect.BIN_SEARCH_SCAN_UP);
    }

    static long getPartitionNameTxnByRawIndex(LongList attachedPartitions, int index) {
        return attachedPartitions.getQuick(index + PARTITION_NAME_TX_OFFSET);
    }

    static long getPartitionSizeByRawIndex(LongList attachedPartitions, int index) {
        return attachedPartitions.getQuick(index + PARTITION_MASKED_SIZE_OFFSET) & PARTITION_SIZE_MASK;
    }

    protected static boolean isPartitionOffset3Cleared(long word) {
        return word == -1L || word == 0L;
    }

    void clearData() {
        // Clearing a raced snapshot does not reopen the mapping or require another integrity scan.
        activePartitionLastCommitMicros = Numbers.LONG_NULL;
        activePartitionLastCommitSeconds = 0;
        baseOffset = 0;
        size = 0;
        partitionTableVersion = -1;
        geometryVersion = -1;
        attachedPartitionsSize = -1;
        attachedPartitions.clear();
        partitionDeltaCount = 0;
        partitionDeltaActiveCount = 0;
        version = -1;
        txn = -1;
        seqTxn = -1;
        writerVersion = 0;
    }

    protected int findAttachedPartitionRawIndex(long timestamp) {
        int indexRaw = findAttachedPartitionRawIndexByLoTimestamp(timestamp);
        if (indexRaw > -1L) {
            return indexRaw;
        }

        int prevIndexRaw = -indexRaw - 1 - LONGS_PER_TX_ATTACHED_PARTITION;
        if (prevIndexRaw < 0) {
            return -1;
        }
        long prevPartitionTimestamp = attachedPartitions.getQuick(prevIndexRaw + PARTITION_TS_OFFSET);
        if (getPartitionFloor(prevPartitionTimestamp) == getPartitionFloor(timestamp)) {
            return prevIndexRaw;
        }
        // Not found.
        return -1;
    }

    int findAttachedPartitionRawIndexByLoTimestamp(long ts) {
        // Start from the end, usually it will be last partition searched / appended
        return attachedPartitions.binarySearchBlock(LONGS_PER_TX_ATTACHED_PARTITION_MSB, ts, Vect.BIN_SEARCH_SCAN_UP);
    }

    protected long getPartitionOffset3(int rawIndex) {
        final long word = attachedPartitions.getQuick(rawIndex + PARTITION_VERSION_OFFSET);
        return isPartitionOffset3Cleared(word) ? 0L : word;
    }

    int getPartitionSquashCountByRawIndex(int indexRaw) {
        long partitionSizeMasked = attachedPartitions.getQuick(indexRaw + PARTITION_MASKED_SIZE_OFFSET);
        return (int) ((partitionSizeMasked >>> PARTITION_SQUASH_COUNTER_BIT_OFFSET) & PARTITION_SQUASH_COUNTER_MAX);
    }

    protected void initPartitionAt(int index, long partitionTimestampLo, long partitionSize, long partitionNameTxn) {
        attachedPartitions.setQuick(index + PARTITION_TS_OFFSET, partitionTimestampLo);
        attachedPartitions.setQuick(index + PARTITION_MASKED_SIZE_OFFSET, partitionSize & PARTITION_SIZE_MASK);
        attachedPartitions.setQuick(index + PARTITION_NAME_TX_OFFSET, partitionNameTxn);
        attachedPartitions.setQuick(index + PARTITION_VERSION_OFFSET, 0L);
    }

    /**
     * True when the loaded record carries a checksum stamp that names it, so the load verified its body
     * checksum rather than skipping it. A record without one loads unverified, as legacy records do.
     */
    protected boolean isLoadedRecordChecksumVerified() {
        return unsafeChecksumStampNamesThisRecord(baseOffset, txn);
    }

    protected void requireInitialChecksumVerification() {
        isInitialChecksumVerificationRequired = true;
    }

    protected void switchRecord(int readBaseOffset, long readRecordSize) {
        baseOffset = readBaseOffset;
        size = readRecordSize;
    }

    /**
     * Loads the record in the other A/B area, the one published just before the live record, in place of the
     * live record, which may be intact. Returns false when that record fails to load or its checksum does not
     * match; a record without a checksum stamp loads unverified, see {@link #isLoadedRecordChecksumVerified()}.
     * For an exclusive owner of the file only: it does not bracket the load with version checks.
     */
    protected boolean unsafeLoadPreviousArea() {
        return unsafeReadLiveAreaGeometry() && unsafeLoadAndVerifyOtherArea(version);
    }

    protected long unsafeReadFixedRowCount() {
        return getLong(TX_OFFSET_FIXED_ROW_COUNT_64);
    }

    protected int unsafeReadSymbolWriterIndexOffset(int denseSymbolIndex) {
        return getInt(TableUtils.getSymbolWriterIndexOffset(denseSymbolIndex));
    }
}
