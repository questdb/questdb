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

import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.Mutable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;

import java.io.Closeable;

/**
 * Codec and I/O for {@code _geometry.<generation>}, the per-PHYSICAL-PARTITION geometry file that lives inside the
 * partition's own directory.
 */
public class PartitionGeometryFile implements Closeable, Mutable {
    /**
     * Piece field value meaning "no claim": the piece's rows with equal designated timestamps are not known to be in
     * dedup key order. See {@link #PIECE_OFFSET_DEDUP_SORT_VERSION_64}.
     */
    public static final long DEDUP_SORT_VERSION_UNSET = -1;
    public static final int HEADER_SIZE = 56;
    /**
     * Record format with 48-byte pieces, written before the dedup sort version existed. {@link #read} widens its
     * pieces in memory to the current layout with {@link #DEDUP_SORT_VERSION_UNSET}; {@link #append} writes it only
     * when asked to, for a release that reads this format alone, and drops the dedup sort versions then.
     */
    public static final int LEGACY_MAGIC = 0x4D4F4547; // 'G','E','O','M'
    public static final int LEGACY_PIECE_SIZE = 48;
    public static final int MAGIC = 0x324F4547; // 'G','E','O','2'
    // Below TxReader's PARTITION_GEOMETRY_OFFSET_MASK's own reach (24 bits of 8-byte units = 128MB), on purpose:
    // PartitionGeometry.publish rotates to a fresh generation once a record would cross this, leaving headroom under
    public static final long MAX_FILE_SIZE = 100L * 1024 * 1024;
    /**
     * The smallest record a geometry file can hold, in either layout: a header and one legacy piece. A file shorter
     * than this holds no record a reader could name.
     */
    public static final int MIN_RECORD_SIZE = HEADER_SIZE + LEGACY_PIECE_SIZE;
    public static final int PIECE_SIZE = 56;
    /**
     * The table dedup version ({@code _meta} offset 64) whose keys sort the piece's rows within each designated
     * timestamp, in column id order with WAL apply's physical comparisons, or {@link #DEDUP_SORT_VERSION_UNSET}.
     */
    public static final int PIECE_OFFSET_DEDUP_SORT_VERSION_64 = 48;
    public static final int HEADER_OFFSET_CHECKSUM_64 = 32;
    public static final int HEADER_OFFSET_LAST_WRITE_MICROS_64 = 40;
    public static final int HEADER_OFFSET_LIVE_ROWS_64 = 24;
    public static final int HEADER_OFFSET_MAGIC_32 = 0;
    public static final int HEADER_OFFSET_PHYSICAL_ROWS_64 = 16;
    public static final int HEADER_OFFSET_PIECE_COUNT_32 = 4;
    public static final int HEADER_OFFSET_SEQ_TXN_64 = 48;
    public static final int HEADER_OFFSET_WRITER_TXN_64 = 8;
    public static final int PIECE_OFFSET_LAST_WRITE_MICROS_64 = 40;
    public static final int PIECE_OFFSET_ROW_COUNT_64 = 24;
    public static final int PIECE_OFFSET_ROW_OFFSET_64 = 16;
    public static final int PIECE_OFFSET_TS_HI_64 = 8;
    public static final int PIECE_OFFSET_TS_LO_64 = 0;
    public static final int PIECE_OFFSET_WRITER_TXN_64 = 32;
    // A record can never be larger than this.
    private static final int MAX_PIECE_COUNT = 1 << 20;
    private static final Log LOG = LogFactory.getLog(PartitionGeometryFile.class);
    private final int memoryTag;
    private long buf;
    private long bufCapacity;
    private int pieceCount;
    // On-disk size of the record read last: a legacy record is narrower than the in-memory layout.
    private long readRecordSize;

    /**
     * {@code memoryTag} should name the owning subsystem - {@code TableReader}, {@code TableWriter} or an
     * O3 job's own tag - not {@link MemoryTag#NATIVE_TABLE_READER} by default, so a leak or a memory-usage
     * report attributes this buffer to whoever actually holds it.
     */
    public PartitionGeometryFile(int memoryTag) {
        this.memoryTag = memoryTag;
    }

    public static long recordSize(int pieceCount) {
        return HEADER_SIZE + (long) PIECE_SIZE * pieceCount;
    }

    /**
     * Package-private rather than private: {@link ColumnPurgeOperator} deletes retired generations and has to name
     * them exactly the way {@link #append} and {@link #read} do - see COMPOSITE_PARTITIONS.md.
     */
    static LPSZ geometryFileName(Path partitionDir, int generation) {
        return partitionDir.concat(TableUtils.PARTITION_GEOMETRY_FILE_NAME).put('.').put(generation).$();
    }

    /**
     * Starts building a record in the scratch buffer.
     *
     * @param seqTxn the partition's last-modifying seqTxn, or -1 when unknown (non-WAL table)
     */
    public void beginRecord(long writerTxn, long seqTxn, int expectedPieceCount) {
        ensureCapacity(recordSize(Math.max(expectedPieceCount, 1)));
        pieceCount = 0;
        Unsafe.putInt(buf + HEADER_OFFSET_MAGIC_32, MAGIC);
        Unsafe.putLong(buf + HEADER_OFFSET_WRITER_TXN_64, writerTxn);
        Unsafe.putLong(buf + HEADER_OFFSET_SEQ_TXN_64, seqTxn);
        Unsafe.putLong(buf + HEADER_OFFSET_PHYSICAL_ROWS_64, 0);
        Unsafe.putLong(buf + HEADER_OFFSET_LIVE_ROWS_64, 0);
        // The scratch buffer is reused across records and ensureCapacity carries its old contents
        // forward, so a field left unset here inherits the previous record's value and the checksum
        // then blesses it.
        Unsafe.putLong(buf + HEADER_OFFSET_LAST_WRITE_MICROS_64, 0);
    }

    public void addPiece(
            long tsLo,
            long tsHi,
            long rowOffset,
            long rowCount,
            long writerTxn,
            long lastWriteMicros,
            long dedupSortVersion
    ) {
        ensureCapacity(recordSize(pieceCount + 1));
        final long p = buf + HEADER_SIZE + (long) PIECE_SIZE * pieceCount;
        Unsafe.putLong(p + PIECE_OFFSET_TS_LO_64, tsLo);
        Unsafe.putLong(p + PIECE_OFFSET_TS_HI_64, tsHi);
        Unsafe.putLong(p + PIECE_OFFSET_ROW_OFFSET_64, rowOffset);
        Unsafe.putLong(p + PIECE_OFFSET_ROW_COUNT_64, rowCount);
        // Which commit last moved this piece's bytes, and when. A KEEP carries the old pair forward.
        Unsafe.putLong(p + PIECE_OFFSET_WRITER_TXN_64, writerTxn);
        Unsafe.putLong(p + PIECE_OFFSET_LAST_WRITE_MICROS_64, lastWriteMicros);
        Unsafe.putLong(p + PIECE_OFFSET_DEDUP_SORT_VERSION_64, dedupSortVersion);
        pieceCount++;
    }

    /**
     * Appends the record built since {@link #beginRecord(long, long, int)} at {@code offset} of {@code
     * <partitionDir>/_geometry.<generation>}, creating the file when it does not exist, and syncs it per
     * {@code commitMode}. Returns the size the record takes on disk.
     *
     * @param isLegacyRecord write the {@link #LEGACY_MAGIC} format, which a release from before the dedup sort
     *                       version reads, dropping each piece's dedup sort version; the scratch buffer reads as
     *                       that record afterwards, with every dedup sort version unset
     */
    public long append(FilesFacade ff, Path partitionDir, int generation, long offset, int commitMode, boolean isLegacyRecord) {
        final int pieceSize;
        if (isLegacyRecord) {
            narrowToLegacyPieces();
            pieceSize = LEGACY_PIECE_SIZE;
        } else {
            Unsafe.putInt(buf + HEADER_OFFSET_MAGIC_32, MAGIC);
            pieceSize = PIECE_SIZE;
        }
        final long size = HEADER_SIZE + (long) pieceSize * pieceCount;
        Unsafe.putInt(buf + HEADER_OFFSET_PIECE_COUNT_32, pieceCount);
        Unsafe.putLong(buf + HEADER_OFFSET_CHECKSUM_64, checksum(buf, pieceCount, pieceSize));

        final int dirLen = partitionDir.size();
        long fd = -1;
        try {
            fd = TableUtils.openFileRWOrFail(ff, geometryFileName(partitionDir, generation), CairoConfiguration.O_NONE);
            if (ff.write(fd, buf, size, offset) != size) {
                throw CairoException.critical(ff.errno())
                        .put("could not append partition geometry [path=").put(partitionDir)
                        .put(", offset=").put(offset)
                        .put(", size=").put(size)
                        .put(']');
            }
            if (commitMode != CommitMode.NOSYNC) {
                ff.fsync(fd);
            }
        } finally {
            if (fd > -1) {
                ff.close(fd);
            }
            partitionDir.trimTo(dirLen);
            if (isLegacyRecord) {
                widenLegacyPieces(pieceCount);
            }
        }
        return size;
    }

    @Override
    public void clear() {
        pieceCount = 0;
    }

    @Override
    public void close() {
        if (buf != 0) {
            Unsafe.free(buf, bufCapacity, memoryTag);
            buf = 0;
            bufCapacity = 0;
        }
        pieceCount = 0;
    }

    public long getLastWriteMicros() {
        return Unsafe.getLong(buf + HEADER_OFFSET_LAST_WRITE_MICROS_64);
    }

    public long getLiveRows() {
        return Unsafe.getLong(buf + HEADER_OFFSET_LIVE_ROWS_64);
    }

    public long getPhysicalRows() {
        return Unsafe.getLong(buf + HEADER_OFFSET_PHYSICAL_ROWS_64);
    }

    public int getPieceCount() {
        return pieceCount;
    }

    public long getPieceDedupSortVersion(int index) {
        return getPieceLong(index, PIECE_OFFSET_DEDUP_SORT_VERSION_64);
    }

    public long getPieceRowCount(int index) {
        return getPieceLong(index, PIECE_OFFSET_ROW_COUNT_64);
    }

    public long getPieceLastWriteMicros(int index) {
        return getPieceLong(index, PIECE_OFFSET_LAST_WRITE_MICROS_64);
    }

    public long getPieceRowOffset(int index) {
        return getPieceLong(index, PIECE_OFFSET_ROW_OFFSET_64);
    }

    public long getPieceWriterTxn(int index) {
        return getPieceLong(index, PIECE_OFFSET_WRITER_TXN_64);
    }

    public long getPieceTimestampHi(int index) {
        return getPieceLong(index, PIECE_OFFSET_TS_HI_64);
    }

    public long getPieceTimestampLo(int index) {
        return getPieceLong(index, PIECE_OFFSET_TS_LO_64);
    }

    /**
     * The on-disk size of the record {@link #read} loaded last: a legacy record is narrower than
     * {@link #recordSize(int)} of its piece count.
     */
    public long getReadRecordSize() {
        return readRecordSize;
    }

    /**
     * The size the record built since {@link #beginRecord} takes on disk.
     */
    public long getRecordSize() {
        return recordSize(pieceCount);
    }

    public long getSeqTxn() {
        return Unsafe.getLong(buf + HEADER_OFFSET_SEQ_TXN_64);
    }

    public long getWriterTxn() {
        return Unsafe.getLong(buf + HEADER_OFFSET_WRITER_TXN_64);
    }

    public long readWriterTxn(FilesFacade ff, Path partitionDir, int generation, long offset) {
        final int dirLen = partitionDir.size();
        long fd = -1;
        try {
            fd = TableUtils.openRO(ff, geometryFileName(partitionDir, generation), LOG);
            ensureCapacity(HEADER_SIZE);
            if (ff.read(fd, buf, HEADER_SIZE, offset) != HEADER_SIZE) {
                throw CairoException.critical(ff.errno())
                        .put("could not read partition geometry header [path=").put(partitionDir)
                        .put(", offset=").put(offset)
                        .put(']');
            }
            final int magic = Unsafe.getInt(buf + HEADER_OFFSET_MAGIC_32);
            final int count = Unsafe.getInt(buf + HEADER_OFFSET_PIECE_COUNT_32);
            if (pieceSizeOf(magic) < 0 || count < 1 || count > MAX_PIECE_COUNT) {
                throw CairoException.critical(0)
                        .put("invalid partition geometry record [path=").put(partitionDir)
                        .put(", offset=").put(offset)
                        .put(", magic=").put(magic)
                        .put(", pieceCount=").put(count)
                        .put(']');
            }
            return Unsafe.getLong(buf + HEADER_OFFSET_WRITER_TXN_64);
        } finally {
            if (fd > -1) {
                ff.close(fd);
            }
            partitionDir.trimTo(dirLen);
        }
    }

    /**
     * Reads the record at {@code offset} of {@code <partitionDir>/_geometry.<generation>} into the scratch buffer.
     */
    public void read(FilesFacade ff, Path partitionDir, int generation, long offset) {
        final int dirLen = partitionDir.size();
        long fd = -1;
        try {
            fd = TableUtils.openRO(ff, geometryFileName(partitionDir, generation), LOG);
            ensureCapacity(HEADER_SIZE);
            if (ff.read(fd, buf, HEADER_SIZE, offset) != HEADER_SIZE) {
                final long fileSize = ff.length(fd);
                throw CairoException.critical(shortReadErrno(ff, fileSize, offset + HEADER_SIZE))
                        .put("could not read partition geometry header [path=").put(partitionDir)
                        .put(", offset=").put(offset)
                        .put(", fileSize=").put(fileSize)
                        .put(']');
            }
            final int magic = Unsafe.getInt(buf + HEADER_OFFSET_MAGIC_32);
            final int count = Unsafe.getInt(buf + HEADER_OFFSET_PIECE_COUNT_32);
            final int pieceSize = pieceSizeOf(magic);
            if (pieceSize < 0 || count < 1 || count > MAX_PIECE_COUNT) {
                throw CairoException.critical(0)
                        .put("invalid partition geometry record [path=").put(partitionDir)
                        .put(", offset=").put(offset)
                        .put(", magic=").put(magic)
                        .put(", pieceCount=").put(count)
                        .put(']');
            }
            final long size = HEADER_SIZE + (long) pieceSize * count;
            // Room for the widened in-memory layout of a legacy record too.
            ensureCapacity(recordSize(count));
            final long tail = size - HEADER_SIZE;
            if (ff.read(fd, buf + HEADER_SIZE, tail, offset + HEADER_SIZE) != tail) {
                final long fileSize = ff.length(fd);
                throw CairoException.critical(shortReadErrno(ff, fileSize, offset + size))
                        .put("could not read partition geometry pieces [path=").put(partitionDir)
                        .put(", offset=").put(offset)
                        .put(", pieceCount=").put(count)
                        .put(", fileSize=").put(fileSize)
                        .put(']');
            }
            final long stored = Unsafe.getLong(buf + HEADER_OFFSET_CHECKSUM_64);
            if (stored != checksum(buf, count, pieceSize)) {
                throw CairoException.critical(0)
                        .put("partition geometry checksum mismatch [path=").put(partitionDir)
                        .put(", offset=").put(offset)
                        .put(']');
            }
            if (pieceSize == LEGACY_PIECE_SIZE) {
                widenLegacyPieces(count);
            }
            pieceCount = count;
            readRecordSize = size;
        } finally {
            if (fd > -1) {
                ff.close(fd);
            }
            partitionDir.trimTo(dirLen);
        }
    }

    public void setLastWriteMicros(long micros) {
        Unsafe.putLong(buf + HEADER_OFFSET_LAST_WRITE_MICROS_64, micros);
    }

    public void setLiveRows(long liveRows) {
        Unsafe.putLong(buf + HEADER_OFFSET_LIVE_ROWS_64, liveRows);
    }

    public void setPhysicalRows(long physicalRows) {
        Unsafe.putLong(buf + HEADER_OFFSET_PHYSICAL_ROWS_64, physicalRows);
    }

    private static long checksum(long addr, int pieceCount, int pieceSize) {
        // Deliberately skips HEADER_OFFSET_CHECKSUM_64 itself.
        long h = 0xcbf29ce484222325L;
        h = mix(h, Unsafe.getInt(addr + HEADER_OFFSET_MAGIC_32));
        h = mix(h, pieceCount);
        h = mix(h, Unsafe.getLong(addr + HEADER_OFFSET_WRITER_TXN_64));
        h = mix(h, Unsafe.getLong(addr + HEADER_OFFSET_PHYSICAL_ROWS_64));
        h = mix(h, Unsafe.getLong(addr + HEADER_OFFSET_LIVE_ROWS_64));
        // The loop below starts at HEADER_SIZE, so a header field added after the checksum word is NOT
        // covered by it and has to be mixed in by hand.
        h = mix(h, Unsafe.getLong(addr + HEADER_OFFSET_LAST_WRITE_MICROS_64));
        h = mix(h, Unsafe.getLong(addr + HEADER_OFFSET_SEQ_TXN_64));
        for (long p = addr + HEADER_SIZE, lim = p + (long) pieceSize * pieceCount; p < lim; p += Long.BYTES) {
            h = mix(h, Unsafe.getLong(p));
        }
        return h;
    }

    /**
     * The piece entry size of a record with this magic, or -1 for an unknown magic.
     */
    private static int pieceSizeOf(int magic) {
        return switch (magic) {
            case MAGIC -> PIECE_SIZE;
            case LEGACY_MAGIC -> LEGACY_PIECE_SIZE;
            default -> -1;
        };
    }

    /**
     * The errno a read that returned fewer bytes than it asked for must carry, given the file's size and the size the
     * record needs it to have. A read stops short WITHOUT failing only when the file ends first: {@code Files.read}
     * loops over partial transfers and restarts on EINTR, returning early only at end of file, and Windows'
     * {@code ReadFile} fills the buffer unless it reaches the end of the file. Neither path sets errno, so
     * {@link FilesFacade#errno()} still carries whatever the calling thread last left there - and
     * {@code ColumnPurgeOperator.readGeometryGenerationFirstWriterTxn} classifies a geometry read by exactly that
     * value, reading non-zero as "the file could not be read at all, keep it and retry". A file too short for the
     * record is not unreadable, it is a file that does not verify: the record it would have to hold is not on disk,
     * so no reader can resolve it and the purge may reclaim its generation. Only when the bytes ARE on disk - or
     * when the size itself could not be read, which {@link FilesFacade#length(long)} reports as -1 - does the OS
     * errno mean anything here, and then it is the failing syscall's own.
     */
    private static int shortReadErrno(FilesFacade ff, long fileSize, long requiredSize) {
        return fileSize > -1 && fileSize < requiredSize ? 0 : ff.errno();
    }

    private static long mix(long h, long v) {
        h ^= v;
        h *= 0x100000001b3L;
        return h;
    }

    private void ensureCapacity(long capacity) {
        if (bufCapacity >= capacity) {
            return;
        }
        final long newCapacity = Math.max(capacity, Math.max(bufCapacity * 2, HEADER_SIZE + 8L * PIECE_SIZE));
        final long newBuf = Unsafe.malloc(newCapacity, memoryTag);
        if (buf != 0) {
            Vect.memcpy(newBuf, buf, bufCapacity);
            Unsafe.free(buf, bufCapacity, memoryTag);
        }
        buf = newBuf;
        bufCapacity = newCapacity;
    }

    private long getPieceLong(int index, int fieldOffset) {
        assert index > -1 && index < pieceCount;
        return Unsafe.getLong(buf + HEADER_SIZE + (long) PIECE_SIZE * index + fieldOffset);
    }

    /**
     * Packs the pieces of the record being built back to back in the legacy 48-byte layout, first piece first so no
     * source bytes are overwritten before they are moved, dropping their dedup sort versions, and stamps
     * {@link #LEGACY_MAGIC}. {@link #widenLegacyPieces} undoes it, with every dedup sort version unset.
     */
    private void narrowToLegacyPieces() {
        for (int p = 1; p < pieceCount; p++) {
            Vect.memmove(buf + HEADER_SIZE + (long) LEGACY_PIECE_SIZE * p, buf + HEADER_SIZE + (long) PIECE_SIZE * p, LEGACY_PIECE_SIZE);
        }
        Unsafe.putInt(buf + HEADER_OFFSET_MAGIC_32, LEGACY_MAGIC);
    }

    /**
     * Spreads {@code count} legacy 48-byte pieces, read back to back after the header, into the current layout,
     * last piece first so no source bytes are overwritten before they are moved. The buffer already has room for the
     * widened record.
     */
    private void widenLegacyPieces(int count) {
        for (int p = count - 1; p >= 0; p--) {
            final long src = buf + HEADER_SIZE + (long) LEGACY_PIECE_SIZE * p;
            final long dst = buf + HEADER_SIZE + (long) PIECE_SIZE * p;
            if (dst != src) {
                Vect.memmove(dst, src, LEGACY_PIECE_SIZE);
            }
            Unsafe.putLong(dst + PIECE_OFFSET_DEDUP_SORT_VERSION_64, DEDUP_SORT_VERSION_UNSET);
        }
        Unsafe.putInt(buf + HEADER_OFFSET_MAGIC_32, MAGIC);
    }
}
