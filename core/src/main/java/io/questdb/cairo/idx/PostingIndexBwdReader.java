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

package io.questdb.cairo.idx;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnVersionReader;
import io.questdb.cairo.EmptyRowCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.Nullable;

public class PostingIndexBwdReader extends AbstractPostingIndexReader {
    private static final int EF_BWD_MAX_BATCH_WORDS = 16;
    private static final int EF_BWD_SIMD_MIN_WORD_BITS = 16;
    private static final int EF_CHUNK_BATCH_SIZE = 512;
    private static final int MIN_BUFFER_CAPACITY = 4;
    private final ObjList<Cursor> freeCursors = new ObjList<>();
    private final ObjList<NullCursor> freeNullCursors = new ObjList<>();

    public PostingIndexBwdReader(
            CairoConfiguration configuration,
            Path path,
            CharSequence name,
            long columnNameTxn,
            long partitionTxn,
            long columnTop,
            RecordMetadata metadata,
            ColumnVersionReader columnVersionReader,
            long partitionTimestamp
    ) {
        of(configuration, path, name, columnNameTxn, partitionTxn, columnTop, metadata, columnVersionReader, partitionTimestamp);
    }

    public PostingIndexBwdReader(
            CairoConfiguration configuration,
            Path path,
            CharSequence name,
            long columnNameTxn,
            long partitionTxn,
            long columnTop,
            RecordMetadata metadata,
            ColumnVersionReader columnVersionReader,
            long partitionTimestamp,
            long pinnedTableTxn
    ) {
        setPinnedTableTxn(pinnedTableTxn);
        of(configuration, path, name, columnNameTxn, partitionTxn, columnTop, metadata, columnVersionReader, partitionTimestamp);
    }

    @Override
    public void close() {
        super.close();
        for (int i = 0, n = freeCursors.size(); i < n; i++) {
            freeCursors.getQuick(i).releaseResources();
        }
        Misc.clear(freeCursors);
        for (int i = 0, n = freeNullCursors.size(); i < n; i++) {
            freeNullCursors.getQuick(i).releaseResources();
        }
        Misc.clear(freeNullCursors);
    }

    @Override
    public RowCursor getCursor(int key, long minValue, long maxValue) {
        return getCursor(key, minValue, maxValue, null);
    }

    @Override
    public RowCursor getCursor(int key, long minValue, long maxValue, int[] requiredCoverColumns) {
        stampOperatingThread();
        reloadConditionally();

        // See PostingIndexFwdReader.getCursor: clamp the index-walked
        // upper bound to the picked chain entry's MAX_VALUE so dirty
        // (key, rowId) entries in .pv past the entry's coverage are
        // not surfaced. Implicit nulls (rows before columnTop) stay
        // clamped by columnTop only.
        long indexMaxValue = entryMaxValue >= 0 ? Math.min(maxValue, entryMaxValue) : maxValue;

        if (key == 0 && columnTop > 0 && minValue < columnTop) {
            if (key < keyCount) {
                openRequiredSidecars(requiredCoverColumns);
            }
            NullCursor nc;
            if (freeNullCursors.size() > 0) {
                nc = freeNullCursors.popLast();
                nc.isPooled = false;
            } else {
                nc = new NullCursor(this);
            }
            // of() can throw (e.g. OOM growing the block buffer). The cursor has
            // been popped from the pool (or freshly created) but is not yet owned
            // by the caller, so release its retained native buffers on failure;
            // the reader's close() only drains freeNullCursors and would never
            // reclaim a cursor stranded mid-of().
            try {
                nc.of(key, minValue, indexMaxValue);
            } catch (Throwable th) {
                nc.releaseResources();
                throw th;
            }
            final long hi = maxValue == Long.MAX_VALUE ? Long.MAX_VALUE : maxValue + 1;
            nc.nullCount = Math.min(columnTop, hi);
            nc.nullPos = nc.nullCount;
            return nc;
        }

        if (key < keyCount) {
            openRequiredSidecars(requiredCoverColumns);
            Cursor c;
            if (freeCursors.size() > 0) {
                c = freeCursors.popLast();
                c.isPooled = false;
            } else {
                c = new Cursor(this);
            }
            // See the NullCursor branch above: release the cursor's native buffers
            // if of() throws so a mid-of() failure cannot strand them.
            try {
                c.of(key, minValue, indexMaxValue);
            } catch (Throwable th) {
                c.releaseResources();
                throw th;
            }
            return c;
        }

        return EmptyRowCursor.INSTANCE;
    }

    /**
     * Backward-iteration peer of
     * {@link PostingIndexFwdReader#getDetachedCursor(int, long, long, int[])}.
     * Constructs a fresh, single-worker-owned cursor that never draws from or
     * returns to the shared freeCursors pool; its {@link Cursor#close()} frees
     * its own native scratch directly. Positioning is identical to
     * {@link #getCursor(int, long, long, int[])}; only the construct/close
     * lifecycle differs. The reader's shared state must have been made
     * read-only first via
     * {@link AbstractPostingIndexReader#warmForKeys} for concurrent use to be
     * safe. Does NOT stamp the operating-thread tripwire (detached cursors run
     * off the reader's owning thread by design).
     * <p>
     * Provided for API symmetry with the forward reader. The covered parallel-decode
     * pipeline reads each frame forward (even DESC frames are decoded ascending; the
     * cheap selectKthMatch partitioning is forward-only), so this backward variant is
     * not currently exercised by that pipeline — it is internally correct but untested
     * in the concurrent path.
     */
    public RowCursor getDetachedCursor(int key, long minValue, long maxValue, int[] requiredCoverColumns) {
        reloadConditionally();
        return key < keyCount || hasImplicitNulls(key, minValue)
                ? getDetachedCursor(key, minValue, maxValue, requiredCoverColumns, null)
                : EmptyRowCursor.INSTANCE;
    }

    @Override
    public CoveringRowCursor getDetachedCursor(int key, long minValue, long maxValue, int[] requiredCoverColumns, @Nullable CoveringRowCursor reused) {
        return getDetachedCursor0(key, minValue, maxValue, requiredCoverColumns, reused, false);
    }

    @Override
    public CoveringRowCursor getDetachedLastCursor(int key, long minValue, long maxValue, int[] requiredCoverColumns, @Nullable CoveringRowCursor reused) {
        return getDetachedCursor0(key, minValue, maxValue, requiredCoverColumns, reused, true);
    }

    private CoveringRowCursor getDetachedCursor0(int key, long minValue, long maxValue, int[] requiredCoverColumns, @Nullable CoveringRowCursor reused, boolean singleRow) {
        final boolean isFrozen = isFrozen();
        if (!isFrozen) {
            reloadConditionally();
        }
        final boolean hasImplicitNulls = hasImplicitNulls(key, minValue);
        if (!isFrozen && key < keyCount) {
            openRequiredSidecars(requiredCoverColumns);
        }
        // a null cursor also reads the keys without implicit nulls, so that a read of several keys keeps one cursor
        final Cursor cursor;
        if (reused instanceof Cursor own && (own instanceof NullCursor || !hasImplicitNulls)) {
            own.rebind(this);
            cursor = own;
        } else {
            cursor = hasImplicitNulls ? new NullCursor(this) : new Cursor(this);
        }
        cursor.isDetached = true;
        cursor.isSingleRow = singleRow;
        cursor.isSkippingSidecarCache = singleRow && (requiredCoverColumns == null || requiredCoverColumns.length == 0);
        final int[] newCoverCols = singleRow ? requiredCoverColumns : null;
        if (cursor.activeCoverColumns != newCoverCols) {
            cursor.singleCachedStride = -1;
            cursor.activeCoverColumns = newCoverCols;
        }
        // of() can throw (e.g. OOM growing the block buffer). A detached cursor is never in the reader's free list, so
        // nothing else would reclaim a new one; release its native scratch (mirrors getCursor).
        try {
            // the clamp of the upper bound mirrors getCursor's
            cursor.of(key, minValue, entryMaxValue >= 0 ? Math.min(maxValue, entryMaxValue) : maxValue);
        } catch (Throwable th) {
            cursor.releaseResources();
            throw th;
        }
        if (cursor instanceof NullCursor nulls) {
            nulls.nullPos = nulls.nullCount = !hasImplicitNulls ? minValue
                    : Math.min(columnTop, maxValue == Long.MAX_VALUE ? Long.MAX_VALUE : maxValue + 1);
        }
        return cursor;
    }

    private static class Cursor extends AbstractCoveringCursor {
        private final LongList builderEntries = new LongList();
        protected PostingIndexBwdReader bwdOwner;
        protected long efRankDirAddr;
        protected int efRankDirCapacity;
        protected long maxValue;
        protected long minValue;
        protected long next;
        // Set for cursors handed out by getDetachedCursor: a single worker owns
        // this cursor and it was never drawn from freeCursors, so close() must
        // free its native scratch directly and never push it back to the pool
        // (which is racy under the concurrent same-reader decode this enables).
        boolean isDetached;
        private long blockBufferAddr = 0;
        private int blockBufferCapacity = 0;
        private boolean hasLiveBlockState;

        Cursor(PostingIndexBwdReader owner) {
            super(owner);
            this.bwdOwner = owner;
        }

        void rebind(PostingIndexBwdReader nextOwner) {
            if (this.bwdOwner != nextOwner) {
                this.bwdOwner = nextOwner;
                rebindOwner(nextOwner);
            }
        }

        private int blockBufferMinPos;
        private int blockBufferPos;
        private boolean bufferRangeChecked;
        private int cacheReplayEnd;
        private int cacheReplayPos;
        private long cacheVersionAtOf;
        private int constantDeltaRemaining;
        private long constantDeltaStep;
        private long constantDeltaValue;
        private int currentBlock;
        private int currentGen;
        private int efBatchLoWord = Integer.MAX_VALUE;
        private long efBatchRankBeforeWord;
        private int efBatchStartRank;
        private long efBlobOffset;
        private int efBlobSize;
        private long efHighOffset;
        private int efHighWordIdx;
        private int efL;
        private int efLowBytes;
        private int efNumHighWords;
        private int efRankBeforeHighWord;
        private int efRankedCheckpoint;
        private int efTotalCount;
        private boolean isEFRanked;
        private long efLowMask;
        private long efLowOffset;
        private int encodedBlockCount;
        private long flatBaseValue;
        private int flatBitWidth;
        private long flatDataOffset;
        private int flatRemaining;
        private int flatStartIdx;
        private boolean isCacheReplayMode;
        private boolean isEFMode;
        private boolean isFlatMode;
        private int minBlock;
        private long packedDataStartOffset;
        private int sparseGenLoadedIdx;
        private long srcBitWidthsOffset;
        private long srcFirstValuesOffset;
        private long srcMinDeltasOffset;
        private long srcPackedOffsetsOffset;
        private long srcValueCountsOffset;

        @Override
        public void close() {
            // Detached cursors are owned by a single worker thread that is, by
            // design, NOT the reader's owning thread; they never touch the
            // shared freeCursors pool. releaseResources() frees the block buffer,
            // the EF rank directory, and all covering scratch -- the same native
            // state the pool branch frees -- so skip both the operating-thread
            // gate and the pool-push.
            if (isDetached) {
                releaseResources();
                return;
            }
            // Re-pool only while the owning reader is still open (the pool retains
            // blockBufferAddr, NATIVE_INDEX_READER, and only the reader's close()
            // drains freeCursors to reclaim it) and on the reader's operating
            // thread; off-thread closes fall through to releaseResources(), which
            // frees only cursor-local buffers and is safe from any thread. See
            // AbstractPostingIndexReader.isOperatingThread() for the full
            // rationale and the gate's limits.
            if (canRepool(bwdOwner.freeCursors.size())) {
                isPooled = true;
                closeCoveringResources();
                if (efRankDirAddr != 0) {
                    Unsafe.free(efRankDirAddr, (long) efRankDirCapacity * Integer.BYTES, MemoryTag.NATIVE_INDEX_READER);
                    efRankDirAddr = 0;
                    efRankDirCapacity = 0;
                }
                resetCoveringState();
                bwdOwner.freeCursors.add(this);
                return;
            }
            releaseResources();
        }

        @Override
        public int readSingleForKey(int key, long minValue, long maxValue) {
            final long clampedMax = bwdOwner.entryMaxValue >= 0 ? Math.min(maxValue, bwdOwner.entryMaxValue) : maxValue;
            if (bwdOwner.hasImplicitNulls(key, minValue)) {
                final int explicit = readSingleExplicit(key, minValue, clampedMax);
                if (explicit >= 0) {
                    return explicit;
                }
                final long implicitMax = Math.min(bwdOwner.columnTop, maxValue == Long.MAX_VALUE ? Long.MAX_VALUE : maxValue + 1) - 1;
                if (implicitMax >= minValue) {
                    if (hasLiveBlockState) {
                        clearBlockState();
                        currentGen = -1;
                    }
                    resetCoveringState();
                    if (keyBlockAddrs != null) {
                        java.util.Arrays.fill(keyBlockAddrs, 0L);
                    }
                    setSingleRunState(-1);
                    return (int) (implicitMax - minValue);
                }
                return -1;
            }
            return readSingleExplicit(key, minValue, clampedMax);
        }

        private int readSingleExplicit(int key, long minValue, long clampedMax) {
            if (hasLiveBlockState) {
                clearBlockState();
                currentGen = -1;
            }
            if (key < 0 || key >= bwdOwner.keyCount || bwdOwner.genCount == 0) {
                return -1;
            }
            if (bwdOwner.genCount == 1) {
                final int genKeyCount = bwdOwner.genLookup.getGenKeyCount(0);
                if (genKeyCount >= 0) {
                    if (key >= genKeyCount) {
                        return -1;
                    }
                    final long genFileOffset = bwdOwner.genLookup.getGenFileOffset(0);
                    final long genDataSize = bwdOwner.genLookup.getGenDataSize(0);
                    final long memSize = bwdOwner.valueMem.size();
                    if (genFileOffset < 0 || genDataSize < 0 || genFileOffset > memSize - genDataSize) {
                        throw CairoException.critical(0).put("covering gen data exceeds mapped valueMem [off=").put(genFileOffset).put(", len=").put(genDataSize).put(", size=").put(memSize).put(']');
                    }
                    if (!bwdOwner.isFrozen()) {
                        Unsafe.loadFence();
                    }
                    final long baseAddr = bwdOwner.valueMem.addressOf(0);
                    final long genAddr = baseAddr + genFileOffset;
                    final int stride = key / PostingIndexUtils.DENSE_STRIDE;
                    final int localKey = key % PostingIndexUtils.DENSE_STRIDE;
                    final int siSize = PostingIndexUtils.strideIndexSize(genKeyCount);
                    if (siSize < 0 || siSize > genDataSize) {
                        throw CairoException.critical(0).put(INDEX_CORRUPT).put(": stride index exceeds gen data [siSize=").put(siSize).put(", genDataSize=").put(genDataSize).put(']');
                    }
                    final long strideOff = Unsafe.getLong(genAddr + (long) stride * Long.BYTES);
                    final long nextStrideOff = Unsafe.getLong(genAddr + (long) (stride + 1) * Long.BYTES);
                    if (nextStrideOff == strideOff) {
                        return -1;
                    }
                    if (strideOff < 0 || nextStrideOff < strideOff || nextStrideOff > genDataSize - siSize) {
                        throw CairoException.critical(0).put(INDEX_CORRUPT).put(": stride offset out of bounds [strideOff=").put(strideOff).put(", nextStrideOff=").put(nextStrideOff).put(", avail=").put(genDataSize - siSize).put(']');
                    }
                    final long strideSize = nextStrideOff - strideOff;
                    if (strideSize < PostingIndexUtils.STRIDE_MODE_PREFIX_SIZE) {
                        throw CairoException.critical(0).put(INDEX_CORRUPT).put(": truncated stride header [strideSize=").put(strideSize).put(']');
                    }
                    final long strideFileOffset = genFileOffset + siSize + strideOff;
                    final long strideEndOffset = strideFileOffset + strideSize;
                    final long strideAddr = genAddr + siSize + strideOff;
                    final int ks = PostingIndexUtils.keysInStride(genKeyCount, stride);
                    final byte mode = Unsafe.getByte(strideAddr);
                    if (mode == PostingIndexUtils.STRIDE_MODE_DELTA) {
                        final int headerSize = PostingIndexUtils.strideDeltaHeaderSize(ks);
                        if (headerSize > strideSize) {
                            throw CairoException.critical(0).put(INDEX_CORRUPT).put(": delta stride header exceeds stride [header=").put(headerSize).put(", strideSize=").put(strideSize).put(']');
                        }
                        final long countsAddr = strideAddr + PostingIndexUtils.STRIDE_MODE_PREFIX_SIZE;
                        final int totalValueCount = Unsafe.getInt(countsAddr + (long) localKey * Integer.BYTES);
                        if (totalValueCount < 0) {
                            throw CairoException.critical(0).put(INDEX_CORRUPT).put(": negative value count [count=").put(totalValueCount).put(']');
                        }
                        if (totalValueCount == 0) {
                            return -1;
                        }
                        final long offsetsBase = countsAddr + (long) ks * Integer.BYTES;
                        final long dataOffset = Unsafe.getLong(offsetsBase + (long) localKey * Long.BYTES);
                        if (dataOffset < 0 || dataOffset > strideSize - headerSize) {
                            throw CairoException.critical(0).put(INDEX_CORRUPT).put(": delta data offset out of bounds [dataOffset=").put(dataOffset).put(", avail=").put(strideSize - headerSize).put(']');
                        }
                        final long encodedOffset = strideFileOffset + headerSize + dataOffset;
                        if (encodedOffset + Integer.BYTES > strideEndOffset) {
                            throw CairoException.critical(0).put(INDEX_CORRUPT).put(": truncated delta block header");
                        }
                        long pos = encodedOffset;
                        final int firstWord = Unsafe.getInt(baseAddr + pos);
                        if (firstWord == PostingIndexUtils.EF_FORMAT_SENTINEL) {
                            if (encodedOffset + 17L > strideEndOffset) {
                                throw CairoException.critical(0).put(INDEX_CORRUPT).put(": truncated EF header");
                            }
                            pos += 4;
                            final int efTotalCount = Unsafe.getInt(baseAddr + pos);
                            pos += 4;
                            final int bitsL = Unsafe.getByte(baseAddr + pos) & 0xFF;
                            pos += 1;
                            final long u = Unsafe.getLong(baseAddr + pos);
                            pos += 8;
                            if (efTotalCount < 0) {
                                throw CairoException.critical(0).put(INDEX_CORRUPT).put(": negative EF total count [count=").put(efTotalCount).put(']');
                            }
                            if (bitsL > 63) {
                                throw CairoException.critical(0).put(INDEX_CORRUPT).put(": invalid EF bitsL [bitsL=").put(bitsL).put(']');
                            }
                            if (efTotalCount > 0 && efTotalCount == totalValueCount) {
                                final long lowMask = (1L << bitsL) - 1;
                                final long lowOffset = pos;
                                final long lowBytes = PostingIndexUtils.efLowBytesAligned(efTotalCount, bitsL);
                                if (lowBytes < 0 || lowBytes > strideEndOffset - pos) {
                                    throw CairoException.critical(0).put(INDEX_CORRUPT).put(": EF low bits exceed stride");
                                }
                                final long highOffset = pos + lowBytes;
                                final long highMax = u >>> bitsL;
                                final long highBits = (long) efTotalCount + highMax;
                                if (highMax < 0 || highBits < 0 || highBits > Long.MAX_VALUE - 63L) {
                                    throw CairoException.critical(0).put(INDEX_CORRUPT).put(": EF high bit count overflow");
                                }
                                final long numHighWords = (highBits + 63L) >>> 6;
                                if (numHighWords <= 0 || numHighWords > (strideEndOffset - highOffset) / Long.BYTES) {
                                    throw CairoException.critical(0).put(INDEX_CORRUPT).put(": EF high vector exceeds stride");
                                }
                                long w = numHighWords - 1;
                                long word = 0;
                                while (w >= 0 && (word = Unsafe.getLong(baseAddr + highOffset + w * 8L)) == 0) {
                                    w--;
                                }
                                if (w >= 0) {
                                    final int globalIdx = efTotalCount - 1;
                                    final int bit = 63 - Long.numberOfLeadingZeros(word);
                                    final long highValue = w * 64L + bit - globalIdx;
                                    final long low = PostingIndexUtils.readBitsWord(baseAddr + lowOffset, (long) globalIdx * bitsL, bitsL) & lowMask;
                                    final long lastVal = (highValue << bitsL) | low;
                                    if (lastVal < minValue) {
                                        return -1;
                                    }
                                    if (lastVal <= clampedMax) {
                                        return finishDenseSingleRow(key, genKeyCount, stride, localKey, countsAddr, totalValueCount - 1, (int) (lastVal - minValue));
                                    }
                                }
                            }
                        } else if (firstWord > 0 && firstWord <= (totalValueCount + PostingIndexUtils.BLOCK_CAPACITY - 1) / PostingIndexUtils.BLOCK_CAPACITY) {
                            final long metaBytes = 4L + firstWord
                                    + (long) firstWord * Long.BYTES
                                    + (long) firstWord * Long.BYTES
                                    + firstWord
                                    + (firstWord > 1 ? (long) firstWord * Long.BYTES : 0L);
                            if (metaBytes > strideEndOffset - encodedOffset) {
                                throw CairoException.critical(0).put(INDEX_CORRUPT).put(": delta block metadata exceeds stride");
                            }
                            pos += 4;
                            final long valueCountsOff = pos;
                            pos += firstWord;
                            final long firstValuesOff = pos;
                            pos += (long) firstWord * Long.BYTES;
                            final long minDeltasOff = pos;
                            pos += (long) firstWord * Long.BYTES;
                            final long bitWidthsOff = pos;
                            pos += firstWord;
                            final long packedOffsetsOff = firstWord > 1 ? pos : 0;
                            if (firstWord > 1) {
                                pos += (long) firstWord * Long.BYTES;
                            }
                            final long packedDataStartOff = pos;
                            int endBlock = firstWord;
                            if (clampedMax < Long.MAX_VALUE && firstWord > 1
                                    && Unsafe.getLong(baseAddr + firstValuesOff + (long) (firstWord - 1) * Long.BYTES) > clampedMax) {
                                int lo = 0, hi = firstWord - 1;
                                while (lo < hi) {
                                    final int mid = (lo + hi + 1) >>> 1;
                                    if (Unsafe.getLong(baseAddr + firstValuesOff + (long) mid * Long.BYTES) <= clampedMax) {
                                        lo = mid;
                                    } else {
                                        hi = mid - 1;
                                    }
                                }
                                endBlock = lo + 1;
                            }
                            final int b = endBlock - 1;
                            final int count = Unsafe.getByte(baseAddr + valueCountsOff + b) & 0xFF;
                            final int bitWidth = Unsafe.getByte(baseAddr + bitWidthsOff + b) & 0xFF;
                            if (count < 1 || count > PostingIndexUtils.BLOCK_CAPACITY || bitWidth > 64) {
                                throw CairoException.critical(0).put(INDEX_CORRUPT).put(": invalid delta block [count=").put(count).put(", bitWidth=").put(bitWidth).put(']');
                            }
                            final int numDeltas = count - 1;
                            final long firstValue = Unsafe.getLong(baseAddr + firstValuesOff + (long) b * Long.BYTES);
                            long lastVal = firstValue;
                            if (numDeltas > 0) {
                                final long minD = Unsafe.getLong(baseAddr + minDeltasOff + (long) b * Long.BYTES);
                                if (bitWidth == 0) {
                                    lastVal = firstValue + (long) numDeltas * minD;
                                } else {
                                    final long packedOff = packedOffsetsOff != 0
                                            ? Unsafe.getLong(baseAddr + packedOffsetsOff + (long) b * Long.BYTES)
                                            : 0L;
                                    final long packedBytes = ((long) numDeltas * bitWidth + 7L) >>> 3;
                                    final long availPacked = strideEndOffset - packedDataStartOff;
                                    if (packedOff < 0 || packedOff > availPacked || packedBytes > availPacked - packedOff) {
                                        throw CairoException.critical(0).put(INDEX_CORRUPT).put(": delta packed block exceeds stride");
                                    }
                                    final long blockPackedAddr = baseAddr + packedDataStartOff + packedOff;
                                    lastVal = firstValue + BitpackUtils.sumUnpackedValues(blockPackedAddr, numDeltas, bitWidth, minD);
                                }
                            }
                            if (lastVal < minValue) {
                                return -1;
                            }
                            if (lastVal <= clampedMax) {
                                int sidecarIdx = totalValueCount - 1;
                                if (endBlock < firstWord && bwdOwner.coverCount > 0 && !isSkippingSidecarCache) {
                                    for (int tb = endBlock; tb < firstWord; tb++) {
                                        sidecarIdx -= Unsafe.getByte(baseAddr + valueCountsOff + tb) & 0xFF;
                                    }
                                    if (sidecarIdx < 0) {
                                        throw CairoException.critical(0).put(INDEX_CORRUPT).put(": invalid delta sidecar index [sidecarIdx=").put(sidecarIdx).put(']');
                                    }
                                }
                                return finishDenseSingleRow(key, genKeyCount, stride, localKey, countsAddr, sidecarIdx, (int) (lastVal - minValue));
                            }
                        }
                    } else if (mode == PostingIndexUtils.STRIDE_MODE_FLAT) {
                        final int headerSize = PostingIndexUtils.strideFlatHeaderSize(ks);
                        if (headerSize > strideSize) {
                            throw CairoException.critical(0).put(INDEX_CORRUPT).put(": flat stride header exceeds stride [header=").put(headerSize).put(", strideSize=").put(strideSize).put(']');
                        }
                        final int bitWidth = Unsafe.getByte(strideAddr + 1) & 0xFF;
                        if (bitWidth > 64) {
                            throw CairoException.critical(0).put(INDEX_CORRUPT).put(": invalid flat bitWidth [bitWidth=").put(bitWidth).put(']');
                        }
                        final long baseValue = Unsafe.getLong(strideAddr + PostingIndexUtils.STRIDE_FLAT_BASE_OFFSET);
                        final long prefixAddr = strideAddr + PostingIndexUtils.STRIDE_FLAT_PREFIX_COUNTS_OFFSET;
                        final int startCount = Unsafe.getInt(prefixAddr + (long) localKey * Integer.BYTES);
                        final int endCount = Unsafe.getInt(prefixAddr + (long) (localKey + 1) * Integer.BYTES);
                        if (startCount < 0 || endCount < startCount) {
                            throw CairoException.critical(0).put(INDEX_CORRUPT).put(": invalid flat prefix counts [start=").put(startCount).put(", end=").put(endCount).put(']');
                        }
                        if (endCount == startCount) {
                            return -1;
                        }
                        if (bitWidth > 0) {
                            final long packedBytes = ((long) endCount * bitWidth + 7L) >>> 3;
                            if (packedBytes > strideSize - headerSize) {
                                throw CairoException.critical(0).put(INDEX_CORRUPT).put(": flat packed data exceeds stride");
                            }
                        }
                        final long dataAddr = strideAddr + headerSize;
                        final long lastVal = bitWidth == 0 ? baseValue : BitpackUtils.unpackValue(dataAddr, endCount - 1, bitWidth, baseValue);
                        if (lastVal < minValue) {
                            return -1;
                        }
                        if (lastVal <= clampedMax) {
                            this.requestedKey = key;
                            this.isCurrentGenDense = true;
                            this.sealedGenKeyCount = genKeyCount;
                            this.denseVarKeyStartCount = startCount;
                            if (!isSkippingSidecarCache) {
                                cacheSidecarKeyAddrsForSingle(stride, localKey);
                            }
                            setSingleRunState(endCount - startCount - 1);
                            return (int) (lastVal - minValue);
                        }
                    } else {
                        throw CairoException.critical(0).put(INDEX_CORRUPT).put(": bad stride mode [mode=").put(mode).put(']');
                    }
                }
            }
            of(key, minValue, clampedMax);
            return readSingle();
        }

        private int finishDenseSingleRow(int key, int genKeyCount, int stride, int localKey, long countsAddr, int sidecarIdx, int rowOffset) {
            this.requestedKey = key;
            this.isCurrentGenDense = true;
            this.sealedGenKeyCount = genKeyCount;
            if (!isSkippingSidecarCache) {
                if (bwdOwner.hasVarCoverColumns) {
                    int deltaKeyStartCount = 0;
                    for (int k = 0; k < localKey; k++) {
                        deltaKeyStartCount += Unsafe.getInt(countsAddr + (long) k * Integer.BYTES);
                    }
                    this.denseVarKeyStartCount = deltaKeyStartCount;
                }
                cacheSidecarKeyAddrsForSingle(stride, localKey);
            }
            setSingleRunState(sidecarIdx);
            return rowOffset;
        }

        @Override
        public int nextRows(long address, int count, int rowOffset) {
            int written = 0;
            while (written < count && hasNext(true)) {
                Unsafe.putInt(address + ((long) written++ << 2), (int) next() + rowOffset);
                written += takeDecoded(address + ((long) written << 2), count - written, rowOffset);
            }
            return written;
        }

        @Override
        public boolean hasNext() {
            return hasNext(true);
        }

        @Override
        protected boolean hasNextInGeneration() {
            return hasNext(false);
        }

        private boolean hasNext(boolean advanceGeneration) {
            while (true) {
                // Serve from constant-delta stream (bitWidth=0 block)
                if (constantDeltaRemaining > 0) {
                    long value = constantDeltaValue;
                    constantDeltaValue += constantDeltaStep;
                    constantDeltaRemaining--;
                    if (value < minValue) {
                        constantDeltaRemaining = 0;
                        return false;
                    }
                    next = value;
                    if (bwdOwner.coverCount > 0) {
                        sidecarOrdinal--;
                        cachedSidecarIdx = isCurrentGenDense
                                ? sidecarStrideKeyStart + sidecarOrdinal
                                : sidecarOrdinal;
                    }
                    return true;
                }

                // Serve from block buffer in reverse
                if (bufferRangeChecked) {
                    if (blockBufferPos >= blockBufferMinPos) {
                        this.next = Unsafe.getLong(blockBufferAddr + (long) blockBufferPos * Long.BYTES);
                        blockBufferPos--;
                        if (bwdOwner.coverCount > 0) {
                            sidecarOrdinal--;
                            cachedSidecarIdx = isCurrentGenDense
                                    ? sidecarStrideKeyStart + sidecarOrdinal
                                    : sidecarOrdinal;
                        }
                        return true;
                    }
                } else {
                    while (blockBufferPos >= blockBufferMinPos) {
                        long value = Unsafe.getLong(blockBufferAddr + (long) blockBufferPos * Long.BYTES);
                        if (value < minValue) {
                            blockBufferPos = -1;
                            blockBufferMinPos = 0;
                            efBatchLoWord = Integer.MAX_VALUE;
                            isEFMode = false;
                            efHighWordIdx = -1;
                            currentBlock = minBlock - 1;
                            isFlatMode = false;
                            flatRemaining = 0;
                            return false;
                        }
                        blockBufferPos--;
                        if (value <= maxValue) {
                            this.next = value;
                            if (bwdOwner.coverCount > 0) {
                                sidecarOrdinal--;
                                cachedSidecarIdx = isCurrentGenDense
                                        ? sidecarStrideKeyStart + sidecarOrdinal
                                        : sidecarOrdinal;
                            }
                            return true;
                        }
                        if (bwdOwner.coverCount > 0) sidecarOrdinal--;
                    }
                }

                // Decode previous block in current generation
                if (currentBlock >= minBlock) {
                    decodeBlock(currentBlock);
                    currentBlock--;
                    continue;
                }

                if (isEFMode && efHighWordIdx >= 0) {
                    decodeNextEFChunkReverse();
                    continue;
                }

                // Flat mode: decode previous batch
                if (isFlatMode && flatRemaining > 0) {
                    decodeNextFlatBatchReverse();
                    continue;
                }

                // Advance to previous generation
                if (!advanceGeneration || advanceToPrevRelevantGen()) {
                    return false;
                }
            }
        }

        @Override
        public long next() {
            return next - minValue;
        }

        @Override
        public long seekToLast() {
            if (hasNext()) {
                return next();
            }
            return -1;
        }

        private boolean advanceToPrevRelevantGen() {
            if (isCacheReplayMode && cacheVersionAtOf != bwdOwner.genLookup.getCacheVersion()) {
                return true;
            }
            currentGen--;
            while (currentGen >= 0) {
                int gkc = bwdOwner.genLookup.getGenKeyCount(currentGen);
                if (gkc >= 0) {
                    loadDenseGenerationCached(currentGen);
                    return false;
                }
                if (isCacheReplayMode) {
                    if (cacheReplayEnd <= cacheReplayPos) {
                        currentGen--;
                        continue;
                    }
                    long entry = bwdOwner.genLookup.cacheEntryAt(cacheReplayEnd - 1);
                    int hitGen = PostingGenLookup.unpackCacheGen(entry);
                    if (currentGen > hitGen) {
                        currentGen--;
                        continue;
                    }
                    cacheReplayEnd--;
                    loadSparseGenDirect(currentGen, PostingGenLookup.unpackCachePosInGen(entry));
                    return false;
                }
                if (requestedKey < bwdOwner.genLookup.getGenMinKey(currentGen)
                        || requestedKey > bwdOwner.genLookup.getGenMaxKey(currentGen)) {
                    currentGen--;
                    continue;
                }
                if (bwdOwner.genLookup.notContainKey(bwdOwner.valueMem, currentGen, requestedKey)) {
                    currentGen--;
                    continue;
                }
                loadSparseGenByPrefixSum(currentGen);
                if (encodedBlockCount > 0 || isFlatMode || isEFMode || constantDeltaRemaining > 0) {
                    builderEntries.add(PostingGenLookup.packCacheEntry(currentGen, sparseGenLoadedIdx));
                    return false;
                }
                currentGen--;
            }
            // A detached (per-worker) cursor must NEVER mutate the shared reader's genLookup cache
            // (see PostingIndexFwdReader): the dispatch-thread warm populates it before freeze; a
            // detached cursor that reaches here re-walked read-only and must not race on the write.
            if (!isCacheReplayMode && requestedKey >= 0 && !isDetached) {
                builderEntries.reverse();
                bwdOwner.genLookup.putCacheEntries(requestedKey, builderEntries);
            }
            return true;
        }

        private void clearBlockState() {
            this.encodedBlockCount = 0;
            this.currentBlock = -1;
            this.minBlock = 0;
            this.blockBufferPos = -1;
            this.blockBufferMinPos = 0;
            this.constantDeltaRemaining = 0;
            this.isEFMode = false;
            this.isEFRanked = false;
            this.efHighWordIdx = -1;
            this.efBatchLoWord = Integer.MAX_VALUE;
            this.efBatchStartRank = 0;
            this.efBatchRankBeforeWord = 0;
            this.efLowBytes = 0;
            this.efNumHighWords = 0;
            this.efTotalCount = 0;
            this.efRankBeforeHighWord = 0;
            this.efRankedCheckpoint = -1;
            this.isFlatMode = false;
            this.flatRemaining = 0;
            this.bufferRangeChecked = false;
            this.hasLiveBlockState = false;
        }

        private void decodeBlock(int b) {
            long baseAddr = bwdOwner.valueMem.addressOf(0);
            int count = Unsafe.getByte(baseAddr + srcValueCountsOffset + b) & 0xFF;
            int bitWidth = Unsafe.getByte(baseAddr + srcBitWidthsOffset + b) & 0xFF;
            int numDeltas = count - 1;

            long firstValue = Unsafe.getLong(baseAddr + srcFirstValuesOffset + (long) b * Long.BYTES);

            if (bitWidth == 0) {
                long minD = numDeltas > 0
                        ? Unsafe.getLong(baseAddr + srcMinDeltasOffset + (long) b * Long.BYTES)
                        : 0;
                long startValue = firstValue + (long) numDeltas * minD;
                int remaining = count;
                if (maxValue < startValue) {
                    if (minD > 0) {
                        long over = (startValue - maxValue + minD - 1) / minD;
                        if (over >= remaining) {
                            if (bwdOwner.coverCount > 0) sidecarOrdinal -= remaining;
                            remaining = 0;
                        } else {
                            startValue -= over * minD;
                            if (bwdOwner.coverCount > 0) sidecarOrdinal -= (int) over;
                            remaining -= (int) over;
                        }
                    } else {
                        if (bwdOwner.coverCount > 0) sidecarOrdinal -= remaining;
                        remaining = 0;
                    }
                }
                constantDeltaValue = startValue;
                constantDeltaStep = -minD;
                constantDeltaRemaining = remaining;
                blockBufferPos = -1;
                return;
            } else {
                if (isSingleRow) {
                    long lastVal = firstValue;
                    if (numDeltas > 0) {
                        long minD = Unsafe.getLong(baseAddr + srcMinDeltasOffset + (long) b * Long.BYTES);
                        long blockPackedAddr = srcPackedOffsetsOffset != 0
                                ? baseAddr + packedDataStartOffset + Unsafe.getLong(baseAddr + srcPackedOffsetsOffset + (long) b * Long.BYTES)
                                : baseAddr + packedDataStartOffset;
                        lastVal += BitpackUtils.sumUnpackedValues(blockPackedAddr, numDeltas, bitWidth, minD);
                    }
                    if (lastVal < minValue) {
                        constantDeltaRemaining = 0;
                        currentBlock = minBlock - 1;
                        blockBufferPos = -1;
                        return;
                    }
                    if (lastVal <= maxValue) {
                        constantDeltaValue = lastVal;
                        constantDeltaStep = 0;
                        constantDeltaRemaining = 1;
                        currentBlock = minBlock - 1;
                        blockBufferPos = -1;
                        return;
                    }
                }
                // Variable-delta: decode to buffer
                ensureBuffer(count);
                Unsafe.putLong(blockBufferAddr, firstValue);
                if (numDeltas > 0) {
                    long minD = Unsafe.getLong(baseAddr + srcMinDeltasOffset + (long) b * Long.BYTES);
                    long blockPackedAddr = srcPackedOffsetsOffset != 0
                            ? baseAddr + packedDataStartOffset + Unsafe.getLong(baseAddr + srcPackedOffsetsOffset + (long) b * Long.BYTES)
                            : baseAddr + packedDataStartOffset;
                    long scratchAddr = blockBufferAddr + Long.BYTES;
                    BitpackUtils.unpackAllValues(blockPackedAddr, numDeltas, bitWidth, minD, scratchAddr);
                    long cumulative = firstValue;
                    for (int i = 0; i < numDeltas; i++) {
                        cumulative += Unsafe.getLong(scratchAddr + (long) i * Long.BYTES);
                        Unsafe.putLong(scratchAddr + (long) i * Long.BYTES, cumulative);
                    }
                }
            }
            blockBufferMinPos = 0;
            efBatchLoWord = Integer.MAX_VALUE;
            blockBufferPos = count - 1;
            bufferRangeChecked = false;
        }

        private void decodeNextEFChunkReverse() {
            final long baseAddr = bwdOwner.valueMem.addressOf(0);
            final long highBase = baseAddr + efHighOffset;

            // Fast path: advance through high words already decoded in blockBufferAddr without FFM calls.
            if (efBatchLoWord <= efHighWordIdx && selectNextEFWordFromBatch(highBase)) {
                return;
            }

            final int targetCap = Math.min(Math.max(efTotalCount, PostingIndexUtils.PACKED_BATCH_SIZE), EF_CHUNK_BATCH_SIZE);
            ensureBuffer(targetCap);

            while (efHighWordIdx >= 0) {
                final long topWord = Unsafe.getLong(highBase + (long) efHighWordIdx * Long.BYTES);
                if (topWord == 0L) {
                    if (isEFRanked) {
                        final int checkpoint = efHighWordIdx >>> PostingIndexUtils.EF_RANK_CHECKPOINT_SHIFT;
                        if (checkpoint != efRankedCheckpoint) {
                            final int r = PostingIndexUtils.efRankBeforeHighWord(
                                    baseAddr + efBlobOffset,
                                    efBlobSize,
                                    efHighWordIdx
                            );
                            if (r < 0) {
                                throw CairoException.critical(0).put("corrupt ranked EF trailer");
                            }
                            efRankBeforeHighWord = r;
                            efRankedCheckpoint = checkpoint;
                        }
                    }
                    efHighWordIdx--;
                    continue;
                }

                final int windowHi = efHighWordIdx;
                int windowLo;
                final int rankAtWindowLo;
                int totalWindowBits;
                if (isEFRanked) {
                    // Decode up to one full rank checkpoint (8 high words, <= 512 values) per FFM call.
                    final int checkpoint = windowHi >>> PostingIndexUtils.EF_RANK_CHECKPOINT_SHIFT;
                    windowLo = checkpoint << PostingIndexUtils.EF_RANK_CHECKPOINT_SHIFT;
                    long rankAtWindowLoLong = PostingIndexUtils.efRankBeforeHighWord(
                            baseAddr + efBlobOffset,
                            efBlobSize,
                            windowLo
                    );
                    if (rankAtWindowLoLong < 0) {
                        throw CairoException.critical(0).put("corrupt ranked EF trailer");
                    }
                    if (rankAtWindowLoLong >= efTotalCount) {
                        efRankBeforeHighWord = (int) rankAtWindowLoLong;
                        efRankedCheckpoint = checkpoint;
                        efHighWordIdx = windowLo - 1;
                        continue;
                    }
                    totalWindowBits = 0;
                    for (int w = windowLo; w <= windowHi; w++) {
                        totalWindowBits += Long.bitCount(Unsafe.getLong(highBase + (long) w * Long.BYTES));
                    }
                    while (totalWindowBits > blockBufferCapacity && windowLo < windowHi) {
                        final int dropped = Long.bitCount(Unsafe.getLong(highBase + (long) windowLo * Long.BYTES));
                        totalWindowBits -= dropped;
                        rankAtWindowLoLong += dropped;
                        windowLo++;
                    }
                    if (rankAtWindowLoLong >= efTotalCount) {
                        if (rankAtWindowLoLong > Integer.MAX_VALUE) {
                            throw CairoException.critical(0).put("corrupt ranked EF trailer");
                        }
                        efRankBeforeHighWord = (int) rankAtWindowLoLong;
                        efRankedCheckpoint = checkpoint;
                        efHighWordIdx = windowLo - 1;
                        continue;
                    }
                    rankAtWindowLo = (int) rankAtWindowLoLong;
                } else {
                    windowLo = windowHi;
                    totalWindowBits = Long.bitCount(topWord);
                    final int minWord = Math.max(0, windowHi - EF_BWD_MAX_BATCH_WORDS + 1);
                    while (windowLo > minWord) {
                        final int prevBits = Long.bitCount(Unsafe.getLong(highBase + (long) (windowLo - 1) * Long.BYTES));
                        if (totalWindowBits + prevBits > blockBufferCapacity) {
                            break;
                        }
                        totalWindowBits += prevBits;
                        windowLo--;
                    }
                    final int unranked = Unsafe.getInt(efRankDirAddr + (long) windowLo * Integer.BYTES);
                    if (unranked < 0) {
                        throw CairoException.critical(0).put(INDEX_CORRUPT).put(": negative EF rank");
                    }
                    if (unranked >= efTotalCount) {
                        efHighWordIdx = windowLo - 1;
                        continue;
                    }
                    rankAtWindowLo = unranked;
                }

                final int expectedDecoded = Math.min(totalWindowBits, efTotalCount - rankAtWindowLo);
                if (expectedDecoded <= 0) {
                    efHighWordIdx = windowLo - 1;
                    continue;
                }

                if (expectedDecoded >= EF_BWD_SIMD_MIN_WORD_BITS) {
                    final long packed = NativeEliasFano.decodeChunk(
                            baseAddr + efLowOffset,
                            efLowBytes,
                            highBase,
                            efNumHighWords,
                            efTotalCount,
                            efL,
                            windowLo,
                            rankAtWindowLo,
                            windowHi - windowLo + 1,
                            blockBufferAddr,
                            blockBufferCapacity
                    );
                    final int decoded = NativeEliasFano.unpackDecodedCount(packed);
                    if (decoded != expectedDecoded) {
                        throw CairoException.critical(0).put(INDEX_CORRUPT).put(": EF chunk decode mismatch");
                    }
                } else {
                    int bufIdx = 0;
                    for (int w = windowLo; w <= windowHi && rankAtWindowLo + bufIdx < efTotalCount; w++) {
                        long wordBits = Unsafe.getLong(highBase + (long) w * Long.BYTES);
                        while (wordBits != 0L && rankAtWindowLo + bufIdx < efTotalCount) {
                            final int trail = Long.numberOfTrailingZeros(wordBits);
                            final int globalIdx = rankAtWindowLo + bufIdx;
                            final long highValue = (long) w * 64 + trail - globalIdx;
                            final long low = PostingIndexUtils.readBitsWord(baseAddr + efLowOffset, (long) globalIdx * efL, efL) & efLowMask;
                            Unsafe.putLong(blockBufferAddr + (long) bufIdx * Long.BYTES, (highValue << efL) | low);
                            bufIdx++;
                            wordBits &= wordBits - 1;
                        }
                    }
                }

                efBatchLoWord = windowLo;
                efBatchStartRank = rankAtWindowLo;
                efBatchRankBeforeWord = (long) rankAtWindowLo + totalWindowBits;
                if (selectNextEFWordFromBatch(highBase)) {
                    return;
                }
            }
            blockBufferPos = -1;
            blockBufferMinPos = 0;
            efBatchLoWord = Integer.MAX_VALUE;
            bufferRangeChecked = false;
        }

        private boolean selectNextEFWordFromBatch(long highBase) {
            while (efHighWordIdx >= efBatchLoWord) {
                final long word = Unsafe.getLong(highBase + (long) efHighWordIdx * Long.BYTES);
                final int wordPop = Long.bitCount(word);
                efBatchRankBeforeWord -= wordPop;
                if (efBatchRankBeforeWord < 0 || efBatchRankBeforeWord > Integer.MAX_VALUE) {
                    throw CairoException.critical(0).put(isEFRanked ? "corrupt ranked EF trailer" : INDEX_CORRUPT);
                }
                final int rankBefore = (int) efBatchRankBeforeWord;
                if (isEFRanked) {
                    efRankBeforeHighWord = rankBefore;
                    efRankedCheckpoint = efHighWordIdx >>> PostingIndexUtils.EF_RANK_CHECKPOINT_SHIFT;
                }
                if (word == 0L || rankBefore >= efTotalCount) {
                    efHighWordIdx--;
                    continue;
                }
                final int decodedInWord = Math.min(wordPop, efTotalCount - rankBefore);
                if (decodedInWord <= 0) {
                    efHighWordIdx--;
                    continue;
                }
                blockBufferMinPos = rankBefore - efBatchStartRank;
                blockBufferPos = blockBufferMinPos + decodedInWord - 1;
                bufferRangeChecked = false;
                efHighWordIdx--;
                return true;
            }
            efBatchLoWord = Integer.MAX_VALUE;
            return false;
        }

        private void decodeNextFlatBatchReverse() {
            int batch = Math.min(flatRemaining, PostingIndexUtils.PACKED_BATCH_SIZE);
            ensureBuffer(batch);
            int batchStart = flatStartIdx - batch;
            long baseAddr = bwdOwner.valueMem.addressOf(0);
            BitpackUtils.unpackValuesFrom(baseAddr + flatDataOffset, batchStart, batch, flatBitWidth, flatBaseValue, blockBufferAddr);
            flatStartIdx = batchStart;
            flatRemaining -= batch;
            blockBufferMinPos = 0;
            efBatchLoWord = Integer.MAX_VALUE;
            blockBufferPos = batch - 1;
            bufferRangeChecked = true;
        }

        private void ensureBuffer(int count) {
            if (count <= blockBufferCapacity) return;
            int newCap = Math.max(count, MIN_BUFFER_CAPACITY);
            blockBufferAddr = Unsafe.realloc(
                    blockBufferAddr,
                    (long) blockBufferCapacity * Long.BYTES,
                    (long) newCap * Long.BYTES,
                    MemoryTag.NATIVE_INDEX_READER
            );
            blockBufferCapacity = newCap;
        }

        private void loadDenseGenerationCached(int gen) {
            this.isCurrentGenDense = true;
            this.bufferRangeChecked = false;
            // See loadSparseGenByPrefixSum: clear the EF flag and constant-delta
            // state so a previous gen cannot leak past this gen's empty early returns.
            this.isEFMode = false;
            this.blockBufferMinPos = 0;
            this.efBatchLoWord = Integer.MAX_VALUE;
            this.constantDeltaRemaining = 0;
            long genFileOffset = bwdOwner.genLookup.getGenFileOffset(gen);
            long genDataSize = bwdOwner.genLookup.getGenDataSize(gen);
            int genKeyCount = bwdOwner.genLookup.getGenKeyCount(gen);

            if (requestedKey >= genKeyCount) {
                this.encodedBlockCount = 0;
                this.currentBlock = -1;
                this.blockBufferPos = -1;
                return;
            }

            // Invariant: valueMem is pre-extended to its full published size
            // (valueMemSize) by the synchronous read setup (of -> mapValueMem /
            // reloadConditionally -> changeSize) and, for the parallel-decode
            // path, once up front by warmForKeys. No gen load may therefore need
            // to grow valueMem here; if it could, a worker decode would trigger a
            // remap and invalidate raw page addresses held by sibling cursors.
            assert genFileOffset + genDataSize <= bwdOwner.valueMem.size()
                    : "covering gen exceeds pre-extended valueMem: off=" + genFileOffset + " len=" + genDataSize + " size=" + bwdOwner.valueMem.size();
            if (genFileOffset + genDataSize > bwdOwner.valueMem.size()) {
                throw CairoException.critical(0).put("covering gen data exceeds mapped valueMem [off=").put(genFileOffset).put(", len=").put(genDataSize).put(", size=").put(bwdOwner.valueMem.size()).put(']');
            }
            if (!bwdOwner.isFrozen()) {
                Unsafe.loadFence();
            }
            long genAddr = bwdOwner.valueMem.addressOf(genFileOffset);

            this.isFlatMode = false;
            this.sealedGenKeyCount = genKeyCount;

            int stride = requestedKey / PostingIndexUtils.DENSE_STRIDE;
            int localKey = requestedKey % PostingIndexUtils.DENSE_STRIDE;
            cacheSidecarKeyAddrs(stride, localKey);
            int siSize = PostingIndexUtils.strideIndexSize(genKeyCount);
            long strideOff = Unsafe.getLong(genAddr + (long) stride * Long.BYTES);
            long nextStrideOff = Unsafe.getLong(genAddr + (long) (stride + 1) * Long.BYTES);
            // Empty stride: writer records strideOff[s] == strideOff[s+1] when
            // stride s contributed no bytes. Reading on would interpret the next
            // stride's bytes here.
            if (nextStrideOff == strideOff) {
                this.encodedBlockCount = 0;
                this.currentBlock = -1;
                this.blockBufferPos = -1;
                return;
            }
            long strideFileOffset = genFileOffset + siSize + strideOff;
            long strideAddr = genAddr + siSize + strideOff;
            int ks = PostingIndexUtils.keysInStride(genKeyCount, stride);
            byte mode = Unsafe.getByte(strideAddr);
            if (mode != PostingIndexUtils.STRIDE_MODE_FLAT && mode != PostingIndexUtils.STRIDE_MODE_DELTA) {
                throw CairoException.critical(0).put(INDEX_CORRUPT).put(": bad stride mode [mode=").put(mode).put(']');
            }

            if (mode == PostingIndexUtils.STRIDE_MODE_FLAT) {
                int bitWidth = Unsafe.getByte(strideAddr + 1) & 0xFF;
                long baseValue = Unsafe.getLong(strideAddr + PostingIndexUtils.STRIDE_FLAT_BASE_OFFSET);
                long prefixAddr = strideAddr + PostingIndexUtils.STRIDE_FLAT_PREFIX_COUNTS_OFFSET;
                int startCount = Unsafe.getInt(prefixAddr + (long) localKey * Integer.BYTES);
                int endCount = Unsafe.getInt(prefixAddr + (long) (localKey + 1) * Integer.BYTES);
                int count = endCount - startCount;
                this.denseVarKeyStartCount = startCount;

                if (count == 0) {
                    this.encodedBlockCount = 0;
                    this.currentBlock = -1;
                    this.blockBufferPos = -1;
                    return;
                }

                int flatHeaderSize = PostingIndexUtils.strideFlatHeaderSize(ks);
                long dataAddr = strideAddr + flatHeaderSize;

                int effectiveStart = startCount;
                int effectiveEnd = endCount;
                if (bitWidth == 0) {
                    if (baseValue < minValue || (maxValue < Long.MAX_VALUE && baseValue > maxValue)) {
                        effectiveEnd = effectiveStart;
                    }
                } else {
                    if (minValue > 0) {
                        int lo = startCount, hi = endCount;
                        while (lo < hi) {
                            int mid = (lo + hi) >>> 1;
                            long val = BitpackUtils.unpackValue(dataAddr, mid, bitWidth, baseValue);
                            if (val < minValue) {
                                lo = mid + 1;
                            } else {
                                hi = mid;
                            }
                        }
                        effectiveStart = lo;
                    }
                    if (maxValue < Long.MAX_VALUE && effectiveStart < effectiveEnd) {
                        int lo = effectiveStart, hi = effectiveEnd;
                        while (lo < hi) {
                            int mid = (lo + hi) >>> 1;
                            long val = BitpackUtils.unpackValue(dataAddr, mid, bitWidth, baseValue);
                            if (val > maxValue) {
                                hi = mid;
                            } else {
                                lo = mid + 1;
                            }
                        }
                        effectiveEnd = lo;
                    }
                }
                int effectiveCount = effectiveEnd - effectiveStart;

                if (effectiveCount == 0) {
                    this.encodedBlockCount = 0;
                    this.currentBlock = -1;
                    this.blockBufferPos = -1;
                    return;
                }

                int flatHeaderSizeForOffset = PostingIndexUtils.strideFlatHeaderSize(ks);
                this.isFlatMode = true;
                this.flatBitWidth = bitWidth;
                this.flatBaseValue = baseValue;
                this.flatDataOffset = strideFileOffset + flatHeaderSizeForOffset;
                this.encodedBlockCount = 0;
                this.currentBlock = -1;
                this.sidecarStrideKeyStart = effectiveStart - startCount;
                if (isSingleRow) {
                    long lastVal = bitWidth == 0 ? baseValue : BitpackUtils.unpackValue(dataAddr, effectiveEnd - 1, bitWidth, baseValue);
                    this.isFlatMode = false;
                    this.flatRemaining = 0;
                    this.encodedBlockCount = 0;
                    this.currentBlock = -1;
                    this.blockBufferPos = -1;
                    this.constantDeltaValue = lastVal;
                    this.constantDeltaStep = 0;
                    this.constantDeltaRemaining = 1;
                    this.sidecarOrdinal = effectiveCount;
                    this.bufferRangeChecked = true;
                    return;
                }

                int batch = Math.min(effectiveCount, PostingIndexUtils.PACKED_BATCH_SIZE);
                int batchStart = effectiveStart + effectiveCount - batch;
                ensureBuffer(batch);
                BitpackUtils.unpackValuesFrom(dataAddr, batchStart, batch, bitWidth, baseValue, blockBufferAddr);
                this.blockBufferMinPos = 0;
                this.efBatchLoWord = Integer.MAX_VALUE;
                this.blockBufferPos = batch - 1;
                this.flatStartIdx = batchStart;
                this.flatRemaining = effectiveCount - batch;
                // Set sidecar ordinal to just past the end so first hasNext decrement lands correctly
                this.sidecarOrdinal = effectiveCount;
                this.bufferRangeChecked = true;
                return;
            }

            long countsAddr = strideAddr + PostingIndexUtils.STRIDE_MODE_PREFIX_SIZE;
            int totalValueCount = Unsafe.getInt(countsAddr + (long) localKey * Integer.BYTES);
            this.sidecarStrideKeyStart = 0;
            if (bwdOwner.hasVarCoverColumns && !isSkippingSidecarCache) {
                int deltaKeyStartCount = 0;
                for (int k = 0; k < localKey; k++) {
                    deltaKeyStartCount += Unsafe.getInt(countsAddr + (long) k * Integer.BYTES);
                }
                this.denseVarKeyStartCount = deltaKeyStartCount;
            }
            long offsetsBase = countsAddr + (long) ks * Integer.BYTES;
            long dataOffset = Unsafe.getLong(offsetsBase + (long) localKey * Long.BYTES);
            long dataEndOffset = Unsafe.getLong(offsetsBase + (long) (localKey + 1) * Long.BYTES);
            int deltaHeaderSize = PostingIndexUtils.strideDeltaHeaderSize(ks);
            long encodedOffset = strideFileOffset + deltaHeaderSize + dataOffset;

            if (totalValueCount == 0) {
                this.encodedBlockCount = 0;
                this.currentBlock = -1;
                this.blockBufferPos = -1;
                return;
            }

            // Set sidecar ordinal to just past the end for reverse iteration
            this.sidecarOrdinal = totalValueCount;

            readDeltaBlockMetadata(encodedOffset, (int) (dataEndOffset - dataOffset), totalValueCount);
        }

        private void loadSparseGenByPrefixSum(int gen) {
            this.isCurrentGenDense = false;
            this.bufferRangeChecked = false;
            // Clear the EF flag up front so a previous gen's EF mode never
            // survives into this gen's load. The early-return "no data for this
            // key" paths below reset encodedBlockCount and isFlatMode but not
            // isEFMode; without this, a stale isEFMode makes the build-mode
            // cache-add guard (hasNext -> advanceToPrevRelevantGen) record a
            // bogus (gen, posInGen) entry for a gen that has no values for the
            // key. Replaying that entry then reads the wrong key's posting list
            // (or an out-of-bounds offset). readDeltaBlockMetadata sets the flag
            // correctly when this gen actually has data.
            this.isEFMode = false;
            this.blockBufferMinPos = 0;
            this.efBatchLoWord = Integer.MAX_VALUE;
            this.constantDeltaRemaining = 0;
            if (!isSkippingSidecarCache) {
                computePerColumnSidecarOffsets(gen);
            }
            long genFileOffset = bwdOwner.genLookup.getGenFileOffset(gen);
            long genDataSize = bwdOwner.genLookup.getGenDataSize(gen);
            int genKeyCount = bwdOwner.genLookup.getGenKeyCount(gen);
            int activeKeyCount = -genKeyCount;

            // Invariant: valueMem is pre-extended to its full published size
            // (valueMemSize) by the synchronous read setup (of -> mapValueMem /
            // reloadConditionally -> changeSize) and, for the parallel-decode
            // path, once up front by warmForKeys. No gen load may therefore need
            // to grow valueMem here; if it could, a worker decode would trigger a
            // remap and invalidate raw page addresses held by sibling cursors.
            assert genFileOffset + genDataSize <= bwdOwner.valueMem.size()
                    : "covering gen exceeds pre-extended valueMem: off=" + genFileOffset + " len=" + genDataSize + " size=" + bwdOwner.valueMem.size();
            if (genFileOffset + genDataSize > bwdOwner.valueMem.size()) {
                throw CairoException.critical(0).put("covering gen data exceeds mapped valueMem [off=").put(genFileOffset).put(", len=").put(genDataSize).put(", size=").put(bwdOwner.valueMem.size()).put(']');
            }
            if (!bwdOwner.isFrozen()) {
                Unsafe.loadFence();
            }
            long genAddr = bwdOwner.valueMem.addressOf(genFileOffset);

            int minKey = bwdOwner.genLookup.getGenMinKey(gen);
            int maxKey = bwdOwner.genLookup.getGenMaxKey(gen);
            if (requestedKey < minKey || requestedKey > maxKey) {
                this.encodedBlockCount = 0;
                this.currentBlock = -1;
                this.blockBufferPos = -1;
                this.isFlatMode = false;
                return;
            }

            long prefixSumAddr = bwdOwner.valueMem.addressOf(bwdOwner.genLookup.getGenPrefixSumOffset(gen, bwdOwner.valueMem));
            int k = requestedKey - minKey;
            int start = Unsafe.getInt(prefixSumAddr + (long) k * Integer.BYTES);
            int end = Unsafe.getInt(prefixSumAddr + (long) (k + 1) * Integer.BYTES);
            if (start == end) {
                this.encodedBlockCount = 0;
                this.currentBlock = -1;
                this.blockBufferPos = -1;
                this.isFlatMode = false;
                return;
            }

            this.isFlatMode = false;
            this.sparseGenLoadedIdx = start;

            int headerSize = PostingIndexUtils.genHeaderSizeSparse(activeKeyCount);
            long countsBase = genAddr + (long) activeKeyCount * Integer.BYTES;
            long offsetsBase = countsBase + (long) activeKeyCount * Integer.BYTES;
            int totalValueCount = Unsafe.getInt(countsBase + (long) start * Integer.BYTES);
            long dataOffset = Unsafe.getLong(offsetsBase + (long) start * Long.BYTES);
            long dataEndOffset = start + 1 < activeKeyCount
                    ? Unsafe.getLong(offsetsBase + (long) (start + 1) * Long.BYTES)
                    : bwdOwner.genLookup.getGenPrefixSumOffset(gen, bwdOwner.valueMem) - genFileOffset - headerSize;
            long encodedOffset = genFileOffset + headerSize + dataOffset;

            if (totalValueCount == 0) {
                this.encodedBlockCount = 0;
                this.currentBlock = -1;
                this.blockBufferPos = -1;
                return;
            }

            // For sparse gens, compute sidecar base and set ordinal past the end.
            // The base = sum(counts[0..start)) is O(1) via the reader-scoped memo
            // instead of an O(start) scan of counts[] on every cursor open;
            // version-guarded on the gen snapshot. The bwd reader emits values in
            // descending order, so it starts one past the key's last covered
            // value and decrements — hence "+ totalValueCount".
            // See SparseGenSidecarPrefixSum.
            if (bwdOwner.coverCount > 0 && !isSkippingSidecarCache) {
                int sidecarBase = bwdOwner.sidecarPrefixSum.baseOrdinal(
                        bwdOwner.genLookup.getCacheVersion(), bwdOwner.genCount, gen, start, countsBase, activeKeyCount, bwdOwner.isFrozen());
                this.sidecarOrdinal = sidecarBase + totalValueCount;
            } else {
                this.sidecarOrdinal = totalValueCount;
            }

            readDeltaBlockMetadata(encodedOffset, (int) (dataEndOffset - dataOffset), totalValueCount);
        }

        private void loadSparseGenDirect(int gen, int idx) {
            this.isCurrentGenDense = false;
            this.bufferRangeChecked = false;
            // See loadSparseGenByPrefixSum: clear the EF flag and constant-delta
            // state so a previous gen cannot leak past this gen's empty
            // (totalValueCount == 0) early return and make hasNext re-decode the prior gen.
            this.isEFMode = false;
            this.blockBufferMinPos = 0;
            this.efBatchLoWord = Integer.MAX_VALUE;
            this.constantDeltaRemaining = 0;
            if (!isSkippingSidecarCache) {
                computePerColumnSidecarOffsets(gen);
            }
            long genFileOffset = bwdOwner.genLookup.getGenFileOffset(gen);
            long genDataSize = bwdOwner.genLookup.getGenDataSize(gen);
            int genKeyCount = bwdOwner.genLookup.getGenKeyCount(gen);
            int activeKeyCount = -genKeyCount;

            // Invariant: valueMem is pre-extended to its full published size
            // (valueMemSize) by the synchronous read setup (of -> mapValueMem /
            // reloadConditionally -> changeSize) and, for the parallel-decode
            // path, once up front by warmForKeys. No gen load may therefore need
            // to grow valueMem here; if it could, a worker decode would trigger a
            // remap and invalidate raw page addresses held by sibling cursors.
            assert genFileOffset + genDataSize <= bwdOwner.valueMem.size()
                    : "covering gen exceeds pre-extended valueMem: off=" + genFileOffset + " len=" + genDataSize + " size=" + bwdOwner.valueMem.size();
            if (genFileOffset + genDataSize > bwdOwner.valueMem.size()) {
                throw CairoException.critical(0).put("covering gen data exceeds mapped valueMem [off=").put(genFileOffset).put(", len=").put(genDataSize).put(", size=").put(bwdOwner.valueMem.size()).put(']');
            }
            if (!bwdOwner.isFrozen()) {
                Unsafe.loadFence();
            }
            long genAddr = bwdOwner.valueMem.addressOf(genFileOffset);

            this.isFlatMode = false;

            int headerSize = PostingIndexUtils.genHeaderSizeSparse(activeKeyCount);
            long countsBase = genAddr + (long) activeKeyCount * Integer.BYTES;
            long offsetsBase = countsBase + (long) activeKeyCount * Integer.BYTES;
            int totalValueCount = Unsafe.getInt(countsBase + (long) idx * Integer.BYTES);
            long dataOffset = Unsafe.getLong(offsetsBase + (long) idx * Long.BYTES);
            long dataEndOffset = idx + 1 < activeKeyCount
                    ? Unsafe.getLong(offsetsBase + (long) (idx + 1) * Long.BYTES)
                    : bwdOwner.genLookup.getGenPrefixSumOffset(gen, bwdOwner.valueMem) - genFileOffset - headerSize;
            long encodedOffset = genFileOffset + headerSize + dataOffset;

            if (totalValueCount == 0) {
                this.encodedBlockCount = 0;
                this.currentBlock = -1;
                this.blockBufferPos = -1;
                return;
            }

            // For sparse gens, compute sidecar base and set ordinal past the end.
            // O(1) via the reader-scoped memo instead of an O(idx) scan of counts[]
            // on every cursor open; version-guarded on the gen snapshot. See the
            // sibling loadSparseGenByPrefixSum and SparseGenSidecarPrefixSum.
            if (bwdOwner.coverCount > 0 && !isSkippingSidecarCache) {
                int sidecarBase = bwdOwner.sidecarPrefixSum.baseOrdinal(
                        bwdOwner.genLookup.getCacheVersion(), bwdOwner.genCount, gen, idx, countsBase, activeKeyCount, bwdOwner.isFrozen());
                this.sidecarOrdinal = sidecarBase + totalValueCount;
            } else {
                this.sidecarOrdinal = totalValueCount;
            }

            readDeltaBlockMetadata(encodedOffset, (int) (dataEndOffset - dataOffset), totalValueCount);
        }

        private void readDeltaBlockMetadata(long encodedOffset, int encodedSize, int totalValueCount) {
            final long memSize = bwdOwner.valueMem.size();
            if (encodedOffset < 0 || encodedOffset + Integer.BYTES > memSize) {
                throw CairoException.critical(0).put(INDEX_CORRUPT).put(": encoded delta offset out of bounds [off=").put(encodedOffset).put(", size=").put(memSize).put(']');
            }
            long baseAddr = bwdOwner.valueMem.addressOf(0);
            long pos = encodedOffset;
            int firstWord = Unsafe.getInt(baseAddr + pos);
            if (firstWord == PostingIndexUtils.EF_FORMAT_SENTINEL) {
                if (encodedOffset + 17L > memSize) {
                    throw CairoException.critical(0).put(INDEX_CORRUPT).put(": truncated EF header [off=").put(encodedOffset).put(", size=").put(memSize).put(']');
                }
                pos += 4;
                int efTotalCount = Unsafe.getInt(baseAddr + pos);
                pos += 4;
                efL = Unsafe.getByte(baseAddr + pos) & 0xFF;
                pos += 1;
                long u = Unsafe.getLong(baseAddr + pos);
                pos += 8;
                if (efTotalCount < 0) {
                    throw CairoException.critical(0).put(INDEX_CORRUPT).put(": negative EF total count [count=").put(efTotalCount).put(']');
                }
                if (efL > 63) {
                    throw CairoException.critical(0).put(INDEX_CORRUPT).put(": invalid EF bitsL [bitsL=").put(efL).put(']');
                }
                efLowMask = (1L << efL) - 1;
                efLowOffset = pos;
                int lowBytes = PostingIndexUtils.efLowBytesAligned(efTotalCount, efL);
                if (lowBytes < 0 || lowBytes > memSize - pos) {
                    throw CairoException.critical(0).put(INDEX_CORRUPT).put(": EF low bits exceed valueMem [lowBytes=").put(lowBytes).put(']');
                }
                this.efLowBytes = lowBytes;
                this.efTotalCount = efTotalCount;
                efHighOffset = pos + lowBytes;
                final long highMax = u >>> efL;
                final long highBits = (long) efTotalCount + highMax;
                if (highMax < 0 || highBits < 0 || highBits > Long.MAX_VALUE - 63L) {
                    throw CairoException.critical(0).put(INDEX_CORRUPT).put(": EF high bit count overflow");
                }
                final long efNumHighWordsLong = (highBits + 63L) >>> 6;
                if (efHighOffset > memSize || efNumHighWordsLong > (memSize - efHighOffset) / Long.BYTES || efNumHighWordsLong > Integer.MAX_VALUE) {
                    throw CairoException.critical(0).put(INDEX_CORRUPT).put(": EF high vector exceeds valueMem");
                }
                int efNumHighWords = (int) efNumHighWordsLong;
                this.efNumHighWords = efNumHighWords;
                if (isSingleRow && efTotalCount > 0 && efTotalCount == totalValueCount) {
                    int w = efNumHighWords - 1;
                    long word = 0;
                    while (w >= 0 && (word = Unsafe.getLong(baseAddr + efHighOffset + (long) w * 8)) == 0) {
                        w--;
                    }
                    if (w >= 0) {
                        int globalIdx = efTotalCount - 1;
                        int bit = 63 - Long.numberOfLeadingZeros(word);
                        long highValue = (long) w * 64 + bit - globalIdx;
                        long low = PostingIndexUtils.readBitsWord(baseAddr + efLowOffset, (long) globalIdx * efL, efL) & efLowMask;
                        long lastVal = (highValue << efL) | low;
                        if (lastVal < minValue) {
                            isEFMode = false;
                            isEFRanked = false;
                            encodedBlockCount = 0;
                            isFlatMode = false;
                            currentBlock = -1;
                            blockBufferPos = -1;
                            return;
                        }
                        if (lastVal <= maxValue) {
                            constantDeltaValue = lastVal;
                            constantDeltaStep = 0;
                            constantDeltaRemaining = 1;
                            isEFMode = false;
                            isEFRanked = false;
                            encodedBlockCount = 0;
                            isFlatMode = false;
                            currentBlock = -1;
                            blockBufferPos = -1;
                            return;
                        }
                    }
                }
                efBlobOffset = encodedOffset;
                efBlobSize = encodedSize;
                efRankBeforeHighWord = 0;
                efRankedCheckpoint = -1;
                isEFRanked = PostingIndexUtils.hasEfRankTrailer(baseAddr + encodedOffset, encodedSize);
                if (!isEFRanked) {
                    // Legacy EF has no persisted rank metadata. Preserve compatibility with the
                    // existing lazy directory; newly written ranked EF never takes this scan or
                    // allocation path.
                    if (efNumHighWords > efRankDirCapacity) {
                        int newCap = Math.max(efNumHighWords, efRankDirCapacity * 2);
                        efRankDirAddr = Unsafe.realloc(
                                efRankDirAddr,
                                (long) efRankDirCapacity * Integer.BYTES,
                                (long) newCap * Integer.BYTES,
                                MemoryTag.NATIVE_INDEX_READER
                        );
                        efRankDirCapacity = newCap;
                    }
                    long cumulative = 0L;
                    for (int w = 0; w < efNumHighWords; w++) {
                        if (cumulative > Integer.MAX_VALUE) {
                            throw CairoException.critical(0).put(INDEX_CORRUPT).put(": EF rank overflow");
                        }
                        Unsafe.putInt(efRankDirAddr + (long) w * Integer.BYTES, (int) cumulative);
                        cumulative += Long.bitCount(Unsafe.getLong(baseAddr + efHighOffset + (long) w * 8));
                    }
                }
                efHighWordIdx = efNumHighWords - 1;
                efBatchLoWord = Integer.MAX_VALUE;
                efBatchStartRank = 0;
                efBatchRankBeforeWord = 0;
                isEFMode = true;
                encodedBlockCount = 0;
                isFlatMode = false;
                currentBlock = -1;
                blockBufferMinPos = 0;
                blockBufferPos = -1;
                return;
            }
            isEFMode = false;
            isEFRanked = false;
            if (firstWord < 0 || firstWord > (totalValueCount + PostingIndexUtils.BLOCK_CAPACITY - 1) / PostingIndexUtils.BLOCK_CAPACITY) {
                throw CairoException.critical(0).put("corrupt posting index: invalid block count [blockCount=")
                        .put(firstWord).put(", totalValues=").put(totalValueCount).put(']');
            }
            pos += 4;

            srcValueCountsOffset = pos;
            pos += firstWord;

            srcFirstValuesOffset = pos;
            pos += (long) firstWord * Long.BYTES;

            srcMinDeltasOffset = pos;
            pos += (long) firstWord * Long.BYTES;

            srcBitWidthsOffset = pos;
            pos += firstWord;

            if (firstWord > 1) {
                srcPackedOffsetsOffset = pos;
                pos += (long) firstWord * Long.BYTES;
            } else {
                srcPackedOffsetsOffset = 0;
            }

            packedDataStartOffset = pos;

            int endBlock = firstWord;
            if (maxValue < Long.MAX_VALUE && firstWord > 1
                    && Unsafe.getLong(baseAddr + srcFirstValuesOffset + (long) (firstWord - 1) * Long.BYTES) > maxValue) {
                int lo = 0, hi = firstWord - 1;
                while (lo < hi) {
                    int mid = (lo + hi + 1) >>> 1;
                    if (Unsafe.getLong(baseAddr + srcFirstValuesOffset + (long) mid * Long.BYTES) <= maxValue) {
                        lo = mid;
                    } else {
                        hi = mid - 1;
                    }
                }
                endBlock = lo + 1;
            }

            int startBlock = 0;
            if (minValue > 0 && firstWord > 1) {
                int lo = 0, hi = firstWord - 1;
                while (lo < hi) {
                    int mid = (lo + hi + 1) >>> 1;
                    if (Unsafe.getLong(baseAddr + srcFirstValuesOffset + (long) mid * Long.BYTES) <= minValue) {
                        lo = mid;
                    } else {
                        hi = mid - 1;
                    }
                }
                startBlock = lo;
            }

            // Adjust sidecar ordinal for trimmed trailing blocks — those values
            // are never iterated, so the ordinal must not count them.
            if (endBlock < firstWord && bwdOwner.coverCount > 0) {
                int trailingTrimmedCount = 0;
                for (int b = endBlock; b < firstWord; b++) {
                    trailingTrimmedCount += Unsafe.getByte(baseAddr + srcValueCountsOffset + b) & 0xFF;
                }
                this.sidecarOrdinal -= trailingTrimmedCount;
            }

            this.encodedBlockCount = endBlock;
            this.currentBlock = endBlock - 1;
            this.minBlock = startBlock;
            this.blockBufferMinPos = 0;
            this.efBatchLoWord = Integer.MAX_VALUE;
            this.blockBufferPos = -1;
        }

        @Override
        protected int takeDecoded(long address, int count, int rowOffset) {
            final long offset = rowOffset - minValue;
            int taken;
            if (constantDeltaRemaining > 0) {
                taken = Math.min(count, constantDeltaRemaining);
                while (taken > 0 && constantDeltaValue + (taken - 1) * constantDeltaStep < minValue) {
                    taken--;
                }
                for (int i = 0; i < taken; i++) {
                    Unsafe.putInt(address + ((long) i << 2), (int) (constantDeltaValue + offset + i * constantDeltaStep));
                }
                constantDeltaValue += taken * constantDeltaStep;
                constantDeltaRemaining -= taken;
            } else {
                final long values = blockBufferAddr + ((long) blockBufferPos << 3);
                taken = Math.min(count, Math.max(0, blockBufferPos - blockBufferMinPos + 1));
                // the last row was in the range, so those before it are not behind its end
                while (!bufferRangeChecked && taken > 0 && Unsafe.getLong(values - ((long) (taken - 1) << 3)) < minValue) {
                    taken--;
                }
                for (int i = 0; i < taken; i++) {
                    Unsafe.putInt(address + ((long) i << 2), (int) (Unsafe.getLong(values - ((long) i << 3)) + offset));
                }
                blockBufferPos -= taken;
            }
            if (bwdOwner.coverCount > 0) {
                sidecarOrdinal -= taken;
                cachedSidecarIdx -= taken;
            }
            return taken;
        }

        void of(int key, long minValue, long maxValue) {
            this.cursorGenCount = bwdOwner.genCount;
            clearBlockState();
            this.hasLiveBlockState = true;
            resetCoveringState();
            builderEntries.clear();
            isCacheReplayMode = false;
            cacheReplayPos = 0;
            cacheReplayEnd = 0;
            this.minValue = minValue;
            this.maxValue = maxValue;

            if (bwdOwner.keyCount == 0 || key < 0 || key >= bwdOwner.keyCount || cursorGenCount == 0) {
                this.requestedKey = -1;
                currentGen = -1;
                return;
            }

            this.requestedKey = key;

            // Fast path: sealed single-generation dense index. No advance machinery
            // needed; cache offers no win because there is no SBBF skip to amortize
            // and dense gens never read prefix sums.
            if (cursorGenCount == 1 && bwdOwner.genLookup.getGenKeyCount(0) >= 0) {
                this.currentGen = -1;
                loadDenseGenerationCached(0);
                return;
            }

            this.currentGen = cursorGenCount;

            long packedSlot = bwdOwner.genLookup.cacheLookup(key);
            if (packedSlot != PostingGenLookup.CACHE_NOT_PRESENT) {
                isCacheReplayMode = true;
                cacheReplayPos = PostingGenLookup.unpackEntryStart(packedSlot);
                cacheReplayEnd = cacheReplayPos + PostingGenLookup.unpackEntryCount(packedSlot);
                cacheVersionAtOf = bwdOwner.genLookup.getCacheVersion();
            }

            if (advanceToPrevRelevantGen()) {
                currentGen = -1;
                encodedBlockCount = 0;
                currentBlock = -1;
                blockBufferPos = -1;
                blockBufferMinPos = 0;
                efBatchLoWord = Integer.MAX_VALUE;
                constantDeltaRemaining = 0;
            }
        }

        protected void releaseResources() {
            if (blockBufferAddr != 0) {
                Unsafe.free(blockBufferAddr, (long) blockBufferCapacity * Long.BYTES, MemoryTag.NATIVE_INDEX_READER);
                blockBufferAddr = 0;
                blockBufferCapacity = 0;
            }
            if (efRankDirAddr != 0) {
                Unsafe.free(efRankDirAddr, (long) efRankDirCapacity * Integer.BYTES, MemoryTag.NATIVE_INDEX_READER);
                efRankDirAddr = 0;
                efRankDirCapacity = 0;
            }
            closeCoveringResources();
        }
    }

    private static class NullCursor extends Cursor {
        private long nullCount;
        private long nullPos;

        NullCursor(PostingIndexBwdReader owner) {
            super(owner);
        }

        @Override
        public void close() {
            // See Cursor.close(): detached cursors bypass the operating-thread
            // gate and the pool, freeing their own native scratch directly.
            if (isDetached) {
                releaseResources();
                return;
            }
            // See Cursor.close(): re-pool only while the reader is open and on the
            // reader's operating thread; otherwise release directly.
            if (canRepool(bwdOwner.freeNullCursors.size())) {
                isPooled = true;
                closeCoveringResources();
                if (efRankDirAddr != 0) {
                    Unsafe.free(efRankDirAddr, (long) efRankDirCapacity * Integer.BYTES, MemoryTag.NATIVE_INDEX_READER);
                    efRankDirAddr = 0;
                    efRankDirCapacity = 0;
                }
                resetCoveringState();
                bwdOwner.freeNullCursors.add(this);
                return;
            }
            releaseResources();
        }

        @Override
        public int readSingleForKey(int key, long minValue, long maxValue) {
            if (bwdOwner.hasImplicitNulls(key, minValue)) {
                of(key, minValue, bwdOwner.entryMaxValue >= 0 ? Math.min(maxValue, bwdOwner.entryMaxValue) : maxValue);
                nullPos = nullCount = Math.min(bwdOwner.columnTop, maxValue == Long.MAX_VALUE ? Long.MAX_VALUE : maxValue + 1);
                return readSingle();
            }
            nullPos = nullCount = minValue;
            return super.readSingleForKey(key, minValue, maxValue);
        }

        @Override
        public boolean hasNext() {
            if (super.hasNext()) {
                return true;
            }
            if (--nullPos >= minValue) {
                next = nullPos;
                cachedSidecarIdx = -1;
                return true;
            }
            return false;
        }

        @Override
        public int nextRows(long address, int count, int rowOffset) {
            int written = super.nextRows(address, count, rowOffset);
            while (written < count && --nullPos >= minValue) {
                Unsafe.putInt(address + ((long) written++ << 2), (int) (nullPos + rowOffset - minValue));
            }
            return written;
        }

        @Override
        public long size() {
            // nullCount is set in getCursor from the unclamped caller maxValue
            // and never mutates during iteration; using it directly avoids the
            // Cursor.maxValue field, which now holds the entryMaxValue-clamped
            // bound and would under-count nulls when entryMaxValue < columnTop.
            long indexSize = super.size();
            return indexSize < 0 ? -1 : indexSize + Math.max(0L, nullCount - minValue);
        }
    }
}
