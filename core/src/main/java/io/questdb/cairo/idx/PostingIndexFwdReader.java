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
import io.questdb.cairo.EmptyRowCursor;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.Nullable;

public class PostingIndexFwdReader extends AbstractPostingIndexReader {
    private static final int EF_CHUNK_BATCH_SIZE = 512;
    private static final int MIN_BUFFER_CAPACITY = 4;
    private final ObjList<Cursor> freeCursors = new ObjList<>();
    private final ObjList<NullCursor> freeNullCursors = new ObjList<>();

    public PostingIndexFwdReader(
            CairoConfiguration configuration,
            Path path,
            CharSequence name,
            long columnNameTxn,
            long partitionTxn,
            long columnTop
    ) {
        of(configuration, path, name, columnNameTxn, partitionTxn, columnTop, null, null, 0);
    }

    public PostingIndexFwdReader(
            CairoConfiguration configuration,
            Path path,
            CharSequence name,
            long columnNameTxn,
            long partitionTxn,
            long columnTop,
            io.questdb.cairo.sql.RecordMetadata metadata,
            io.questdb.cairo.ColumnVersionReader columnVersionReader,
            long partitionTimestamp
    ) {
        of(configuration, path, name, columnNameTxn, partitionTxn, columnTop, metadata, columnVersionReader, partitionTimestamp);
    }

    public PostingIndexFwdReader(
            CairoConfiguration configuration,
            Path path,
            CharSequence name,
            long columnNameTxn,
            long partitionTxn,
            long columnTop,
            io.questdb.cairo.sql.RecordMetadata metadata,
            io.questdb.cairo.ColumnVersionReader columnVersionReader,
            long partitionTimestamp,
            long pinnedTableTxn
    ) {
        setPinnedTableTxn(pinnedTableTxn);
        of(configuration, path, name, columnNameTxn, partitionTxn, columnTop, metadata, columnVersionReader, partitionTimestamp);
    }

    PostingIndexFwdReader(
            CairoConfiguration configuration,
            Path path,
            CharSequence name,
            long columnNameTxn,
            long partitionTxn,
            long columnTop,
            io.questdb.cairo.sql.RecordMetadata metadata,
            @Nullable LongList coveredColumnNameTxnsOverride
    ) {
        setCoveredColumnNameTxnsOverride(coveredColumnNameTxnsOverride);
        of(configuration, path, name, columnNameTxn, partitionTxn, columnTop, metadata, null, 0);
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

        // Clamp the index-walked range to the picked chain entry's
        // tracked maxValue. Writers can leave dirty (key, rowId) entries
        // in .pv past the chain entry's coverage (e.g. an O3 split that
        // shrinks the partition before the next reseal evicts them, or
        // a stale generation a sparse-gen append later supersedes); the
        // entry's MAX_VALUE field is the boundary between clean and
        // dirty rows, and the reader is the only place that can skip
        // them without a full reseal. Implicit nulls (rows before
        // columnTop) are independent of the index and stay clamped by
        // columnTop only.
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
            nc.isSkippingSidecarCache = requiredCoverColumns == null || requiredCoverColumns.length == 0;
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
            nc.nullPos = minValue;
            final long hi = maxValue == Long.MAX_VALUE ? Long.MAX_VALUE : maxValue + 1;
            nc.nullCount = Math.min(columnTop, hi);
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
            c.isSkippingSidecarCache = requiredCoverColumns == null || requiredCoverColumns.length == 0;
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
     * Returns a cursor that a single worker thread owns outright: it is
     * constructed fresh (never popped from the shared freeCursors pool) and
     * marked detached, so its {@link Cursor#close()} frees its own native
     * scratch directly and never pushes back to the pool. This makes N such
     * cursors safe to iterate concurrently over ONE reader, provided the
     * reader's shared state was made read-only first via
     * {@link AbstractPostingIndexReader#warmForKeys}. Positioning is identical
     * to {@link #getCursor(int, long, long, int[])}; only the construct/close
     * lifecycle differs.
     * <p>
     * Unlike {@link #getCursor}, this does NOT stamp the operating-thread
     * tripwire: detached cursors are deliberately driven off the reader's
     * owning thread, and pooled cursors must not be in flight while detached
     * ones run (the warm/decode split in the async covered-decode pipeline
     * guarantees this).
     */
    @Override
    public RowCursor getDetachedCursor(int key, long minValue, long maxValue, int[] requiredCoverColumns) {
        reloadConditionally();
        return key < keyCount || hasImplicitNulls(key, minValue)
                ? getDetachedCursor(key, minValue, maxValue, requiredCoverColumns, null)
                : EmptyRowCursor.INSTANCE;
    }

    @Override
    public CoveringRowCursor getDetachedCursor(int key, long minValue, long maxValue, int[] requiredCoverColumns, @Nullable CoveringRowCursor reused) {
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
        cursor.isSkippingSidecarCache = requiredCoverColumns == null || requiredCoverColumns.length == 0;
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
            nulls.nullPos = minValue;
            nulls.nullCount = !hasImplicitNulls ? minValue : Math.min(columnTop, maxValue == Long.MAX_VALUE ? Long.MAX_VALUE : maxValue + 1);
        }
        return cursor;
    }

    private static class Cursor extends AbstractCoveringCursor {
        private final LongList builderEntries = new LongList();
        protected PostingIndexFwdReader fwdOwner;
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
        private int blockBufferEnd;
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
        private long efHighOffset;
        private int efHighWordIdx;
        private int efL;
        private int efLowBytes;
        private long efLowOffset;
        private int efNumHighWords;
        private int efOutputCount;
        private int efTotalCount;
        private int encodedBlockCount;
        private long encodedOffset;
        private long flatBaseValue;
        private int flatBitWidth;
        private long flatDataOffset;
        private int flatRemaining;
        private int flatStartIdx;
        private boolean isCacheReplayMode;
        private boolean isEFMode;
        private boolean isFlatMode;
        private long packedDataOffset;
        private int sparseGenLoadedIdx;
        private long srcBitWidthsOffset;

        Cursor(PostingIndexFwdReader owner) {
            super(owner);
            this.fwdOwner = owner;
        }

        void rebind(PostingIndexFwdReader nextOwner) {
            if (this.fwdOwner != nextOwner) {
                this.fwdOwner = nextOwner;
                rebindOwner(nextOwner);
            }
        }

        private long srcFirstValuesOffset;
        private long srcMinDeltasOffset;
        private long srcValueCountsOffset;
        private int totalValueCount;

        @Override
        public void close() {
            // Detached cursors are owned by a single worker thread that is, by
            // design, NOT the reader's owning thread; they never touch the
            // shared freeCursors pool. Free their native scratch directly and
            // skip both the operating-thread gate and the pool-push.
            if (isDetached) {
                releaseResources();
                return;
            }
            // Re-pool only while the reader is still open (a cursor that re-pools
            // after the reader closed would strand blockBufferAddr,
            // NATIVE_INDEX_READER, in a never-drained pool) and on the reader's
            // operating thread; off-thread closes release the cursor-local
            // buffers directly. See AbstractPostingIndexReader.isOperatingThread()
            // for the full rationale and the gate's limits.
            if (canRepool(fwdOwner.freeCursors.size())) {
                isPooled = true;
                closeCoveringResources();
                resetCoveringState();
                fwdOwner.freeCursors.add(this);
                return;
            }
            releaseResources();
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
                    if (value > maxValue) {
                        constantDeltaRemaining = 0;
                        return false;
                    }
                    next = value;
                    if (fwdOwner.coverCount > 0) {
                        cachedSidecarIdx = isCurrentGenDense
                                ? sidecarStrideKeyStart + sidecarOrdinal
                                : sidecarOrdinal;
                        sidecarOrdinal++;
                    }
                    return true;
                }

                // Serve from block buffer
                if (bufferRangeChecked) {
                    if (blockBufferPos < blockBufferEnd) {
                        this.next = Unsafe.getLong(blockBufferAddr + (long) blockBufferPos * Long.BYTES);
                        blockBufferPos++;
                        if (fwdOwner.coverCount > 0) {
                            cachedSidecarIdx = isCurrentGenDense
                                    ? sidecarStrideKeyStart + sidecarOrdinal
                                    : sidecarOrdinal;
                            sidecarOrdinal++;
                        }
                        return true;
                    }
                } else {
                    while (blockBufferPos < blockBufferEnd) {
                        long value = Unsafe.getLong(blockBufferAddr + (long) blockBufferPos * Long.BYTES);
                        blockBufferPos++;
                        if (value > maxValue) {
                            blockBufferPos = blockBufferEnd;
                            return false;
                        }
                        if (value >= minValue) {
                            this.next = value;
                            if (fwdOwner.coverCount > 0) {
                                cachedSidecarIdx = isCurrentGenDense
                                        ? sidecarStrideKeyStart + sidecarOrdinal
                                        : sidecarOrdinal;
                                sidecarOrdinal++;
                            }
                            return true;
                        }
                        if (fwdOwner.coverCount > 0) sidecarOrdinal++;
                    }
                }

                // Decode next block in current generation
                if (currentBlock < encodedBlockCount) {
                    decodeNextBlock();
                    continue;
                }

                // EF mode: decode next chunk
                if (isEFMode && efHighWordIdx < efNumHighWords && efOutputCount < efTotalCount) {
                    decodeNextEFChunk();
                    continue;
                }

                // Flat mode: decode next batch
                if (isFlatMode && flatRemaining > 0) {
                    decodeNextFlatBatch();
                    continue;
                }

                // Advance to next generation
                if (!advanceGeneration || !advanceToNextRelevantGen()) {
                    return false;
                }
            }
        }

        @Override
        public long next() {
            return next - minValue;
        }

        private boolean advanceToNextRelevantGen() {
            // Bail if cache was invalidated mid-iteration — replay pos would be stale.
            if (isCacheReplayMode && cacheVersionAtOf != fwdOwner.genLookup.getCacheVersion()) {
                return false;
            }
            currentGen++;
            while (currentGen < cursorGenCount) {
                int gkc = fwdOwner.genLookup.getGenKeyCount(currentGen);
                if (gkc >= 0) {
                    loadDenseGenerationCached(currentGen);
                    return true;
                }
                if (isCacheReplayMode) {
                    if (cacheReplayPos >= cacheReplayEnd) {
                        currentGen++;
                        continue;
                    }
                    long entry = fwdOwner.genLookup.cacheEntryAt(cacheReplayPos);
                    int hitGen = PostingGenLookup.unpackCacheGen(entry);
                    if (currentGen < hitGen) {
                        currentGen++;
                        continue;
                    }
                    cacheReplayPos++;
                    loadSparseGenDirect(currentGen, PostingGenLookup.unpackCachePosInGen(entry));
                    return true;
                }
                if (requestedKey < fwdOwner.genLookup.getGenMinKey(currentGen)
                        || requestedKey > fwdOwner.genLookup.getGenMaxKey(currentGen)) {
                    currentGen++;
                    continue;
                }
                if (fwdOwner.genLookup.notContainKey(fwdOwner.valueMem, currentGen, requestedKey)) {
                    currentGen++;
                    continue;
                }
                loadSparseGenByPrefixSum(currentGen);
                if (totalValueCount > 0 || encodedBlockCount > 0 || isFlatMode || isEFMode) {
                    builderEntries.add(PostingGenLookup.packCacheEntry(currentGen, sparseGenLoadedIdx));
                    return true;
                }
                currentGen++;
            }
            // Reached the end naturally. Commit accumulated entries iff we built them ourselves.
            // A detached (per-worker) cursor must NEVER mutate the shared reader's genLookup cache:
            // many workers run concurrently against one frozen reader, so the dispatch-thread warm
            // (populateCacheForKey, before freeze) is the only thing allowed to populate it. A
            // detached cursor that reaches here simply re-walked the gen read-only — correct, just
            // not memoized — so it must not race on putCacheEntries.
            if (!isCacheReplayMode && requestedKey >= 0 && !isDetached) {
                fwdOwner.genLookup.putCacheEntries(requestedKey, builderEntries);
            }
            return false;
        }

        private void clearBlockState() {
            this.encodedBlockCount = 0;
            this.currentBlock = 0;
            this.blockBufferPos = 0;
            this.blockBufferEnd = 0;
            this.constantDeltaRemaining = 0;
            this.isEFMode = false;
            this.efHighWordIdx = 0;
            this.efNumHighWords = 0;
            this.efLowBytes = 0;
            this.efOutputCount = 0;
            this.efTotalCount = 0;
            this.isFlatMode = false;
            this.flatRemaining = 0;
            this.totalValueCount = 0;
            this.bufferRangeChecked = false;
        }

        private void decodeNextBlock() {
            int b = currentBlock;
            long baseAddr = fwdOwner.valueMem.addressOf(0);
            int count = Unsafe.getByte(baseAddr + srcValueCountsOffset + b) & 0xFF;
            int bitWidth = Unsafe.getByte(baseAddr + srcBitWidthsOffset + b) & 0xFF;
            int numDeltas = count - 1;

            long firstValue = Unsafe.getLong(baseAddr + srcFirstValuesOffset + (long) b * Long.BYTES);
            currentBlock++;

            if (bitWidth == 0) {
                long minD = numDeltas > 0
                        ? Unsafe.getLong(baseAddr + srcMinDeltasOffset + (long) b * Long.BYTES)
                        : 0;
                long startValue = firstValue;
                int remaining = count;
                if (minValue > startValue) {
                    if (minD > 0) {
                        long skip = (minValue - startValue + minD - 1) / minD;
                        if (skip >= remaining) {
                            if (fwdOwner.coverCount > 0) sidecarOrdinal += remaining;
                            remaining = 0;
                        } else {
                            startValue += skip * minD;
                            if (fwdOwner.coverCount > 0) sidecarOrdinal += (int) skip;
                            remaining -= (int) skip;
                        }
                    } else {
                        if (fwdOwner.coverCount > 0) sidecarOrdinal += remaining;
                        remaining = 0;
                    }
                }
                constantDeltaValue = startValue;
                constantDeltaStep = minD;
                constantDeltaRemaining = remaining;
                blockBufferPos = 0;
                blockBufferEnd = 0;
                return;
            } else {
                // Variable-delta: decode to buffer
                ensureBuffer(count);
                Unsafe.putLong(blockBufferAddr, firstValue);
                if (numDeltas > 0) {
                    long minD = Unsafe.getLong(baseAddr + srcMinDeltasOffset + (long) b * Long.BYTES);
                    long scratchAddr = blockBufferAddr + Long.BYTES;
                    BitpackUtils.unpackAllValues(baseAddr + packedDataOffset, numDeltas, bitWidth, minD, scratchAddr);
                    packedDataOffset += BitpackUtils.packedDataSize(numDeltas, bitWidth);
                    long cumulative = firstValue;
                    for (int i = 0; i < numDeltas; i++) {
                        cumulative += Unsafe.getLong(scratchAddr + (long) i * Long.BYTES);
                        Unsafe.putLong(scratchAddr + (long) i * Long.BYTES, cumulative);
                    }
                }
            }
            blockBufferPos = 0;
            blockBufferEnd = count;
            bufferRangeChecked = false;
        }

        private void decodeNextEFChunk() {
            // Single-pass L1-tiled Rust SIMD decode across consecutive high-bit words.
            final int targetCap = Math.min(Math.max(efTotalCount, PostingIndexUtils.PACKED_BATCH_SIZE), EF_CHUNK_BATCH_SIZE);
            ensureBuffer(targetCap);
            final long baseAddr = fwdOwner.valueMem.addressOf(0);
            final long packed = NativeEliasFano.decodeChunk(
                    baseAddr + efLowOffset,
                    efLowBytes,
                    baseAddr + efHighOffset,
                    efNumHighWords,
                    efTotalCount,
                    efL,
                    efHighWordIdx,
                    efOutputCount,
                    Integer.MAX_VALUE,
                    blockBufferAddr,
                    blockBufferCapacity
            );
            final int decoded = NativeEliasFano.unpackDecodedCount(packed);
            efHighWordIdx = NativeEliasFano.unpackNextWordIdx(packed);
            efOutputCount += decoded;
            blockBufferPos = 0;
            blockBufferEnd = decoded;
            bufferRangeChecked = false;
        }

        private void decodeNextFlatBatch() {
            int batch = Math.min(flatRemaining, PostingIndexUtils.PACKED_BATCH_SIZE);
            ensureBuffer(batch);
            long baseAddr = fwdOwner.valueMem.addressOf(0);
            BitpackUtils.unpackValuesFrom(baseAddr + flatDataOffset, flatStartIdx, batch, flatBitWidth, flatBaseValue, blockBufferAddr);
            flatStartIdx += batch;
            flatRemaining -= batch;
            blockBufferPos = 0;
            blockBufferEnd = batch;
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
            this.sidecarOrdinal = 0;
            this.bufferRangeChecked = false;
            long genFileOffset = fwdOwner.genLookup.getGenFileOffset(gen);
            long genDataSize = fwdOwner.genLookup.getGenDataSize(gen);
            int genKeyCount = fwdOwner.genLookup.getGenKeyCount(gen);

            if (requestedKey >= genKeyCount) {
                clearBlockState();
                return;
            }

            // Invariant: valueMem is pre-extended to its full published size
            // (valueMemSize) by the synchronous read setup (of -> mapValueMem /
            // reloadConditionally -> changeSize) and, for the parallel-decode
            // path, once up front by warmForKeys. No gen load may therefore need
            // to grow valueMem here; if it could, a worker decode would trigger a
            // remap and invalidate raw page addresses held by sibling cursors.
            assert genFileOffset + genDataSize <= fwdOwner.valueMem.size()
                    : "covering gen exceeds pre-extended valueMem: off=" + genFileOffset + " len=" + genDataSize + " size=" + fwdOwner.valueMem.size();
            if (genFileOffset + genDataSize > fwdOwner.valueMem.size()) {
                throw CairoException.critical(0).put("covering gen data exceeds mapped valueMem [off=").put(genFileOffset).put(", len=").put(genDataSize).put(", size=").put(fwdOwner.valueMem.size()).put(']');
            }
            if (!fwdOwner.isFrozen()) {
                Unsafe.loadFence();
            }
            long genAddr = fwdOwner.valueMem.addressOf(genFileOffset);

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
                clearBlockState();
                return;
            }
            long strideFileOffset = genFileOffset + siSize + strideOff;
            long strideAddr = genAddr + siSize + strideOff;
            int ks = PostingIndexUtils.keysInStride(genKeyCount, stride);
            byte mode = Unsafe.getByte(strideAddr);
            assert mode == PostingIndexUtils.STRIDE_MODE_FLAT || mode == PostingIndexUtils.STRIDE_MODE_DELTA;

            if (mode == PostingIndexUtils.STRIDE_MODE_FLAT) {
                int bitWidth = Unsafe.getByte(strideAddr + 1) & 0xFF;
                long baseValue = Unsafe.getLong(strideAddr + PostingIndexUtils.STRIDE_FLAT_BASE_OFFSET);
                long prefixAddr = strideAddr + PostingIndexUtils.STRIDE_FLAT_PREFIX_COUNTS_OFFSET;
                int startCount = Unsafe.getInt(prefixAddr + (long) localKey * Integer.BYTES);
                int endCount = Unsafe.getInt(prefixAddr + (long) (localKey + 1) * Integer.BYTES);
                int count = endCount - startCount;
                this.denseVarKeyStartCount = startCount;

                if (count == 0) {
                    clearBlockState();
                    return;
                }

                int flatHeaderSize = PostingIndexUtils.strideFlatHeaderSize(ks);
                long dataAddr = strideAddr + flatHeaderSize;

                int effectiveStart = startCount;
                int effectiveCount = count;
                if (bitWidth == 0) {
                    if (baseValue < minValue || (maxValue < Long.MAX_VALUE && baseValue > maxValue)) {
                        effectiveCount = 0;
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
                        effectiveCount = endCount - effectiveStart;
                    }

                    if (maxValue < Long.MAX_VALUE && effectiveCount > 0) {
                        int lo = effectiveStart, hi = effectiveStart + effectiveCount;
                        while (lo < hi) {
                            int mid = (lo + hi) >>> 1;
                            long val = BitpackUtils.unpackValue(dataAddr, mid, bitWidth, baseValue);
                            if (val > maxValue) {
                                hi = mid;
                            } else {
                                lo = mid + 1;
                            }
                        }
                        effectiveCount = lo - effectiveStart;
                    }
                }

                if (effectiveCount == 0) {
                    clearBlockState();
                    return;
                }

                this.isFlatMode = true;
                this.flatBitWidth = bitWidth;
                this.flatBaseValue = baseValue;
                this.flatDataOffset = strideFileOffset + flatHeaderSize;
                this.encodedBlockCount = 0;
                this.currentBlock = 0;
                this.sidecarStrideKeyStart = effectiveStart - startCount;
                this.denseVarKeyStartCount = startCount;
                this.sidecarOrdinal = 0;

                int batch = Math.min(effectiveCount, PostingIndexUtils.PACKED_BATCH_SIZE);
                ensureBuffer(batch);
                BitpackUtils.unpackValuesFrom(dataAddr, effectiveStart, batch, bitWidth, baseValue, blockBufferAddr);
                this.blockBufferPos = 0;
                this.blockBufferEnd = batch;
                this.flatStartIdx = effectiveStart + batch;
                this.flatRemaining = effectiveCount - batch;
                this.bufferRangeChecked = true;
                return;
            }

            long countsAddr = strideAddr + PostingIndexUtils.STRIDE_MODE_PREFIX_SIZE;
            this.totalValueCount = Unsafe.getInt(countsAddr + (long) localKey * Integer.BYTES);
            this.sidecarStrideKeyStart = 0;
            this.sidecarOrdinal = 0;
            if (fwdOwner.hasVarCoverColumns && !isSkippingSidecarCache) {
                int deltaKeyStartCount = 0;
                for (int k = 0; k < localKey; k++) {
                    deltaKeyStartCount += Unsafe.getInt(countsAddr + (long) k * Integer.BYTES);
                }
                this.denseVarKeyStartCount = deltaKeyStartCount;
            }
            long offsetsBase = countsAddr + (long) ks * Integer.BYTES;
            long dataOffset = Unsafe.getLong(offsetsBase + (long) localKey * Long.BYTES);
            int deltaHeaderSize = PostingIndexUtils.strideDeltaHeaderSize(ks);
            this.encodedOffset = strideFileOffset + deltaHeaderSize + dataOffset;

            readDeltaBlockMetadata();
        }

        private void loadSparseGenByPrefixSum(int gen) {
            this.isCurrentGenDense = false;
            this.bufferRangeChecked = false;
            if (!isSkippingSidecarCache) {
                computePerColumnSidecarOffsets(gen);
            }
            long genFileOffset = fwdOwner.genLookup.getGenFileOffset(gen);
            long genDataSize = fwdOwner.genLookup.getGenDataSize(gen);
            int genKeyCount = fwdOwner.genLookup.getGenKeyCount(gen);
            int activeKeyCount = -genKeyCount;

            // Invariant: valueMem is pre-extended to its full published size
            // (valueMemSize) by the synchronous read setup (of -> mapValueMem /
            // reloadConditionally -> changeSize) and, for the parallel-decode
            // path, once up front by warmForKeys. No gen load may therefore need
            // to grow valueMem here; if it could, a worker decode would trigger a
            // remap and invalidate raw page addresses held by sibling cursors.
            assert genFileOffset + genDataSize <= fwdOwner.valueMem.size()
                    : "covering gen exceeds pre-extended valueMem: off=" + genFileOffset + " len=" + genDataSize + " size=" + fwdOwner.valueMem.size();
            if (genFileOffset + genDataSize > fwdOwner.valueMem.size()) {
                throw CairoException.critical(0).put("covering gen data exceeds mapped valueMem [off=").put(genFileOffset).put(", len=").put(genDataSize).put(", size=").put(fwdOwner.valueMem.size()).put(']');
            }
            if (!fwdOwner.isFrozen()) {
                Unsafe.loadFence();
            }
            long genAddr = fwdOwner.valueMem.addressOf(genFileOffset);

            int minKey = fwdOwner.genLookup.getGenMinKey(gen);
            int maxKey = fwdOwner.genLookup.getGenMaxKey(gen);
            if (requestedKey < minKey || requestedKey > maxKey) {
                clearBlockState();
                totalValueCount = 0;
                this.isFlatMode = false;
                return;
            }

            long prefixSumAddr = fwdOwner.valueMem.addressOf(fwdOwner.genLookup.getGenPrefixSumOffset(gen, fwdOwner.valueMem));
            int k = requestedKey - minKey;
            int start = Unsafe.getInt(prefixSumAddr + (long) k * Integer.BYTES);
            int end = Unsafe.getInt(prefixSumAddr + (long) (k + 1) * Integer.BYTES);
            if (start == end) {
                clearBlockState();
                totalValueCount = 0;
                this.isFlatMode = false;
                return;
            }

            this.isFlatMode = false;
            this.sparseGenLoadedIdx = start;

            long countsBase = genAddr + (long) activeKeyCount * Integer.BYTES;

            if (fwdOwner.coverCount > 0 && !isSkippingSidecarCache) {
                // O(1) via the reader-scoped memo instead of an O(start) scan of
                // counts[] on every cursor open; version-guarded on the gen
                // snapshot. See SparseGenSidecarPrefixSum.
                this.sidecarOrdinal = fwdOwner.sidecarPrefixSum.baseOrdinal(
                        fwdOwner.genLookup.getCacheVersion(), fwdOwner.genCount, gen, start, countsBase, activeKeyCount, fwdOwner.isFrozen());
            } else {
                this.sidecarOrdinal = 0;
            }

            int headerSize = PostingIndexUtils.genHeaderSizeSparse(activeKeyCount);
            long offsetsBase = countsBase + (long) activeKeyCount * Integer.BYTES;
            this.totalValueCount = Unsafe.getInt(countsBase + (long) start * Integer.BYTES);
            long dataOffset = Unsafe.getLong(offsetsBase + (long) start * Long.BYTES);
            this.encodedOffset = genFileOffset + headerSize + dataOffset;

            readDeltaBlockMetadata();
        }

        private void loadSparseGenDirect(int gen, int idx) {
            this.isCurrentGenDense = false;
            this.bufferRangeChecked = false;
            if (!isSkippingSidecarCache) {
                computePerColumnSidecarOffsets(gen);
            }
            long genFileOffset = fwdOwner.genLookup.getGenFileOffset(gen);
            long genDataSize = fwdOwner.genLookup.getGenDataSize(gen);
            int genKeyCount = fwdOwner.genLookup.getGenKeyCount(gen);
            int activeKeyCount = -genKeyCount;

            // Invariant: valueMem is pre-extended to its full published size
            // (valueMemSize) by the synchronous read setup (of -> mapValueMem /
            // reloadConditionally -> changeSize) and, for the parallel-decode
            // path, once up front by warmForKeys. No gen load may therefore need
            // to grow valueMem here; if it could, a worker decode would trigger a
            // remap and invalidate raw page addresses held by sibling cursors.
            assert genFileOffset + genDataSize <= fwdOwner.valueMem.size()
                    : "covering gen exceeds pre-extended valueMem: off=" + genFileOffset + " len=" + genDataSize + " size=" + fwdOwner.valueMem.size();
            if (genFileOffset + genDataSize > fwdOwner.valueMem.size()) {
                throw CairoException.critical(0).put("covering gen data exceeds mapped valueMem [off=").put(genFileOffset).put(", len=").put(genDataSize).put(", size=").put(fwdOwner.valueMem.size()).put(']');
            }
            if (!fwdOwner.isFrozen()) {
                Unsafe.loadFence();
            }
            long genAddr = fwdOwner.valueMem.addressOf(genFileOffset);

            this.isFlatMode = false;

            long countsBase = genAddr + (long) activeKeyCount * Integer.BYTES;

            if (fwdOwner.coverCount > 0 && !isSkippingSidecarCache) {
                // O(1) via the reader-scoped memo instead of an O(idx) scan of
                // counts[] on every cursor open; version-guarded on the gen
                // snapshot. See SparseGenSidecarPrefixSum.
                this.sidecarOrdinal = fwdOwner.sidecarPrefixSum.baseOrdinal(
                        fwdOwner.genLookup.getCacheVersion(), fwdOwner.genCount, gen, idx, countsBase, activeKeyCount, fwdOwner.isFrozen());
            } else {
                this.sidecarOrdinal = 0;
            }

            int headerSize = PostingIndexUtils.genHeaderSizeSparse(activeKeyCount);
            long offsetsBase = countsBase + (long) activeKeyCount * Integer.BYTES;
            this.totalValueCount = Unsafe.getInt(countsBase + (long) idx * Integer.BYTES);
            long dataOffset = Unsafe.getLong(offsetsBase + (long) idx * Long.BYTES);
            this.encodedOffset = genFileOffset + headerSize + dataOffset;

            readDeltaBlockMetadata();
        }

        private void readDeltaBlockMetadata() {
            if (totalValueCount == 0) {
                clearBlockState();
                return;
            }

            isEFMode = false;
            final long memSize = fwdOwner.valueMem.size();
            if (encodedOffset < 0 || encodedOffset > memSize - Integer.BYTES) {
                throw CairoException.critical(0)
                        .put("corrupt posting index: encoded offset out of bounds [off=").put(encodedOffset)
                        .put(", size=").put(memSize).put(']');
            }
            long baseAddr = fwdOwner.valueMem.addressOf(0);
            long pos = encodedOffset;
            int firstWord = Unsafe.getInt(baseAddr + pos);
            if (firstWord == PostingIndexUtils.EF_FORMAT_SENTINEL) {
                if (encodedOffset > memSize - PostingIndexUtils.EF_HEADER_SIZE) {
                    throw CairoException.critical(0)
                            .put("corrupt posting index: truncated EF header [off=").put(encodedOffset)
                            .put(", size=").put(memSize).put(']');
                }
                pos += 4;
                final int totalCount = Unsafe.getInt(baseAddr + pos);
                pos += 4;
                final int bitsL = Unsafe.getByte(baseAddr + pos) & 0xFF;
                pos += 1;
                final long u = Unsafe.getLong(baseAddr + pos);
                pos += 8;
                if (totalCount < 0) {
                    throw CairoException.critical(0)
                            .put("corrupt posting index: negative EF total count [count=").put(totalCount).put(']');
                }
                if (bitsL > 63) {
                    throw CairoException.critical(0)
                            .put("corrupt posting index: invalid EF bitsL [bitsL=").put(bitsL).put(']');
                }
                final long lowOffset = pos;
                final int lowBytes = PostingIndexUtils.efLowBytesAligned(totalCount, bitsL);
                if (lowBytes < 0 || lowBytes > memSize - pos) {
                    throw CairoException.critical(0)
                            .put("corrupt posting index: EF low bits exceed valueMem [lowBytes=").put(lowBytes).put(']');
                }
                final long highOffset = pos + lowBytes;
                final long highPart = u >>> bitsL;
                if (highPart < 0 || highPart > Long.MAX_VALUE - totalCount - 63L) {
                    throw CairoException.critical(0).put("EF index too large");
                }
                final long numHighWordsL = (totalCount + highPart + 63L) >>> 6;
                if (numHighWordsL > Integer.MAX_VALUE
                        || highOffset > memSize
                        || numHighWordsL > (memSize - highOffset) / Long.BYTES) {
                    throw CairoException.critical(0)
                            .put("corrupt posting index: EF high vector exceeds valueMem");
                }
                efTotalCount = totalCount;
                efL = bitsL;
                efLowOffset = lowOffset;
                efLowBytes = lowBytes;
                efHighOffset = highOffset;
                efNumHighWords = (int) numHighWordsL;
                efHighWordIdx = 0;
                efOutputCount = 0;
                isEFMode = true;
                encodedBlockCount = 0;
                isFlatMode = false;
                blockBufferPos = 0;
                blockBufferEnd = 0;
                constantDeltaRemaining = 0;
                return;
            }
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

            long srcPackedOffsetsOffset = 0;
            if (firstWord > 1) {
                srcPackedOffsetsOffset = pos;
                pos += (long) firstWord * Long.BYTES;
            }

            long packedDataStartOffset = pos;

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

            int skippedValueCount = 0;
            for (int b = 0; b < startBlock; b++) {
                skippedValueCount += Unsafe.getByte(baseAddr + srcValueCountsOffset + b) & 0xFF;
            }
            if (startBlock > 0) {
                packedDataStartOffset += Unsafe.getLong(baseAddr + srcPackedOffsetsOffset + (long) startBlock * Long.BYTES);
            }
            // The skip lands in exactly one place per layout, and the covered accessors add it
            // back once. On a dense gen the fixed-width accessors index the KEY's own sidecar
            // block, so the skip belongs in sidecarStrideKeyStart, which hasNext() folds into
            // cachedSidecarIdx; the var-length accessors then read
            // denseVarKeyStartCount + cachedSidecarIdx out of the STRIDE-wide block, so
            // denseVarKeyStartCount has to stay the key's base alone -- adding the skip here too
            // counted it twice and handed out another row's string, varchar, binary or array.
            // On a sparse gen the accessors index by sidecarOrdinal alone, so the skip goes
            // there.
            this.sidecarStrideKeyStart += skippedValueCount;
            if (!isCurrentGenDense && fwdOwner.coverCount > 0) {
                this.sidecarOrdinal += skippedValueCount;
            }

            int endBlock = firstWord;
            if (maxValue < Long.MAX_VALUE && firstWord > 0) {
                for (int b = startBlock; b < firstWord; b++) {
                    if (Unsafe.getLong(baseAddr + srcFirstValuesOffset + (long) b * Long.BYTES) > maxValue) {
                        endBlock = b;
                        break;
                    }
                }
            }

            this.encodedBlockCount = endBlock;
            this.packedDataOffset = packedDataStartOffset;
            this.currentBlock = startBlock;
            this.blockBufferPos = 0;
            this.blockBufferEnd = 0;
        }

        @Override
        protected int takeDecoded(long address, int count, int rowOffset) {
            final long offset = rowOffset - minValue;
            int taken;
            if (constantDeltaRemaining > 0) {
                taken = Math.min(count, constantDeltaRemaining);
                while (taken > 0 && constantDeltaValue + (taken - 1) * constantDeltaStep > maxValue) {
                    taken--;
                }
                for (int i = 0; i < taken; i++) {
                    Unsafe.putInt(address + ((long) i << 2), (int) (constantDeltaValue + offset + i * constantDeltaStep));
                }
                constantDeltaValue += taken * constantDeltaStep;
                constantDeltaRemaining -= taken;
            } else {
                final long values = blockBufferAddr + ((long) blockBufferPos << 3);
                taken = Math.min(count, blockBufferEnd - blockBufferPos);
                // the last row was in the range, so those behind it are not before its first
                while (!bufferRangeChecked && taken > 0 && Unsafe.getLong(values + ((long) (taken - 1) << 3)) > maxValue) {
                    taken--;
                }
                for (int i = 0; i < taken; i++) {
                    Unsafe.putInt(address + ((long) i << 2), (int) (Unsafe.getLong(values + ((long) i << 3)) + offset));
                }
                blockBufferPos += taken;
            }
            if (fwdOwner.coverCount > 0) {
                sidecarOrdinal += taken;
                cachedSidecarIdx += taken;
            }
            return taken;
        }

        void of(int key, long minValue, long maxValue) {
            this.cursorGenCount = fwdOwner.genCount;
            clearBlockState();
            resetCoveringState();
            builderEntries.clear();
            isCacheReplayMode = false;
            cacheReplayPos = 0;
            cacheReplayEnd = 0;
            this.minValue = minValue;
            this.maxValue = maxValue;

            if (fwdOwner.keyCount == 0 || key < 0 || key >= fwdOwner.keyCount || cursorGenCount == 0) {
                this.requestedKey = -1;
                currentGen = cursorGenCount;
                return;
            }

            this.requestedKey = key;

            // Fast path: sealed single-generation dense index. No advance machinery
            // needed; cache offers no win because there is no SBBF skip to amortize
            // and dense gens never read prefix sums.
            if (cursorGenCount == 1 && fwdOwner.genLookup.getGenKeyCount(0) >= 0) {
                this.currentGen = cursorGenCount;
                loadDenseGenerationCached(0);
                return;
            }

            this.currentGen = -1;

            long packedSlot = fwdOwner.genLookup.cacheLookup(key);
            if (packedSlot != PostingGenLookup.CACHE_NOT_PRESENT) {
                isCacheReplayMode = true;
                cacheReplayPos = PostingGenLookup.unpackEntryStart(packedSlot);
                cacheReplayEnd = cacheReplayPos + PostingGenLookup.unpackEntryCount(packedSlot);
                cacheVersionAtOf = fwdOwner.genLookup.getCacheVersion();
            }

            advanceToNextRelevantGen();
        }

        protected void releaseResources() {
            if (blockBufferAddr != 0) {
                Unsafe.free(blockBufferAddr, (long) blockBufferCapacity * Long.BYTES, MemoryTag.NATIVE_INDEX_READER);
                blockBufferAddr = 0;
                blockBufferCapacity = 0;
            }
            closeCoveringResources();
        }
    }

    private static class NullCursor extends Cursor {
        private long nullCount;
        private long nullPos;

        NullCursor(PostingIndexFwdReader owner) {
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
            if (canRepool(fwdOwner.freeNullCursors.size())) {
                isPooled = true;
                closeCoveringResources();
                resetCoveringState();
                fwdOwner.freeNullCursors.add(this);
                return;
            }
            releaseResources();
        }

        @Override
        public boolean hasNext() {
            if (nullPos < nullCount) {
                next = nullPos++;
                cachedSidecarIdx = -1;
                return true;
            }
            return super.hasNext();
        }

        @Override
        public int nextRows(long address, int count, int rowOffset) {
            int written = 0;
            for (; written < count && nullPos < nullCount; nullPos++) {
                Unsafe.putInt(address + ((long) written++ << 2), (int) (nullPos + rowOffset - minValue));
            }
            return written + super.nextRows(address + ((long) written << 2), count - written, rowOffset);
        }

        @Override
        public int readRun(long address, int count, int rowOffset) {
            assert count > 0;
            if (nullPos < nullCount) {
                int written = 0;
                for (; written < count && nullPos < nullCount; nullPos++) {
                    Unsafe.putInt(address + ((long) written++ << 2), (int) (nullPos + rowOffset - minValue));
                }
                setNullRunState(written);
                return written;
            }
            return super.readRun(address, count, rowOffset);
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
