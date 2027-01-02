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

package io.questdb.cairo.sql;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.arr.ArrayTypeDriver;
import io.questdb.cairo.idx.CoveringRowCursor;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.read.IoParquetFile;
import io.questdb.griffin.engine.table.parquet.ParquetDecodeProgress;
import io.questdb.griffin.engine.table.parquet.ParquetDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetFileDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.std.BitSet;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.IntLongHashMap;
import io.questdb.std.IntObjHashMap;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rows;
import io.questdb.std.Transient;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Provides addresses for page frames in both native and Parquet formats.
 * Memory in native page frames is mmapped, so no additional actions are
 * necessary. Parquet frames must be explicitly deserialized into
 * the in-memory native format before being accessed directly or via a Record.
 * Thus, a {@link #navigateTo(int)} call is required before accessing memory
 * that belongs to a page frame.
 * <p>
 * Decoded Parquet frames live in a per-cursor LRU capped by total retained
 * bytes ({@code cairo.sql.parquet.cache.memory.size}). When a miss arrives
 * and {@code cachedBytes} is already at or above the budget, or would pass it
 * with a decode the size of the one the victim holds,
 * {@link #acquireBuffer} reuses the LRU oldest unpinned
 * {@link DecodedFrameBuffers} in place: it retains the tracker-aware data/aux
 * vectors so the upcoming decode overwrites them via the Rust
 * {@code ColumnChunkBuffers::reset()} path, growing each vector via realloc
 * only when the new chunk exceeds the buffer's historical peak. A
 * tracker-bound decode drops system-allocated VarcharSlice page buffers
 * before returning their explicit charge; untracked decodes may reuse those
 * buffers across columns. Because the cache retains its data/aux peak, each entry is
 * accounted at {@code retainedBytes} - the largest decode it has held - and
 * after every decode {@link #trimToBudget} closes LRU-oldest unpinned
 * entries until the total drops back under the budget, and the entries under
 * the buffer cap of the hint. Entries currently
 * bound to a record or to the frame-memory flyweight are skipped during
 * victim selection and trimming, so when every cached entry is pinned the
 * pool creates a new buffer and the budget is temporarily exceeded. Under
 * {@link ParquetDecodeHint#SCATTERED}, whose walk revisits its frames, a miss that would only pass the
 * budget closes the victim instead of reusing it, as a peak it held would keep narrower frames out of the cache.
 * <p>
 * The access-pattern hint declared by the enclosing factory scales the
 * effective ceiling: {@link ParquetDecodeHint#MONOTONIC} cursors get a quarter
 * of the configured budget, {@link ParquetDecodeHint#SCATTERED} and
 * {@link ParquetDecodeHint#CYCLIC} cursors get all of it. A CYCLIC cursor
 * reuses and trims the most recently decoded unpinned entries instead of the
 * LRU oldest ones. Hints come in via {@link #of(PageFrameAddressCache, ParquetDecodeHint)}
 * or {@link #setParquetDecodeHint(ParquetDecodeHint)} and default to MONOTONIC.
 * {@link #setParquetDecodeHint(ParquetDecodeHint, long)} also caps the native bytes that the cached entries
 * retain, see {@link #getCachedNativeBytes()}, until the owner sets another cap or binds the pool to a query
 * anew: a hint alone keeps the cap.
 * <p>
 * An entry past the budget that its last reader unpins stays cached until the trim after the next decode, which
 * may reuse its memory in place. An owner that frees what nothing reads at once, see
 * {@link #releaseUnreadFrames()}, has such an entry closed when it is unpinned, and under a budget of zero
 * keeps no entry that nothing pins.
 * <p>
 * An owner that reads only some columns of every Parquet frame binds them as the pool's
 * projection, see {@link #of(PageFrameAddressCache, ParquetDecodeHint, IntHashSet)}, and the pool
 * then decodes only those columns, so the cache budget holds more frames.
 * <p>
 * This pool is thread-unsafe as it may hold navigated Parquet partition data,
 * so it shouldn't be shared between multiple threads.
 */
public class PageFrameMemoryPool implements RecordRandomAccess, QuietCloseable, Mutable {
    private static final byte FRAME_MEMORY_MASK = 1 << 2;
    private static final byte RECORD_A_MASK = 1;
    private static final byte RECORD_B_MASK = 1 << 1;
    private static final int SHELL_POOL_CAP = 256;
    // Cap for retaining the shared off-heap tie-group sort buffer between frames (256K longs = 2 MiB, 131K tied rows).
    // Buffers above this size shrink back to the cap on frame switch; all memory frees on pool release/close.
    private static final long SORTED_TIE_GROUP_RETAIN_LONGS = 256 * 1024;
    // Tie groups of an inexact frame up to this size are always searched row by row.
    private static final int TIE_GROUP_SCAN_ROWS = 16;
    // O(1) frameIndex lookup. LRU order is tracked separately via the
    // intrusive lruHead/lruTail doubly linked list through DecodedFrameBuffers.
    private final IntObjHashMap<DecodedFrameBuffers> byFrameIndex;
    // Maps the key of each column of the file to its parquet column index: the writer index of a
    // table partition's column, the position of an external file's column, as the frame cursor's
    // ColumnMapping keys them. Rebuilt each time prepareDecode() encounters a new file.
    private final IntIntHashMap columnIdToParquetIdx;
    private final CairoConfiguration configuration;
    // Per-worker covered (posting-index sidecar) decode buffers, keyed by frame
    // index. A covered frame's decoded native buffers must live for the WHOLE
    // query, not just one navigateTo: covered frames report NATIVE, so a record
    // read of a covered VARCHAR/STRING is "stable" and zero-copy aggregates
    // (first/last) STORE the raw buffer pointer for the merge phase. Reusing one
    // slot across frames (or freeing it per frame in releaseDecodedFrameBuffers) would
    // dangle those pointers. So we cache one CoveringBuffers per frame and free
    // them all only at a query boundary (of / clear / close), mirroring the
    // eager production path, which allocates fresh per-frame buffers and frees
    // them at cursor close. The pool is per reduce slot, owned by one worker.
    private final IntObjHashMap<CoveringBuffers> coveringByFrame = new IntObjHashMap<>();
    private final IntList declaredFrameRowCounts = new IntList(16);
    private final PageFrameMemoryImpl frameMemory;
    // Bounded LIFO of closed DecodedFrameBuffers shells, reused by acquireBuffer on the
    // async-parquet per-frame release path so the wrapper object doesn't churn.
    private final ObjList<DecodedFrameBuffers> freeDecodedFrameBufferShells = new ObjList<>();
    private final ParquetFileDecoder legacyDecoder;
    private final long maxCacheBytes;
    // Contains [parquet_column_index, column_type] pairs.
    // Each parquet column appears at most once even when multiple query
    // columns reference it (a SelectedRecord projection can list the same
    // base column twice). decode() iterates the query column mapping and
    // looks up the slot via decodeColumnToSlot.
    private final DirectIntList decodeColumns;
    // Maps parquet column index to its slot in decodeColumns / decoded
    // buffers. -1 when the parquet column is not part of the current
    // decode pass (excluded from the include/exclude filter, or absent
    // from the parquet file because it was added later).
    private final IntIntHashMap decodeColumnToSlot;
    private final IntList queryToSlot = new IntList(16);
    private final IntLongHashMap recordAtSlices = new IntLongHashMap();
    // Per-column source type tag for fixed-to-var type-cast columns.
    // Indexed by query column index; -1 means no type cast.
    private final IntList sourceColumnTypes;
    // Shared off-heap buffer of (sourceRowRef, frame row) pairs for the active frame's tie group
    // [sortedTieGroupLo, sortedTieGroupHi), sorted in unsigned order. An inexact frame keeps a replacing
    // row in the slot of the row it replaced, so a tie group is not ordered by its refs: a second lookup
    // in a row into one large tie group sorts it, and later lookups in it binary search. Charged to the
    // query's MemoryTracker, reused across frames (shrunk to SORTED_TIE_GROUP_RETAIN_LONGS when leaving
    // a frame after an oversized group), and freed on releaseDecodedFrameBuffers / clear / close.
    private final DirectLongList sortedTieGroup = new DirectLongList(0, MemoryTag.NATIVE_INDEX_READER, true);
    private ParquetDecoder activeDecoder;
    private PageFrameAddressCache addressCache;
    // Bumped whenever buffers bound records may alias are closed or reused; a mismatch
    // fails the navigateTo() fast path and forces a rebind.
    private long bindGeneration;
    // Tracks which cached buffer currently holds each usage bit. Used to clear
    // the previous pin in O(1) without scanning every cached entry.
    private DecodedFrameBuffers boundForFrameMemory;
    private DecodedFrameBuffers boundForRecordA;
    private DecodedFrameBuffers boundForRecordB;
    private long cachedBytes;
    // The native bytes that the cached Parquet buffers retain, see getCachedNativeBytes().
    private long cachedNativeBytes;
    // The most native bytes the cached Parquet buffers retained at once since takeCachedNativePeak() or their release.
    private long cachedNativePeak;
    private SqlExecutionCircuitBreaker circuitBreaker = SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER;
    // Lazily allocated shell for keys-only inexact frame counting; never cached in byFrameIndex.
    private RowGroupBuffers countRowGroupBuffers;
    // Lazily allocated single-slot address cache for counting transient frames without growing addressCache.
    private PageFrameAddressCache countScratchCache;
    // Live native bytes held by retained CoveringBuffers (covered decode buffers).
    // Unlike parquet's cachedBytes this is NOT an eviction budget: covered buffers are
    // query-lifetime and cannot be LRU-evicted mid-query (zero-copy first()/last()
    // aggregates retain raw pointers into them for the merge phase, so evicting a still
    // referenced frame would be a use-after-free). For observability and tests only;
    // always == the sum of every retained CoveringBuffers' live allocation.
    //
    // Covered allocations charge the per-query MemoryTracker (MemoryTag.NATIVE_INDEX_READER,
    // via growNative/ensureCapacity), so the query memory limit sees and caps covered decode.
    // The matching free is global-only: a CoveringBuffers is freed lazily at the NEXT query's
    // clear()/of() (the reduce task that owns the pool is reset on reuse, not at the owning
    // query's teardown), which is after the owning query's tracker has been recycled, so a
    // tracker-charged free there would decrement an unrelated workload's recycled block. Instead
    // MemoryTracker.reconcileCovered() releases the outstanding charge from used at tracker
    // teardown, keeping the pooled block clean while the buffers stay accounted globally until
    // their lazy free.
    private long coveredCachedBytes;
    private long decodeCount;
    private ParquetDecodeHint decodeHint = ParquetDecodeHint.MONOTONIC;
    private long effectiveBudgetBytes;
    // True while decodeColumns/queryToSlot hold the full projection for the
    // active decoder's file, letting prepareDecode(int) skip the rebuild on
    // every subsequent frame of the same file.
    private boolean hasFullProjectionMap;
    private boolean hasTypeCasts;
    private boolean isKnownDecodedBytesRecordingEnabled;
    // whether an entry past the budget goes as soon as nothing pins it, and a budget of zero keeps no unpinned entry,
    // see releaseUnreadFrames()
    private boolean isReleasingUnreadFrames;
    // Sparse per-frame decoded byte counts for opt-in SCATTERED budgeted pools, retained across LRU
    // evictions so callers can size cold frames without speculative decodes. Cleared on
    // releaseDecodedFrameBuffers()/setRecordAtRows() and dropped on close()/clear()/MONOTONIC.
    private IntLongHashMap lastDecodedFrameBytes;
    private DecodedFrameBuffers lruHead;
    private DecodedFrameBuffers lruTail;
    // The cap an owner puts on getCachedNativeBytes(), see setParquetDecodeHint(hint, maxNativeBytes).
    private long maxNativeBytes = Long.MAX_VALUE;
    // Per-query tracker propagated to each DecodedFrameBuffers' RowGroupBuffers when
    // it is reopened, so decoded parquet column data charges the owning
    // workload's limit. Null leaves decode buffers on global-only accounting
    // (e.g. context-less worker tasks and protocol-layer streaming pools).
    private MemoryTracker memoryTracker;
    // Lazily created list of zero entries published as column addresses/sizes for
    // an empty decode window; a zero address reads as a column top (NULL).
    private DirectLongList nullColumnAddresses;
    // Created lazily on the first parquet frame so the configuration's decoder factory is fully wired.
    private ParquetPartitionDecoder parquetMetaDecoder;
    // Bound to a partition frame state while a custom (cold-delta) frame is navigated;
    // owns the native partition-frame decoder and base-view lease. Null for pure parquet.
    private PartitionFrameWindowContext partitionFrameWindowContext;
    // The query columns that a Parquet frame resolves and decodes, or null for every column; see
    // of(PageFrameAddressCache, ParquetDecodeHint, IntHashSet). Borrowed from the owner, never changed.
    @Nullable
    private IntHashSet projection;
    private DirectLongList recordAtRows;
    private int sortedTieGroupHi = -1;
    private int sortedTieGroupLo = -1;
    private DecodedFrameBuffers sortedTieGroupOwner;

    public PageFrameMemoryPool(CairoConfiguration configuration, long maxCacheBytes) {
        try {
            this.maxCacheBytes = Math.max(maxCacheBytes, 0L);
            this.effectiveBudgetBytes = decodeHint.applyTo(this.maxCacheBytes);
            // Passing the MONOTONIC cap floors to the map's 16-slot minimum; SCATTERED
            // cursors rehash up on demand rather than every pool (incl. all-native
            // scans) paying for 256 slots.
            byFrameIndex = new IntObjHashMap<>(ParquetDecodeHint.MONOTONIC.maxCachedBuffers);
            columnIdToParquetIdx = new IntIntHashMap(16);
            frameMemory = new PageFrameMemoryImpl();
            decodeColumns = new DirectIntList(32, MemoryTag.NATIVE_DEFAULT, true);
            this.configuration = configuration;
            decodeColumnToSlot = new IntIntHashMap(16);
            legacyDecoder = new ParquetFileDecoder();
            sourceColumnTypes = new IntList();
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    public PageFrameMemoryPool(CairoConfiguration configuration) {
        this(configuration, configuration.getSqlParquetCacheMemorySize());
    }

    @Override
    public void clear() {
        releaseDecodedFrameBuffers();
        Misc.free(parquetMetaDecoder);
        partitionFrameWindowContext = Misc.free(partitionFrameWindowContext);
        Misc.free(legacyDecoder);
        activeDecoder = null;
        countRowGroupBuffers = Misc.free(countRowGroupBuffers);
        countScratchCache = Misc.free(countScratchCache);
        Misc.free(decodeColumns);
        nullColumnAddresses = Misc.free(nullColumnAddresses);
        recordAtRows = Misc.free(recordAtRows);
        recordAtSlices.clear();
        releaseCoveringBuffers();
        sortedTieGroup.setMemoryTracker(null);
        isKnownDecodedBytesRecordingEnabled = false;
        lastDecodedFrameBytes = null;
        memoryTracker = null;
        projection = null;
    }

    @Override
    public void close() {
        releaseDecodedFrameBuffers();
        Misc.free(parquetMetaDecoder);
        partitionFrameWindowContext = Misc.free(partitionFrameWindowContext);
        Misc.free(legacyDecoder);
        activeDecoder = null;
        countRowGroupBuffers = Misc.free(countRowGroupBuffers);
        countScratchCache = Misc.free(countScratchCache);
        Misc.free(decodeColumns);
        nullColumnAddresses = Misc.free(nullColumnAddresses);
        recordAtRows = Misc.free(recordAtRows);
        recordAtSlices.clear();
        releaseCoveringBuffers();
        Misc.freeObjListAndClear(freeDecodedFrameBufferShells);
        isKnownDecodedBytesRecordingEnabled = false;
        lastDecodedFrameBytes = null;
        addressCache = null;
        sortedTieGroup.setMemoryTracker(null);
        memoryTracker = null;
        projection = null;
    }

    /**
     * Returns the surviving row count of {@code frameIndex}. For an uncached inexact frame,
     * runs a keys-only custom decode without mutating the LRU cache or bound records.
     * <p>
     * Callers must not invoke this method between {@link #navigateTo(int, IntHashSet)} and
     * {@link PageFrameMemory#populateRemainingColumns} because switching to the empty
     * projection replaces the prepared window's projection plan.
     */
    public long countRows(int frameIndex) {
        return countRows(frameIndex, Integer.MAX_VALUE);
    }

    /**
     * Returns the surviving row count of {@code frameIndex}, capped at {@code maxRows}.
     * For an uncached inexact frame, runs a keys-only custom decode (stopping early once
     * {@code maxRows} survivors are found when {@code maxRows} is smaller than the frame span)
     * without mutating the LRU cache or bound records.
     * <p>
     * Callers must not invoke this method between {@link #navigateTo(int, IntHashSet)} and
     * {@link PageFrameMemory#populateRemainingColumns} because switching to the empty
     * projection replaces the prepared window's projection plan.
     */
    public long countRows(int frameIndex, int maxRows) {
        if (maxRows <= 0) {
            return 0;
        }
        if (addressCache.isFrameRowCountExact(frameIndex)) {
            return Math.min(addressCache.getFrameSize(frameIndex), maxRows);
        }
        // PageFrameAddressCache rejects inexact frames without a custom decode.
        assert usesCustomDecode(addressCache, frameIndex);
        final int rowGroupLo = addressCache.getParquetRowGroupLo(frameIndex);
        final int rowGroupHi = addressCache.getParquetRowGroupHi(frameIndex);
        final DecodedFrameBuffers cached = byFrameIndex.get(frameIndex);
        if (cached != null && cached.trailingMaxRows == 0) {
            assert !cached.isRowFiltered && cached.decodedRowLo <= rowGroupLo;
            if (cached.decodedRowHi >= rowGroupHi) {
                return Math.min(cached.rowCount, maxRows);
            }
            if (cached.rowCount >= maxRows) {
                return maxRows;
            }
        }
        return countRowsUncached(addressCache, frameIndex, maxRows);
    }

    /**
     * Returns the surviving row count of a transient {@code frame} without adding it to
     * {@link #addressCache}. Exact and already-resolved frames return without touching any cache;
     * unresolved inexact frames reuse a single-slot scratch cache for keys-only custom decode.
     */
    public long countRows(@Transient PageFrame frame) {
        return countRows(frame, Integer.MAX_VALUE);
    }

    /**
     * Returns the surviving row count of a transient {@code frame}, capped at {@code maxRows},
     * without adding it to {@link #addressCache}. Exact and already-resolved frames return without
     * touching any cache; unresolved inexact frames reuse a single-slot scratch cache for keys-only
     * custom decode without mutating the LRU cache or bound records.
     */
    public long countRows(@Transient PageFrame frame, int maxRows) {
        if (maxRows <= 0) {
            return 0;
        }
        final long frameSize = frame.getPartitionHi() - frame.getPartitionLo();
        if (frame.isExactRowCount()) {
            return Math.min(frameSize, maxRows);
        }
        final long resolved = frame.getResolvedRowCount();
        if (resolved > -1) {
            return Math.min(resolved, maxRows);
        }
        final PageFrameAddressCache scratch = prepareCountScratchCache(frame);
        return countRowsUncached(scratch, 0, maxRows);
    }

    /**
     * Returns the surviving row count of {@code frameIndex}, capped at {@code maxRows},
     * by walking backward from the end of an uncached inexact frame with keys only
     * (empty projection) without mutating the LRU cache or bound records.
     */
    public long countRowsTrailing(int frameIndex, int maxRows) {
        if (maxRows <= 0) {
            return 0;
        }
        if (addressCache.isFrameRowCountExact(frameIndex)) {
            return Math.min(addressCache.getFrameSize(frameIndex), maxRows);
        }
        assert usesCustomDecode(addressCache, frameIndex);
        final int rowGroupLo = addressCache.getParquetRowGroupLo(frameIndex);
        final int rowGroupHi = addressCache.getParquetRowGroupHi(frameIndex);
        final DecodedFrameBuffers cached = byFrameIndex.get(frameIndex);
        if (cached != null) {
            assert !cached.isRowFiltered;
            if (cached.trailingMaxRows == 0 && cached.decodedRowLo <= rowGroupLo && cached.decodedRowHi >= rowGroupHi) {
                return Math.min(cached.rowCount, maxRows);
            }
            if (cached.trailingMaxRows > 0 && cached.decodedRowHi >= rowGroupHi) {
                if (cached.rowCount >= maxRows) {
                    return maxRows;
                }
                if (cached.decodedRowLo <= rowGroupLo) {
                    return Math.min(cached.rowCount, maxRows);
                }
            }
        }
        return countRowsTrailingUncached(addressCache, frameIndex, maxRows);
    }

    /**
     * Returns the surviving row count of a transient {@code frame}, capped at {@code maxRows},
     * by walking backward from the end without adding it to {@link #addressCache}. Exact and
     * already-resolved frames return without touching any cache; unresolved inexact frames reuse
     * the single-slot scratch cache for keys-only custom decode.
     */
    public long countRowsTrailing(@Transient PageFrame frame, int maxRows) {
        if (maxRows <= 0) {
            return 0;
        }
        final long frameSize = frame.getPartitionHi() - frame.getPartitionLo();
        if (frame.isExactRowCount()) {
            return Math.min(frameSize, maxRows);
        }
        final long resolved = frame.getResolvedRowCount();
        if (resolved > -1) {
            return Math.min(resolved, maxRows);
        }
        final PageFrameAddressCache scratch = prepareCountScratchCache(frame);
        return countRowsTrailingUncached(scratch, 0, maxRows);
    }

    @TestOnly
    public long getPartitionFrameCoalescedWindowCount() {
        return partitionFrameWindowContext != null ? partitionFrameWindowContext.getCoalescedWindowCount() : 0;
    }

    @TestOnly
    public long getPartitionFramePrimaryBaseDecodedColumns() {
        return partitionFrameWindowContext != null ? partitionFrameWindowContext.getPrimaryBaseDecodedColumns() : 0;
    }

    @TestOnly
    public long getPartitionFrameRemainingBaseDecodeCount() {
        return partitionFrameWindowContext != null ? partitionFrameWindowContext.getRemainingBaseDecodeCount() : 0;
    }

    @TestOnly
    public long getPartitionFrameRemainingBaseDecodedColumns() {
        return partitionFrameWindowContext != null ? partitionFrameWindowContext.getRemainingBaseDecodedColumns() : 0;
    }

    @TestOnly
    public long getPartitionFrameRemainingBaseDecodedRows() {
        return partitionFrameWindowContext != null ? partitionFrameWindowContext.getRemainingBaseDecodedRows() : 0;
    }

    @TestOnly
    public long getPartitionFrameRemainingBaseSkippedCount() {
        return partitionFrameWindowContext != null ? partitionFrameWindowContext.getRemainingBaseSkippedCount() : 0;
    }

    @TestOnly
    public void resetPartitionFrameBaseMetrics() {
        if (partitionFrameWindowContext != null) {
            partitionFrameWindowContext.resetMetrics();
        }
    }

    @TestOnly
    public boolean isPartitionFrameWindowPrepared() {
        return partitionFrameWindowContext != null && partitionFrameWindowContext.isWindowPrepared();
    }

    /**
     * Opts this pool into recording full-window decoded byte counts per frame while in
     * {@link ParquetDecodeHint#SCATTERED} mode with a positive cache budget. Reset on
     * {@link #of}, {@link #clear()}, {@link #close()}, {@link #releaseQueryResources()},
     * and non-SCATTERED hint transitions so unrelated queries incur zero map allocations.
     */
    public void enableKnownDecodedBytesRecording() {
        isKnownDecodedBytesRecordingEnabled = true;
    }

    /**
     * Evicts and frees the cached decoded buffer for {@code frameIndex}, releasing any active
     * pins on that buffer first so no bound record or frame memory can alias freed storage.
     */
    public void evictFrame(int frameIndex) {
        final DecodedFrameBuffers buffers = byFrameIndex.get(frameIndex);
        if (buffers != null) {
            final byte usageFlags = buffers.usageFlags;
            if ((usageFlags & FRAME_MEMORY_MASK) != 0) {
                unbind(FRAME_MEMORY_MASK);
                frameMemory.clear();
            }
            if ((usageFlags & RECORD_A_MASK) != 0) {
                unbind(RECORD_A_MASK);
            }
            if ((usageFlags & RECORD_B_MASK) != 0) {
                unbind(RECORD_B_MASK);
            }
            evictAndClose(buffers);
        }
    }

    /**
     * Reports whether {@code frameIndex} is currently cached as a trailing-only partial
     * buffer (rows packed at {@code 0..rowCount-1} rather than full-frame indices).
     */
    public boolean isTrailingPartial(int frameIndex) {
        final DecodedFrameBuffers cached = byFrameIndex.get(frameIndex);
        return cached != null && cached.trailingMaxRows > 0;
    }

    public long getBindGeneration() {
        return bindGeneration;
    }

    @TestOnly
    public long getCachedBytes() {
        return cachedBytes;
    }

    @TestOnly
    public int getCachedFrameCount() {
        return byFrameIndex.size();
    }

    /**
     * The native bytes that the cached Parquet buffers retain: the retained capacity of their decoded columns,
     * column-chunk descriptors, and page buffers, see {@link RowGroupBuffers#getRetainedCapacity(boolean)}.
     */
    public long getCachedNativeBytes() {
        return cachedNativeBytes;
    }

    @TestOnly
    public long getCoveredCachedBytes() {
        return coveredCachedBytes;
    }

    @TestOnly
    public int getCoveredFrameCount() {
        return coveringByFrame.size();
    }

    /**
     * The number of Parquet frame decodes since the pool was last bound to an address cache.
     */
    public long getDecodeCount() {
        return decodeCount;
    }

    /**
     * The bytes the cache keeps at most of this many Parquet frames, which decode to this many bytes in all, under the
     * hint: as many of the frames as the hint lets it keep, within the budget the hint gives it.
     */
    public long getCacheableBytes(ParquetDecodeHint hint, int frameCount, long decodedBytes) {
        if (frameCount <= 0) {
            return 0;
        }
        return Math.min(hint.applyTo(maxCacheBytes), decodedBytes / frameCount * Math.min(frameCount, hint.maxCachedBuffers));
    }

    public ParquetDecodeHint getDecodeHint() {
        return decodeHint;
    }

    /**
     * True when this many Parquet frames, which decode to this many bytes in all, stay cached together under the
     * current hint, so that a walk over them decodes each of them once however often it revisits them.
     */
    public boolean isCachingFrames(int frameCount, long decodedBytes) {
        return isCachingFrames(decodeHint, frameCount, decodedBytes);
    }

    /**
     * True when this many Parquet frames, which decode to this many bytes in all, stay cached together under the hint.
     */
    public boolean isCachingFrames(ParquetDecodeHint hint, int frameCount, long decodedBytes) {
        return frameCount <= maxCachedBuffers(hint) && decodedBytes <= hint.applyTo(maxCacheBytes);
    }

    public long getEffectiveBudgetBytes() {
        return effectiveBudgetBytes;
    }

    public long getFrameRetainedBytes(int frameIndex) {
        final DecodedFrameBuffers buffers = byFrameIndex.get(frameIndex);
        if (buffers == null || !isFullWindowDecoded(frameIndex, buffers)) {
            return -1L;
        }
        return buffers.retainedBytes;
    }

    public long getKnownFrameDecodedBytes(int frameIndex) {
        if (frameIndex < 0 || lastDecodedFrameBytes == null || !isRecordingKnownDecodedBytes()) {
            return -1L;
        }
        return lastDecodedFrameBytes.get(frameIndex);
    }

    public int getMaxCachedBuffers() {
        return maxCachedBuffers(decodeHint);
    }

    @TestOnly
    @Nullable
    public IntHashSet getProjection() {
        return projection;
    }

    public boolean hasDecodedFrames() {
        return addressCache != null && addressCache.hasDecodedFrames();
    }

    public boolean isFrameDecoded(int frameIndex) {
        return addressCache != null
                && frameIndex >= 0
                && frameIndex < addressCache.getFrameCount()
                && !isFrameStable(frameIndex);
    }

    public boolean isKnownDecodedBytesRecordingRequested() {
        return isKnownDecodedBytesRecordingEnabled;
    }

    public boolean isRecordingKnownDecodedBytes() {
        return isKnownDecodedBytesRecordingEnabled && decodeHint == ParquetDecodeHint.SCATTERED && isAccountingEnabled();
    }

    /**
     * Navigates to the given frame, potentially deserializing it to in-memory format
     * (for Parquet partitions). After this call, the input record can be used to access
     * any row within the frame.
     */
    public void navigateTo(int frameIndex, PageFrameMemoryRecord record) {
        // Repeat visit, e.g. each row of a scan: the record already reads this frame through the
        // query-stable address-cache arrays, or through this pool's live buffers. Skips the
        // per-frame state checks below.
        if (record.getFrameIndex() == frameIndex) {
            if (record.pageAddresses == addressCache.getPageAddresses()) {
                return;
            }
            if (record.getBoundPool() == this && record.getBoundGeneration() == bindGeneration) {
                final DecodedFrameBuffers bound = record.getLetter() == PageFrameMemoryRecord.RECORD_A_LETTER
                        ? boundForRecordA
                        : boundForRecordB;
                if (bound == null || bound.trailingMaxRows == 0) {
                    return;
                }
            }
        }
        if (lruHead != null && record.getBoundPool() == this) {
            final DecodedFrameBuffers hit = byFrameIndex.get(frameIndex);
            if (hit != null && hit.isFullRowGroupWindow) {
                final byte usageBit = record.getLetter() == PageFrameMemoryRecord.RECORD_A_LETTER ? RECORD_A_MASK : RECORD_B_MASK;
                final DecodedFrameBuffers previousBound = getBound(usageBit);
                if (previousBound != hit) {
                    unbind(usageBit);
                    hit.usageFlags |= usageBit;
                    setBound(usageBit, hit);
                }
                if (decodeHint == ParquetDecodeHint.SCATTERED) {
                    lruMoveToTail(hit);
                }
                record.initDecoded(
                        frameIndex,
                        hit.decodedFrameFormat,
                        hit.rowIdOffset,
                        hit.pageAddresses,
                        hit.auxPageAddresses,
                        hit.pageSizes,
                        hit.auxPageSizes,
                        addressCache.getColumnCount(),
                        hit.hasTypeCasts,
                        hit.sourceColumnTypes,
                        hit.columnTopRows,
                        this,
                        bindGeneration
                );
                return;
            }
        }
        final byte format = addressCache.getFrameFormat(frameIndex);
        final boolean hasCustomDecode = usesCustomDecode(frameIndex);
        if (format == PartitionFormat.NATIVE && !hasCustomDecode) {
            // A covered frame reports NATIVE but is served by this pool's per-frame
            // CoveringBuffers, NOT the query-stable address-cache arrays, so it must
            // take the parquet-style guarded bind below -- never the frame-index-only
            // fast-return, which would leave the record pointing at recycled buffers
            // of a different generation. Detect and handle it before that fast-return.
            if (navigateCoveredRecord(frameIndex, record)) {
                return;
            }
            // Native page addresses come from the address cache and stay valid for the whole
            // query, so a matching frame index proves the record is already positioned here.
            if (record.getFrameIndex() == frameIndex) {
                return;
            }
            final byte usageBit = record.getLetter() == PageFrameMemoryRecord.RECORD_A_LETTER ? RECORD_A_MASK : RECORD_B_MASK;
            unbind(usageBit);
            record.init(
                    frameIndex,
                    format,
                    addressCache.getRowIdOffset(frameIndex),
                    addressCache.getPageAddresses(),
                    addressCache.getAuxPageAddresses(),
                    addressCache.getPageSizes(),
                    addressCache.getAuxPageSizes(),
                    addressCache.toColumnOffset(frameIndex),
                    addressCache.getColumnCount(),
                    false,
                    null,
                    null
            );
        } else if (format == PartitionFormat.PARQUET || hasCustomDecode) {
            // Fast path: the record already points at THIS pool's live buffers for this frame,
            // so there is nothing to rebind. A matching frame index ALONE is not sufficient: a
            // foreign record bound to another pool's frame memory (e.g. a reduce task's, via
            // record.init(task.getFrameMemory())) can carry a matching frame index while that
            // pool already freed the buffers in releaseDecodedFrameBuffers() -- reading through it
            // would dereference freed memory. The boundPool identity check distinguishes "still
            // ours and live" from "bound elsewhere and possibly freed", so it restores the cheap
            // per-row repeat visit for sequential scans (PageFrameRecordCursorImpl.hasNext())
            // without reopening the parquet use-after-free on the random-access path. The
            // generation check rejects records bound before a failed decode closed buffers
            // they may still alias.
            final byte usageBit = record.getLetter() == PageFrameMemoryRecord.RECORD_A_LETTER ? RECORD_A_MASK : RECORD_B_MASK;
            if (record.getFrameIndex() == frameIndex && record.getBoundPool() == this && record.getBoundGeneration() == bindGeneration) {
                final DecodedFrameBuffers bound = getBound(usageBit);
                if (bound == null || bound.trailingMaxRows == 0) {
                    return;
                }
            }
            // Each DecodedFrameBuffers snapshots its own lazy-conversion metadata (hasTypeCasts /
            // sourceColumnTypes) during remapColumns() / remapRemainingColumns(), so a full cache hit
            // skips prepareDecode() completely and passes the cached frame's metadata to record.initDecoded().
            DecodedFrameBuffers parquetBuffers = tryHit(frameIndex, usageBit);
            final int rowGroupLo = addressCache.getParquetRowGroupLo(frameIndex);
            final int rowGroupHi = addressCache.getParquetRowGroupHi(frameIndex);
            if (parquetBuffers == null) {
                try {
                    prepareDecode(frameIndex);
                    parquetBuffers = acquireBuffer(frameIndex, usageBit);
                    final long slice = recordAtSlices.get(frameIndex);
                    if (shouldDecodeRowFiltered(frameIndex, slice)) {
                        decodeRowFilteredAndAccount(frameIndex, parquetBuffers, slice);
                    } else {
                        decodeAndAccount(frameIndex, parquetBuffers);
                    }
                } catch (Throwable th) {
                    // tryHit() unpinned the record's prior buffer, so any failure here leaves
                    // it evictable. Drop the stale binding so the fast path can't read freed
                    // memory; the next navigateTo() re-resolves a live entry or re-decodes.
                    record.clear();
                    throw th;
                }
            } else if (parquetBuffers.trailingMaxRows > 0 || parquetBuffers.decodedRowLo > rowGroupLo || parquetBuffers.decodedRowHi < rowGroupHi) {
                // A record reads arbitrary rows, so a clamped (partial-window) buffer
                // left by a LIMIT scan must be re-decoded to the full frame in place.
                try {
                    prepareDecode(frameIndex);
                    decodeAndAccount(frameIndex, parquetBuffers);
                } catch (Throwable th) {
                    record.clear();
                    throw th;
                }
            }
            record.initDecoded(
                    frameIndex,
                    parquetBuffers.decodedFrameFormat,
                    parquetBuffers.rowIdOffset,
                    parquetBuffers.pageAddresses,
                    parquetBuffers.auxPageAddresses,
                    parquetBuffers.pageSizes,
                    parquetBuffers.auxPageSizes,
                    addressCache.getColumnCount(),
                    parquetBuffers.hasTypeCasts,
                    parquetBuffers.sourceColumnTypes,
                    parquetBuffers.columnTopRows,
                    this,
                    bindGeneration
            );
        }
    }

    /**
     * Navigates to the given frame, potentially deserializing it to in-memory format
     * (for Parquet partitions). The returned PageFrameMemory object is a flyweight,
     * so it should be used immediately once returned. This method is useful for later
     * calls to native code.
     * <p>
     * If you need data access via {@link Record} API, use the
     * {@link #navigateTo(int, PageFrameMemoryRecord)} method.
     */
    public PageFrameMemory navigateTo(int frameIndex) {
        return navigateTo(frameIndex, 0, Integer.MAX_VALUE);
    }

    /**
     * Convenience overload of {@link #navigateTo(int, int, int)} with the window
     * starting at frame row 0, i.e. {@code [0, inFrameRowHi)}.
     */
    public PageFrameMemory navigateTo(int frameIndex, int inFrameRowHi) {
        return navigateTo(frameIndex, 0, inFrameRowHi);
    }

    /**
     * Navigates to the given frame with a window of frame rows the caller
     * intends to access. For Parquet partitions, only rows in
     * {@code [inFrameRowLo, inFrameRowHi)} of the frame are decoded; for native
     * partitions the window is ignored. The window is a hard contract on the
     * caller: rows outside it are undecoded memory and must not be accessed
     * via the returned memory.
     * <p>
     * Decoded buffers stay frame-origin-addressable: published column addresses are
     * shifted back by {@code inFrameRowLo} rows, so records and row cursors keep
     * using absolute frame-relative row indexes. The pool tracks the decoded window
     * of each cached buffer and transparently re-decodes a wider window when a
     * later call for the same frame requires one.
     * <p>
     * Invariant required by the record-bound fast path in
     * {@link #navigateTo(int, PageFrameMemoryRecord)}: a record bound to a partial
     * window (via {@link PageFrameMemoryRecord#init(PageFrameMemory)}) must never be
     * asked, through that fast path, for a row outside the window it was bound with.
     * The fast path re-points without checking coverage, so a wider later access
     * would read undecoded memory. {@code LimitRecordCursor} only shrinks its window. A batch
     * scan binds its columns directly and only publishes rows in the claimed range.
     */
    public PageFrameMemory navigateTo(int frameIndex, int inFrameRowLo, int inFrameRowHi) {
        return navigateTo(frameIndex, inFrameRowLo, inFrameRowHi, null);
    }

    public PageFrameMemory navigateToRows(int frameIndex, DirectLongList sortedRows) {
        return navigateTo(frameIndex, 0, Integer.MAX_VALUE, sortedRows);
    }

    private PageFrameMemory navigateTo(int frameIndex, int inFrameRowLo, int inFrameRowHi, @Nullable DirectLongList sortedRows) {
        if (frameMemory.frameIndex == frameIndex && frameMemory.columnIndexes == null
                && isFrameMemoryCovering(frameIndex, inFrameRowLo, inFrameRowHi)) {
            return frameMemory;
        }

        final byte format = addressCache.getFrameFormat(frameIndex);
        final boolean hasCustomDecode = usesCustomDecode(frameIndex);
        final byte decodedFormat = getDecodedFrameFormat(frameIndex, format);
        if (format == PartitionFormat.NATIVE && !hasCustomDecode) {
            unbind(FRAME_MEMORY_MASK);
            frameMemory.pageAddresses = addressCache.getPageAddresses();
            frameMemory.auxPageAddresses = addressCache.getAuxPageAddresses();
            frameMemory.pageSizes = addressCache.getPageSizes();
            frameMemory.auxPageSizes = addressCache.getAuxPageSizes();
            frameMemory.columnOffset = addressCache.toColumnOffset(frameIndex);
            frameMemory.currentDecodedFrameBuffers = null;
            // Covered frame: decode its covered columns on this worker and rebind
            // the frame memory to the decoded buffers (overriding the eager flat
            // addresses just rebound above). A covered frame always reports
            // NATIVE, so it always lands here.
            try {
                patchCoveredFrameMemory(frameIndex);
            } catch (Throwable th) {
                // Mirror the PARQUET arm: drop frameMemory's stale binding so a
                // subsequent fast-return does not serve the half-bound state.
                frameMemory.clear();
                throw th;
            }
        } else if (format == PartitionFormat.PARQUET || hasCustomDecode) {
            final int rowGroupLo = addressCache.getParquetRowGroupLo(frameIndex);
            final int rowGroupHi = addressCache.getParquetRowGroupHi(frameIndex);
            final int decodeLo = (int) Math.min(rowGroupHi, rowGroupLo + (long) inFrameRowLo);
            final int decodeHi = (int) Math.min(rowGroupHi, rowGroupLo + (long) inFrameRowHi);
            final int frameRowLo = decodeLo - rowGroupLo;
            if (decodeLo == decodeHi) {
                // Nothing will be read from this frame (e.g. skipRows with a zero
                // post-skip cap); publish NULL addresses instead of decoding.
                unbind(FRAME_MEMORY_MASK);
                final DirectLongList zeroes = getNullColumnAddresses();
                frameMemory.currentDecodedFrameBuffers = null;
                frameMemory.pageAddresses = zeroes;
                frameMemory.auxPageAddresses = zeroes;
                frameMemory.pageSizes = zeroes;
                frameMemory.auxPageSizes = zeroes;
                frameMemory.columnOffset = 0;
                frameMemory.frameIndex = frameIndex;
                frameMemory.frameFormat = decodedFormat;
                frameMemory.columnIndexes = null;
                return frameMemory;
            }
            DecodedFrameBuffers parquetBuffers = tryHit(frameIndex, FRAME_MEMORY_MASK);
            if (parquetBuffers != null && parquetBuffers.isRowFiltered) {
                // A row-filtered buffer holds NULLs for undeclared rows and must not
                // serve full-frame access.
                evictRowFiltered(parquetBuffers);
                unbind(FRAME_MEMORY_MASK);
                parquetBuffers = null;
            }
            if (parquetBuffers == null) {
                try {
                    prepareDecode(frameIndex);
                    parquetBuffers = acquireBuffer(frameIndex, FRAME_MEMORY_MASK);
                    if (sortedRows != null
                            && addressCache.isFrameRowCountExact(frameIndex)
                            && isRowFilterEligible(frameIndex, sortedRows.size())) {
                        decodeRowFilteredAndAccount(frameIndex, parquetBuffers, sortedRows.getAddress(), sortedRows.size(), false);
                        evictRowFiltered(parquetBuffers);
                    } else {
                        decodeWindowAndAccount(frameIndex, parquetBuffers, decodeLo, decodeHi, frameRowLo);
                    }
                } catch (Throwable th) {
                    // Same hazard as the record fast path; drop frameMemory's stale binding.
                    frameMemory.clear();
                    throw th;
                }
            } else if (parquetBuffers.trailingMaxRows > 0 || parquetBuffers.decodedRowLo > decodeLo || parquetBuffers.decodedRowHi < decodeHi) {
                // Cached window doesn't cover the request; widen it in place.
                try {
                    prepareDecode(frameIndex);
                    decodeWindowAndAccount(frameIndex, parquetBuffers, decodeLo, decodeHi, frameRowLo);
                } catch (Throwable th) {
                    frameMemory.clear();
                    throw th;
                }
            }
            frameMemory.currentDecodedFrameBuffers = parquetBuffers;
            frameMemory.pageAddresses = parquetBuffers.pageAddresses;
            frameMemory.auxPageAddresses = parquetBuffers.auxPageAddresses;
            frameMemory.pageSizes = parquetBuffers.pageSizes;
            frameMemory.auxPageSizes = parquetBuffers.auxPageSizes;
            frameMemory.columnTopRows = parquetBuffers.columnTopRows;
            frameMemory.columnOffset = 0; // parquet buffers use 0 offset
        }

        frameMemory.frameIndex = frameIndex;
        frameMemory.frameFormat = decodedFormat;
        frameMemory.columnIndexes = null;
        return frameMemory;
    }

    public PageFrameMemory navigateTo(int frameIndex, IntHashSet columnIndexes) {
        // The caller keeps a frame's projection fixed for the pass. A pool that also decodes windows
        // must reset before revisiting a frame with a different projection or window.
        if (frameMemory.frameIndex == frameIndex && (frameMemory.columnIndexes == null || frameMemory.columnIndexes == columnIndexes)
                && isFrameMemoryCovering(frameIndex, 0, Integer.MAX_VALUE)) {
            return frameMemory;
        }

        final byte format = addressCache.getFrameFormat(frameIndex);
        final boolean hasCustomDecode = usesCustomDecode(frameIndex);
        final byte decodedFormat = getDecodedFrameFormat(frameIndex, format);
        if (format == PartitionFormat.NATIVE && !hasCustomDecode) {
            unbind(FRAME_MEMORY_MASK);
            frameMemory.pageAddresses = addressCache.getPageAddresses();
            frameMemory.auxPageAddresses = addressCache.getAuxPageAddresses();
            frameMemory.pageSizes = addressCache.getPageSizes();
            frameMemory.auxPageSizes = addressCache.getAuxPageSizes();
            frameMemory.columnOffset = addressCache.toColumnOffset(frameIndex);
            frameMemory.currentDecodedFrameBuffers = null;
            // Covered frame: decode covered columns on this worker and rebind. See
            // the matching arm in navigateTo(int, int, int). The columnIndexes hint
            // is irrelevant to a covered frame -- its whole row is sidecar-decoded.
            try {
                patchCoveredFrameMemory(frameIndex);
            } catch (Throwable th) {
                // Mirror the PARQUET arm: drop frameMemory's stale binding on failure.
                frameMemory.clear();
                throw th;
            }
        } else if (format == PartitionFormat.PARQUET || hasCustomDecode) {
            DecodedFrameBuffers parquetBuffers = tryHit(frameIndex, FRAME_MEMORY_MASK);
            if (parquetBuffers != null && parquetBuffers.isRowFiltered) {
                // A row-filtered buffer holds NULLs for undeclared rows and must not
                // serve full-frame access.
                evictRowFiltered(parquetBuffers);
                unbind(FRAME_MEMORY_MASK);
                parquetBuffers = null;
            }
            if (parquetBuffers == null) {
                try {
                    prepareDecode(frameIndex, columnIndexes, true);
                    parquetBuffers = acquireBuffer(frameIndex, FRAME_MEMORY_MASK);
                    decodeAndAccount(frameIndex, parquetBuffers);
                    parquetBuffers.recordDecodedColumns(
                            addressCache.getColumnCount(),
                            columnIndexes,
                            format == PartitionFormat.PARQUET ? projection : null
                    );
                } catch (Throwable th) {
                    // Same hazard as the record fast path; drop frameMemory's stale binding.
                    frameMemory.clear();
                    throw th;
                }
            } else if (parquetBuffers.trailingMaxRows > 0) {
                try {
                    prepareDecode(frameIndex, columnIndexes, true);
                    decodeAndAccount(frameIndex, parquetBuffers);
                } catch (Throwable th) {
                    frameMemory.clear();
                    throw th;
                }
            }
            frameMemory.currentDecodedFrameBuffers = parquetBuffers;
            frameMemory.pageAddresses = parquetBuffers.pageAddresses;
            frameMemory.auxPageAddresses = parquetBuffers.auxPageAddresses;
            frameMemory.pageSizes = parquetBuffers.pageSizes;
            frameMemory.auxPageSizes = parquetBuffers.auxPageSizes;
            frameMemory.columnTopRows = parquetBuffers.columnTopRows;
            frameMemory.columnOffset = 0; // parquet buffers use 0 offset
        }

        frameMemory.frameIndex = frameIndex;
        frameMemory.frameFormat = decodedFormat;
        frameMemory.columnIndexes = columnIndexes;
        return frameMemory;
    }

    /**
     * As {@link #navigateTo(int, PageFrameMemoryRecord)}, returning the number of rows the
     * record can address in the frame: the declared span for an exact frame, otherwise the
     * decoded row count (see {@link PageFrameMemory#getRowCount()}).
     */
    public long navigateToAndCount(int frameIndex, PageFrameMemoryRecord record) {
        navigateTo(frameIndex, record);
        if (addressCache.isFrameRowCountExact(frameIndex)) {
            return addressCache.getFrameSize(frameIndex);
        }
        final byte usageBit = record.getLetter() == PageFrameMemoryRecord.RECORD_A_LETTER ? RECORD_A_MASK : RECORD_B_MASK;
        final DecodedFrameBuffers buffers = getBound(usageBit);
        if (buffers == null || buffers.frameIndex != frameIndex || buffers.rowCount < 0) {
            throw CairoException.critical(0)
                    .put("inexact page frame is not decoded for the record [frameIndex=").put(frameIndex)
                    .put(']');
        }
        return buffers.rowCount;
    }

    /**
     * Navigates to the given frame and ensures at least {@code maxRows} leading surviving
     * rows (or the entire frame when fewer survive) are decoded and addressable from row 0.
     * For exact or non-custom frames, delegates to {@link #navigateTo(int, int, int)}.
     */
    public PageFrameMemory navigateToLeadingRows(int frameIndex, int maxRows) {
        if (maxRows <= 0) {
            return navigateTo(frameIndex, 0, 0);
        }
        if (addressCache.isFrameRowCountExact(frameIndex)) {
            return navigateTo(frameIndex, 0, maxRows);
        }
        // PageFrameAddressCache rejects inexact frames without a custom decode.
        assert usesCustomDecode(frameIndex);
        if (frameMemory.frameIndex == frameIndex && frameMemory.columnIndexes == null
                && isFrameMemoryCoveringLeadingRows(frameIndex, maxRows)) {
            return frameMemory;
        }
        final int rowGroupLo = addressCache.getParquetRowGroupLo(frameIndex);
        final int rowGroupHi = addressCache.getParquetRowGroupHi(frameIndex);
        if (maxRows >= rowGroupHi - rowGroupLo) {
            return navigateTo(frameIndex, 0, Integer.MAX_VALUE);
        }
        DecodedFrameBuffers parquetBuffers = tryHit(frameIndex, FRAME_MEMORY_MASK);
        try {
            if (parquetBuffers == null) {
                prepareDecode(frameIndex);
                parquetBuffers = acquireBuffer(frameIndex, FRAME_MEMORY_MASK);
                decodeLeadingAndAccount(frameIndex, parquetBuffers, rowGroupLo, rowGroupHi, maxRows);
            } else if (parquetBuffers.trailingMaxRows > 0) {
                prepareDecode(frameIndex);
                decodeLeadingAndAccount(frameIndex, parquetBuffers, rowGroupLo, rowGroupHi, maxRows);
            } else {
                // Inexact frames never use row-filtered or frameRowLo > 0 decodes.
                assert !parquetBuffers.isRowFiltered && parquetBuffers.decodedRowLo <= rowGroupLo;
                if (parquetBuffers.rowCount < maxRows && parquetBuffers.decodedRowHi < rowGroupHi) {
                    prepareDecode(frameIndex);
                    decodeLeadingAndAccount(frameIndex, parquetBuffers, rowGroupLo, rowGroupHi, maxRows);
                } else {
                    prepareDecode(frameIndex);
                }
            }
        } catch (Throwable th) {
            frameMemory.clear();
            throw th;
        }
        frameMemory.currentDecodedFrameBuffers = parquetBuffers;
        frameMemory.pageAddresses = parquetBuffers.pageAddresses;
        frameMemory.auxPageAddresses = parquetBuffers.auxPageAddresses;
        frameMemory.pageSizes = parquetBuffers.pageSizes;
        frameMemory.auxPageSizes = parquetBuffers.auxPageSizes;
        frameMemory.columnTopRows = parquetBuffers.columnTopRows;
        frameMemory.columnOffset = 0;
        frameMemory.frameIndex = frameIndex;
        frameMemory.frameFormat = getDecodedFrameFormat(frameIndex, addressCache.getFrameFormat(frameIndex));
        frameMemory.columnIndexes = null;
        return frameMemory;
    }

    /**
     * Navigates to the given frame and ensures at least {@code maxRows} trailing surviving
     * rows (or the entire frame when fewer survive) are decoded in ascending order.
     * For exact frames, decodes only the trailing {@code [frameSize - maxRows, frameSize)}
     * window via {@link #navigateTo(int, int, int)}. For an inexact custom-decode frame,
     * walks backward with keys only and materializes payload columns only for the surviving
     * rows (packing them at {@code 0..rowCount-1} when the frame is not exhausted).
     */
    public PageFrameMemory navigateToTrailingRows(int frameIndex, int maxRows) {
        if (maxRows <= 0) {
            return navigateTo(frameIndex, 0, 0);
        }
        if (addressCache.isFrameRowCountExact(frameIndex)) {
            final long frameSize = addressCache.getFrameSize(frameIndex);
            final int inFrameLo = (int) Math.max(0, frameSize - maxRows);
            final int inFrameHi = (int) Math.min(frameSize, Integer.MAX_VALUE);
            return navigateTo(frameIndex, inFrameLo, inFrameHi);
        }
        assert usesCustomDecode(frameIndex);
        if (frameMemory.frameIndex == frameIndex && frameMemory.columnIndexes == null
                && isFrameMemoryCoveringTrailingRows(frameIndex, maxRows)) {
            return frameMemory;
        }
        final int rowGroupLo = addressCache.getParquetRowGroupLo(frameIndex);
        final int rowGroupHi = addressCache.getParquetRowGroupHi(frameIndex);
        if (maxRows >= rowGroupHi - rowGroupLo) {
            return navigateTo(frameIndex, 0, Integer.MAX_VALUE);
        }
        DecodedFrameBuffers parquetBuffers = tryHit(frameIndex, FRAME_MEMORY_MASK);
        try {
            if (parquetBuffers == null) {
                prepareDecode(frameIndex);
                parquetBuffers = acquireBuffer(frameIndex, FRAME_MEMORY_MASK);
                decodeTrailingAndAccount(frameIndex, parquetBuffers, rowGroupLo, rowGroupHi, maxRows);
            } else if (!isBufferCoveringTrailingRows(parquetBuffers, rowGroupLo, rowGroupHi, maxRows)) {
                prepareDecode(frameIndex);
                decodeTrailingAndAccount(frameIndex, parquetBuffers, rowGroupLo, rowGroupHi, maxRows);
            } else {
                prepareDecode(frameIndex);
            }
        } catch (Throwable th) {
            frameMemory.clear();
            throw th;
        }
        frameMemory.currentDecodedFrameBuffers = parquetBuffers;
        frameMemory.pageAddresses = parquetBuffers.pageAddresses;
        frameMemory.auxPageAddresses = parquetBuffers.auxPageAddresses;
        frameMemory.pageSizes = parquetBuffers.pageSizes;
        frameMemory.auxPageSizes = parquetBuffers.auxPageSizes;
        frameMemory.columnTopRows = parquetBuffers.columnTopRows;
        frameMemory.columnOffset = 0;
        frameMemory.frameIndex = frameIndex;
        frameMemory.frameFormat = getDecodedFrameFormat(frameIndex, addressCache.getFrameFormat(frameIndex));
        frameMemory.columnIndexes = null;
        return frameMemory;
    }

    /**
     * Record-binding counterpart to {@link #navigateToTrailingRows(int, int)}, used by
     * {@code recordAt()} to address a row inside a trailing-partial slice without widening
     * the cached buffer to the full frame (which would shift row indices).
     */
    public void navigateToTrailingRows(int frameIndex, int maxRows, PageFrameMemoryRecord record) {
        if (maxRows <= 0 || addressCache.isFrameRowCountExact(frameIndex)) {
            navigateTo(frameIndex, record);
            return;
        }
        final int rowGroupLo = addressCache.getParquetRowGroupLo(frameIndex);
        final int rowGroupHi = addressCache.getParquetRowGroupHi(frameIndex);
        if (maxRows >= rowGroupHi - rowGroupLo) {
            navigateTo(frameIndex, record);
            return;
        }
        final byte usageBit = record.getLetter() == PageFrameMemoryRecord.RECORD_A_LETTER ? RECORD_A_MASK : RECORD_B_MASK;
        if (record.getFrameIndex() == frameIndex && record.getBoundPool() == this && record.getBoundGeneration() == bindGeneration) {
            final DecodedFrameBuffers bound = getBound(usageBit);
            if (bound != null && bound.frameIndex == frameIndex && isBufferCoveringTrailingRows(bound, rowGroupLo, rowGroupHi, maxRows)) {
                return;
            }
        }
        final DecodedFrameBuffers parquetBuffers = tryHit(frameIndex, usageBit);
        DecodedFrameBuffers resolved = parquetBuffers;
        if (resolved == null) {
            try {
                prepareDecode(frameIndex);
                resolved = acquireBuffer(frameIndex, usageBit);
                decodeTrailingAndAccount(frameIndex, resolved, rowGroupLo, rowGroupHi, maxRows);
            } catch (Throwable th) {
                record.clear();
                throw th;
            }
        } else if (!isBufferCoveringTrailingRows(resolved, rowGroupLo, rowGroupHi, maxRows)) {
            try {
                prepareDecode(frameIndex);
                decodeTrailingAndAccount(frameIndex, resolved, rowGroupLo, rowGroupHi, maxRows);
            } catch (Throwable th) {
                record.clear();
                throw th;
            }
        }
        record.initDecoded(
                frameIndex,
                resolved.decodedFrameFormat,
                resolved.rowIdOffset,
                resolved.pageAddresses,
                resolved.auxPageAddresses,
                resolved.pageSizes,
                resolved.auxPageSizes,
                addressCache.getColumnCount(),
                resolved.hasTypeCasts,
                resolved.sourceColumnTypes,
                resolved.columnTopRows,
                this,
                bindGeneration
        );
    }

    public void of(PageFrameAddressCache addressCache) {
        of(addressCache, ParquetDecodeHint.MONOTONIC);
    }

    public void of(PageFrameAddressCache addressCache, ParquetDecodeHint hint) {
        of(addressCache, hint, null);
    }

    /**
     * Binds the pool to the address cache of a query, as
     * {@link #of(PageFrameAddressCache, ParquetDecodeHint)} does, and limits what a Parquet frame
     * decodes to the query columns of the projection. Every navigation resolves and decodes only
     * those columns of a Parquet frame, with their lazy type conversions and column tops, and
     * publishes address 0 for the others: the record path, the windowed and full-frame paths, the
     * column subset of {@link #navigateTo(int, IntHashSet)} and
     * {@link PageFrameMemory#populateRemainingColumns}. A record reads a column outside the
     * projection as NULL, and {@link PageFrameMemory#hasColumnTops()} reports a column top for it.
     * Native and covered frames publish every column, as they do without a projection. A null
     * projection decodes every column, and an empty one none.
     * <p>
     * The projection stays fixed until the next {@code of()}, {@link #releaseQueryResources()},
     * {@link #clear()} or {@link #close()}, all of which drop it, so every buffer that the pool caches
     * for the query holds the same columns. The pool only reads the set: the owner keeps it unchanged
     * while any pool holds it, and may share it between pools.
     */
    public void of(PageFrameAddressCache addressCache, ParquetDecodeHint hint, @Nullable IntHashSet projection) {
        releaseDecodedFrameBuffers();
        // A new query (or the same query's next address cache) invalidates any
        // covered buffers retained for stable-string aggregates of the prior one.
        releaseCoveringBuffers();
        this.addressCache = addressCache;
        this.decodeHint = hint;
        decodeCount = 0;
        this.projection = projection;
        this.effectiveBudgetBytes = hint.applyTo(maxCacheBytes);
        maxNativeBytes = Long.MAX_VALUE;
        Misc.free(parquetMetaDecoder);
        // A later query can reuse the same addresses for different partition mappings.
        partitionFrameWindowContext = Misc.free(partitionFrameWindowContext);
        Misc.free(legacyDecoder);
        activeDecoder = null;
        countRowGroupBuffers = Misc.free(countRowGroupBuffers);
        countScratchCache = Misc.free(countScratchCache);
        hasFullProjectionMap = false;
        recordAtSlices.clear();
        Misc.clear(recordAtRows);
        isKnownDecodedBytesRecordingEnabled = false;
        lastDecodedFrameBytes = null;
    }

    @Override
    public void recordAt(Record record, long atRowId) {
        final PageFrameMemoryRecord frameMemoryRecord = (PageFrameMemoryRecord) record;
        navigateTo(Rows.toPartitionIndex(atRowId), frameMemoryRecord);
        frameMemoryRecord.setRowIndex(Rows.toLocalRowID(atRowId));
    }

    public void recordKnownFrameDecodedBytes(int frameIndex, long decodedBytes) {
        if (frameIndex < 0 || decodedBytes < 0L || !isRecordingKnownDecodedBytes()) {
            return;
        }
        if (lastDecodedFrameBytes == null) {
            lastDecodedFrameBytes = new IntLongHashMap();
        }
        lastDecodedFrameBytes.put(frameIndex, decodedBytes);
    }

    /**
     * Frees all decoded Parquet buffers and clears bookkeeping.
     * <p>
     * Bulk shutdown path: this does NOT honor the {@code usageFlags} pin
     * bits, so any {@link PageFrameMemoryRecord} or {@code frameMemory}
     * flyweight still bound to a cached entry will hold a dangling pointer
     * after this returns. Callers must ensure all records are abandoned
     * before invoking. Used from {@link #clear()} / {@link #close()} /
     * {@link #of(PageFrameAddressCache)} and from the async reduce paths that
     * release decoded frames between dispatch rounds.
     */
    public void releaseDecodedFrameBuffers() {
        freeSortedTieGroup();
        DecodedFrameBuffers b = lruHead;
        // byFrameIndex stays in lockstep with the LRU list, so an empty list means
        // an empty map: skip its O(capacity) clear on the common all-native scan.
        final boolean hadCachedBuffers = b != null;
        while (b != null) {
            DecodedFrameBuffers next = b.next;
            b.close();
            if (freeDecodedFrameBufferShells.size() < SHELL_POOL_CAP) {
                freeDecodedFrameBufferShells.add(b);
            }
            b = next;
        }
        forgetCachedBuffers(hadCachedBuffers);
    }

    /**
     * Makes the pool free what nothing reads at once, as the batch engine releases its memory: an entry past the
     * budget goes as soon as its last reader unpins it, not at the trim after the next decode, and a budget of zero
     * keeps no entry that nothing pins. The mode lasts the life of the pool.
     */
    public void releaseUnreadFrames() {
        isReleasingUnreadFrames = true;
    }

    private void forgetCachedBuffers(boolean hadCachedBuffers) {
        lruHead = null;
        lruTail = null;
        if (hadCachedBuffers) {
            byFrameIndex.clear();
        }
        clearLastDecodedFrameBytes();
        boundForRecordA = null;
        boundForRecordB = null;
        boundForFrameMemory = null;
        bindGeneration++;
        cachedBytes = 0;
        cachedNativeBytes = 0;
        cachedNativePeak = 0;
        if (frameMemory != null) {
            frameMemory.clear();
        }
        // NOTE: covered (CoveringBuffers) buffers are deliberately NOT freed here.
        // The async reduce paths call this per frame, but a covered frame's native
        // buffers must outlive a single frame -- zero-copy first()/last() over a
        // covered NATIVE varchar/string stores a raw pointer into them for the
        // merge phase. They are freed only at a query boundary by
        // releaseCoveringBuffers() (of / clear / close).
    }

    public void releaseFrameMemory() {
        frameMemory.clear();
        unbind(FRAME_MEMORY_MASK);
    }

    /**
     * Releases the native base views borrowed by the current custom (cold-delta) frame window,
     * if any. The window decoder holds them across a decode, so a failed decode must drop them.
     */
    public void releasePartitionFrameWindow() {
        if (partitionFrameWindowContext != null) {
            partitionFrameWindowContext.releaseWindow();
        }
        countScratchCache = Misc.free(countScratchCache);
    }

    /**
     * Releases every resource and borrowed binding owned by the current query while retaining
     * reusable container allocations for the next {@link #of(PageFrameAddressCache)} call.
     * <p>
     * Callers must first abandon any {@link PageFrameMemoryRecord} aliases into this pool. This
     * method closes the pool-local decoders while their source frame decoders are still valid, so
     * it must also run before the cursor that owns the address cache's Parquet metadata mappings is
     * closed. The address cache itself is borrowed and must be cleared separately by its owner.
     */
    public void releaseQueryResources() {
        releaseDecodedFrameBuffers();
        releaseCoveringBuffers();
        Misc.free(parquetMetaDecoder);
        partitionFrameWindowContext = Misc.free(partitionFrameWindowContext);
        Misc.free(legacyDecoder);
        activeDecoder = null;
        countRowGroupBuffers = Misc.free(countRowGroupBuffers);
        countScratchCache = Misc.free(countScratchCache);
        addressCache = null;
        sortedTieGroup.setMemoryTracker(null);
        memoryTracker = null;
        projection = null;
        hasFullProjectionMap = false;
        hasTypeCasts = false;
        decodeColumns.clear();
        decodeColumnToSlot.clear();
        columnIdToParquetIdx.clear();
        queryToSlot.clear();
        sourceColumnTypes.clear();
        declaredFrameRowCounts.clear();
        recordAtSlices.clear();
        Misc.clear(recordAtRows);
        isKnownDecodedBytesRecordingEnabled = false;
        lastDecodedFrameBytes = null;
    }

    /**
     * Sets the breaker that index cursors opened through this pool's source-row resolvers consult.
     */
    public void setCircuitBreaker(SqlExecutionCircuitBreaker circuitBreaker) {
        this.circuitBreaker = circuitBreaker;
    }

    /**
     * Binds the per-query tracker propagated to each decode buffer on reopen.
     * Owners set it at per-query init (before the first {@link #navigateTo});
     * context-less owners leave it null for global-only accounting. A null
     * tracker is valid and matches pre-tracker behavior.
     */
    public void setMemoryTracker(MemoryTracker memoryTracker) {
        if (this.memoryTracker != memoryTracker) {
            this.memoryTracker = memoryTracker;
            releasePartitionFrameWindow();
            freeSortedTieGroup();
            sortedTieGroup.setMemoryTracker(memoryTracker);
            if (countRowGroupBuffers != null) {
                countRowGroupBuffers.close();
                countRowGroupBuffers.setMemoryTracker(memoryTracker);
            }
        }
    }

    /**
     * Sets the hint, which scales the budget of the cache, and keeps the cap on the native bytes of the cached buffers,
     * see {@link #setParquetDecodeHint(ParquetDecodeHint, long)}.
     */
    public void setParquetDecodeHint(ParquetDecodeHint hint) {
        this.decodeHint = hint;
        this.effectiveBudgetBytes = hint.applyTo(maxCacheBytes);
        if (hint != ParquetDecodeHint.SCATTERED) {
            isKnownDecodedBytesRecordingEnabled = false;
            lastDecodedFrameBytes = null;
        }
        // A shrink (SCATTERED -> MONOTONIC) can leave cachedBytes above the new ceiling.
        trimToBudget();
    }

    /**
     * Sets the hint as {@link #setParquetDecodeHint(ParquetDecodeHint)} does, and caps the native bytes that the cached
     * buffers retain, see {@link #getCachedNativeBytes()}, at {@code maxNativeBytes}: the memory that a query memory
     * limit leaves the walk of an owner, or Long.MAX_VALUE for no cap. The cap lasts until the owner sets another or
     * binds the pool to a query anew.
     */
    public void setParquetDecodeHint(ParquetDecodeHint hint, long maxNativeBytes) {
        this.maxNativeBytes = maxNativeBytes;
        setParquetDecodeHint(hint);
    }

    public void setRecordAtRows(@Nullable RecordCursor.RowIdSource source) {
        final boolean hasRowFiltered = evictRowFilteredBuffers() || recordAtSlices.size() > 0;
        if (hasRowFiltered) {
            clearLastDecodedFrameBytes();
        }
        recordAtSlices.clear();
        if (recordAtRows != null) {
            recordAtRows.clear();
        }
        if (source == null || !addressCache.hasDecodedFrames()) {
            return;
        }
        if (recordAtRows == null) {
            recordAtRows = new DirectLongList(256, MemoryTag.NATIVE_DEFAULT);
        }
        source.copyParquetRowIdsTo(recordAtRows, addressCache);
        final long kept = recordAtRows.size();
        if (kept == 0 || kept > Integer.MAX_VALUE) {
            recordAtRows = Misc.free(recordAtRows);
            return;
        }
        // First pass: per-frame declared-row counts plus a sortedness probe. When no
        // frame is sparse enough for row-filtered decode (e.g. an unfiltered sort
        // declares every row of every frame), bail out before paying for the sort.
        final int frameCount = addressCache.getFrameCount();
        declaredFrameRowCounts.setAll(frameCount, 0);
        boolean isSorted = true;
        long prevRowId = recordAtRows.get(0);
        for (long i = 0; i < kept; i++) {
            final long rowId = recordAtRows.get(i);
            isSorted &= Long.compareUnsigned(prevRowId, rowId) <= 0;
            prevRowId = rowId;
            declaredFrameRowCounts.increment(Rows.toPartitionIndex(rowId));
        }
        boolean hasEligibleFrame = false;
        for (int f = 0; f < frameCount; f++) {
            final int declared = declaredFrameRowCounts.getQuick(f);
            if (declared > 0 && isRowFilterEligible(f, declared)) {
                hasEligibleFrame = true;
                break;
            }
        }
        if (!hasEligibleFrame) {
            recordAtRows = Misc.free(recordAtRows);
            return;
        }
        clearLastDecodedFrameBytes();
        if (!isSorted) {
            Vect.sortULongAscInPlace(recordAtRows.getAddress(), kept);
        }
        // Strip the frame bits in place (each frame's segment stays ascending within
        // the frame) and index the segments, so a decode can hand its segment straight
        // to the decoder without a local-row scratch copy.
        int runStart = 0;
        int runFrame = -1;
        for (int i = 0, n = (int) kept; i < n; i++) {
            final long rowId = recordAtRows.get(i);
            final int frameIndex = Rows.toPartitionIndex(rowId);
            if (frameIndex != runFrame) {
                if (runFrame >= 0) {
                    recordAtSlices.put(runFrame, Numbers.encodeLowHighInts(runStart, i));
                }
                runFrame = frameIndex;
                runStart = i;
            }
            recordAtRows.set(i, Rows.toLocalRowID(rowId));
        }
        recordAtSlices.put(runFrame, Numbers.encodeLowHighInts(runStart, (int) kept));
    }

    /**
     * The most native bytes the cached Parquet buffers retained at once, see {@link #getCachedNativeBytes()}, since the
     * last call or since the pool let go of its buffers, which the next call measures from what they retain now.
     */
    public long takeCachedNativePeak() {
        final long retained = getCachedNativeBytes();
        final long peak = Math.max(cachedNativePeak, retained);
        cachedNativePeak = retained;
        return peak;
    }

    public void touchCachedFrame(int frameIndex) {
        if (decodeHint == ParquetDecodeHint.SCATTERED) {
            final DecodedFrameBuffers buffers = byFrameIndex.get(frameIndex);
            if (buffers != null) {
                lruMoveToTail(buffers);
            }
        }
    }

    /**
     * Releases all active frame-memory and record pins without evicting cached decoded frames,
     * making previously pinned buffers eligible for LRU eviction while keeping them warm for
     * subsequent cache hits.
     */
    public void unbindAll() {
        final boolean hasPin = boundForFrameMemory != null || boundForRecordA != null || boundForRecordB != null;
        unbind(FRAME_MEMORY_MASK);
        unbind(RECORD_A_MASK);
        unbind(RECORD_B_MASK);
        if (hasPin) {
            frameMemory.clear();
            bindGeneration++;
        }
    }

    public boolean usesCustomDecode(int frameIndex) {
        return usesCustomDecode(addressCache, frameIndex);
    }

    /**
     * The bytes of the decompressed pages that decoding the projection of rows {@code [inFrameRowLo, inFrameRowHi)} of
     * Parquet frame {@code frameIndex} through {@code progress} would hold, which a reader reserves before the decode, see
     * {@link ParquetColumnResolver#windowPageBytes}.
     */
    public long windowPageBytes(int frameIndex, int inFrameRowLo, int inFrameRowHi, ParquetDecodeProgress progress) {
        if (addressCache.getPartitionFrameState(frameIndex) != 0) {
            return 0;
        }
        final int rowGroupLo = addressCache.getParquetRowGroupLo(frameIndex);
        final int rowGroupHi = addressCache.getParquetRowGroupHi(frameIndex);
        final int decodeLo = (int) Math.min(rowGroupHi, rowGroupLo + (long) inFrameRowLo);
        final int decodeHi = (int) Math.min(rowGroupHi, rowGroupLo + (long) inFrameRowHi);
        final int rowGroup = addressCache.getParquetRowGroup(frameIndex);
        final long allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, memoryTracker);
        prepareDecode(frameIndex);
        try {
            return activeDecoder.windowPageBytes(allocator, decodeColumns, rowGroup, decodeLo, decodeHi, progress);
        } catch (Throwable th) {
            classifyReadFailure(th);
            throw th;
        }
    }

    private static boolean usesCustomDecode(PageFrameAddressCache cache, int frameIndex) {
        // The address cache sets hasDecodedFrames for every frame that needs materialization.
        // Native-only queries skip the state read, which the record path runs once per row.
        if (!cache.hasDecodedFrames()) {
            return false;
        }
        final long state = cache.getPartitionFrameState(frameIndex);
        return state != 0 && PartitionFrameState.requiresMaterialization(state, cache.getParquetRowGroup(frameIndex));
    }

    private void accountDecode(DecodedFrameBuffers parquetBuffers) {
        accountDecode(parquetBuffers, true);
    }

    private void accountDecode(DecodedFrameBuffers parquetBuffers, boolean recordKnownBytes) {
        decodeCount++;
        if (parquetBuffers.decodedBytes > parquetBuffers.retainedBytes) {
            cachedBytes += parquetBuffers.decodedBytes - parquetBuffers.retainedBytes;
            parquetBuffers.retainedBytes = parquetBuffers.decodedBytes;
        }
        final long nativeBytes = parquetBuffers.rowGroupBuffers.getRetainedCapacity(true);
        cachedNativeBytes += nativeBytes - parquetBuffers.retainedNativeBytes;
        parquetBuffers.retainedNativeBytes = nativeBytes;
        // a decode retains its buffer beside the others before the trim lets go of those past the budget
        cachedNativePeak = Math.max(cachedNativePeak, cachedNativeBytes);
        if (recordKnownBytes && parquetBuffers.isFullProjection && isRecordingKnownDecodedBytes() && isFullWindowDecoded(parquetBuffers.frameIndex, parquetBuffers)) {
            recordKnownFrameDecodedBytes(parquetBuffers.frameIndex, parquetBuffers.decodedBytes);
        }
        trimToBudget();
    }

    private DecodedFrameBuffers acquireBuffer(int frameIndex, byte usageBit) {
        assert getBound(usageBit) == null : "acquireBuffer requires the prior pin to have been cleared by tryHit";
        final boolean isNativeCapped = maxNativeBytes > 0 && maxNativeBytes < Long.MAX_VALUE;
        final boolean isBudgetOversizeEvict = decodeHint == ParquetDecodeHint.SCATTERED && effectiveBudgetBytes > 0;
        // Evict any unpinned entry that alone exceeds the budget (on revisiting hints) or finite
        // native cap before selecting a victim, so an oversized entry sitting behind a normal entry
        // in the LRU is not left resident while decoding the next frame. On MONOTONIC without a
        // finite native cap, preserve in-place buffer reuse across wide row groups.
        if ((isBudgetOversizeEvict && cachedBytes > effectiveBudgetBytes)
                || (isNativeCapped && cachedNativeBytes > maxNativeBytes)) {
            DecodedFrameBuffers entry = firstVictim();
            while (entry != null) {
                final DecodedFrameBuffers next = nextVictim(entry);
                if (entry.usageFlags == 0
                        && ((isBudgetOversizeEvict && entry.retainedBytes > effectiveBudgetBytes)
                        || (isNativeCapped && entry.getNativeBytes() > maxNativeBytes))) {
                    evictAndClose(entry);
                }
                entry = next;
            }
        }
        DecodedFrameBuffers victim = firstVictim();
        while (victim != null) {
            if (victim.usageFlags != 0) {
                victim = nextVictim(victim);
                continue;
            }
            final boolean isFull = cachedBytes >= effectiveBudgetBytes
                    || cachedNativeBytes >= maxNativeBytes
                    || byFrameIndex.size() >= maxCachedBuffers(decodeHint);
            // A decode the size of the victim's takes the cache past its budget, and the trim after it evicts this
            // victim first, so the decode reuses the victim's memory rather than a buffer that the trim frees. A walk that
            // revisits its frames frees the victim instead: its memory stays at the peak of what it decoded, which would
            // keep narrower frames out of the cache for the rest of the walk.
            final boolean isOverBudget = cachedBytes + victim.retainedBytes > effectiveBudgetBytes
                    || cachedNativeBytes + victim.getNativeBytes() > maxNativeBytes;
            if (isOverBudget && !isFull && decodeHint == ParquetDecodeHint.SCATTERED) {
                evictAndClose(victim);
                break;
            }
            if (isFull || isOverBudget) {
                // In-place reuse keeps the victim's native memory (and thus its
                // retainedBytes accounting); only the logical state resets.
                // init(PageFrameMemory) can bind a record to the victim without pinning it.
                bindGeneration++;
                byFrameIndex.remove(victim.frameIndex);
                lruUnlink(victim);
                victim.frameIndex = frameIndex;
                victim.usageFlags = usageBit;
                victim.decodedBytes = 0;
                victim.decodedFrameFormat = -1;
                victim.decodedRowHi = -1;
                victim.decodedRowLo = -1;
                victim.isFullRowGroupWindow = false;
                victim.rowCount = -1;
                victim.rowIdOffset = -1L;
                victim.slotCount = 0;
                victim.isRowFiltered = false;
                victim.trailingMaxRows = 0;
                lruAppend(victim);
                byFrameIndex.put(frameIndex, victim);
                setBound(usageBit, victim);
                return victim;
            }
            break;
        }
        final DecodedFrameBuffers buffers;
        final int shellCount = freeDecodedFrameBufferShells.size();
        if (shellCount > 0) {
            buffers = freeDecodedFrameBufferShells.getQuick(shellCount - 1);
            freeDecodedFrameBufferShells.remove(shellCount - 1);
        } else {
            buffers = new DecodedFrameBuffers();
        }
        // reopen() binds the pool's per-query tracker, then (re)allocates the
        // native buffers one by one. A fresh DecodedFrameBuffers defers its
        // RowGroupBuffers allocation to here (keepClosed ctor) so the decoded
        // column data charges the per-query limit instead of the global counter;
        // a reused shell re-allocates everything it freed when it was parked.
        // Either way the buffers is not yet tracked in lruHead/byFrameIndex, so a
        // partial reopen would orphan it: free what reopen() managed to allocate
        // and discard it.
        try {
            buffers.reopen();
        } catch (Throwable th) {
            buffers.close();
            throw th;
        }
        buffers.frameIndex = frameIndex;
        buffers.usageFlags = usageBit;
        lruAppend(buffers);
        byFrameIndex.put(frameIndex, buffers);
        setBound(usageBit, buffers);
        return buffers;
    }

    private void activateDecoder(int frameIndex) {
        activateDecoder(addressCache, frameIndex);
    }

    private void activateDecoder(PageFrameAddressCache cache, int frameIndex) {
        final long state = cache.getPartitionFrameState(frameIndex);
        if (state != 0) {
            if (partitionFrameWindowContext == null) {
                partitionFrameWindowContext = new PartitionFrameWindowContext(configuration);
            }
            final boolean bindingChanged = partitionFrameWindowContext.bind(state);
            if (bindingChanged || activeDecoder != null) {
                hasFullProjectionMap = false;
            }
            activeDecoder = null;
            return;
        }
        if (partitionFrameWindowContext != null) {
            partitionFrameWindowContext.unbind();
        }
        final ParquetDecoder frameDecoder = cache.getParquetDecoder(frameIndex);
        if (frameDecoder instanceof ParquetPartitionDecoder parquetMetaFrame) {
            if (parquetMetaDecoder == null) {
                // Created lazily so the configuration's decoder factory is fully wired before first use.
                parquetMetaDecoder = configuration.newParquetPartitionDecoder();
            }
            if (activeDecoder != parquetMetaDecoder
                    || parquetMetaDecoder.getParquetMetaAddr() != parquetMetaFrame.getParquetMetaAddr()
                    || parquetMetaDecoder.getParquetMetaSize() != parquetMetaFrame.getParquetMetaSize()) {
                activeDecoder = null;
                try {
                    parquetMetaDecoder.of(parquetMetaFrame);
                    buildColumnIdMap(parquetMetaDecoder);
                } catch (Throwable th) {
                    parquetMetaDecoder.classifyReadFailure(th);
                    throw th;
                }
                activeDecoder = parquetMetaDecoder;
            }
        } else {
            ParquetFileDecoder legacyFrame = (ParquetFileDecoder) frameDecoder;
            if (activeDecoder != legacyDecoder
                    || legacyDecoder.getFileAddr() != legacyFrame.getFileAddr()
                    || legacyDecoder.getFileSize() != legacyFrame.getFileSize()
                    || legacyDecoder.getPageFrameFileId() != legacyFrame.getPageFrameFileId()
                    || legacyDecoder.getIoFile() != legacyFrame.getIoFile()) {
                activeDecoder = null;
                legacyDecoder.of(legacyFrame);
                legacyDecoder.setIoMemoryTracker(memoryTracker);
                buildColumnIdMap(legacyDecoder);
                activeDecoder = legacyDecoder;
            }
        }
    }

    // Returns the decode slot the parquet column maps to, adding a new slot
    // (and its [parquetIdx, decodeType] entry in decodeColumns) on first sight.
    // A repeated parquet column reuses the slot recorded by the first caller;
    // resolveParquetColumn() relies on this de-duplication. Query columns that
    // share a parquet column share its decoded buffer, which holds the first
    // caller's decodeType, so a repeated parquet column must ask for that type.
    private int addDecodeSlotIfAbsent(int parquetIdx, int decodeType) {
        final int slotKey = decodeColumnToSlot.keyIndex(parquetIdx);
        final int existingSlot = decodeColumnToSlot.valueAt(slotKey);
        if (existingSlot >= 0) {
            final int existingDecodeType = decodeColumns.get(2L * existingSlot + 1);
            if (existingDecodeType != decodeType) {
                throw CairoException.critical(0)
                        .put("parquet column requested as two types [parquetColumn=").put(parquetIdx)
                        .put(", type=").put(ColumnType.nameOf(existingDecodeType))
                        .put(", otherType=").put(ColumnType.nameOf(decodeType))
                        .put(']');
            }
            return existingSlot;
        }
        final int slot = (int) (decodeColumns.size() / 2);
        decodeColumnToSlot.putAt(slotKey, parquetIdx, slot);
        decodeColumns.add(parquetIdx);
        decodeColumns.add(decodeType);
        return slot;
    }

    private void buildColumnIdMap(ParquetDecoder decoder) {
        final int parquetColumnCount = decoder.getColumnCount();
        columnIdToParquetIdx.clear();
        hasFullProjectionMap = false;
        // A table partition's file tags each column with its writer index. The field ids of an
        // external file may be set on some columns only, or repeat, so read_parquet() keys the
        // columns of its file by position, see ReadParquetRecordCursor.canProjectMetadata().
        final boolean isExternal = addressCache.isExternal();
        for (int i = 0; i < parquetColumnCount; i++) {
            final int id = isExternal ? i : decoder.getColumnId(i);
            columnIdToParquetIdx.put(id < 0 ? i : id, i);
        }
    }

    private void classifyReadFailure(Throwable failure) {
        if (activeDecoder instanceof ParquetPartitionDecoder partition) {
            partition.classifyReadFailure(failure);
        }
    }

    private void clearLastDecodedFrameBytes() {
        if (lastDecodedFrameBytes != null && lastDecodedFrameBytes.size() > 0) {
            lastDecodedFrameBytes.clear();
        }
    }

    private long countRowsTrailingUncached(PageFrameAddressCache cache, int frameIndex, int maxRows) {
        assert usesCustomDecode(cache, frameIndex);
        final int rowGroupLo = cache.getParquetRowGroupLo(frameIndex);
        final int rowGroupHi = cache.getParquetRowGroupHi(frameIndex);
        final int requestedRows = rowGroupHi - rowGroupLo;
        assert requestedRows > 0;
        if (countRowGroupBuffers == null) {
            countRowGroupBuffers = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        }
        countRowGroupBuffers.setMemoryTracker(memoryTracker);
        countRowGroupBuffers.reopen();
        try {
            prepareCountDecode(cache, frameIndex);
            final boolean isBounded = maxRows < requestedRows;
            final long frameState = cache.getPartitionFrameState(frameIndex);
            final int window = cache.getParquetRowGroup(frameIndex);
            if (isBounded && rowGroupHi == PartitionFrameState.getLogicalRowCount(frameState, window)) {
                partitionFrameWindowContext.prepareWindowTrailing(
                        cache, frameIndex, countRowGroupBuffers, rowGroupLo, maxRows
                );
            } else {
                partitionFrameWindowContext.prepareWindow(cache, frameIndex, countRowGroupBuffers);
            }
            final PartitionFrameDecoder decoder = partitionFrameWindowContext.decoder();
            final long resource = isBounded
                    ? decoder.decodeTrailingSubframe(countRowGroupBuffers, rowGroupLo, rowGroupHi, maxRows, false)
                    : decoder.decodeSubframe(countRowGroupBuffers, rowGroupLo, rowGroupHi);
            try {
                final long reported = validateInexactRowCount(frameIndex, requestedRows, decoder.decodedRowCount(resource));
                if (isBounded) {
                    validateLeadingInputRowCount(frameIndex, requestedRows, maxRows, reported, decoder.decodedInputRowCount(resource));
                }
                return Math.min(reported, maxRows);
            } finally {
                if (resource != 0) {
                    decoder.releaseDecodeResource(resource);
                }
            }
        } catch (Throwable th) {
            releasePartitionFrameWindow();
            throw th;
        }
    }

    private long countRowsUncached(PageFrameAddressCache cache, int frameIndex, int maxRows) {
        // PageFrameAddressCache rejects inexact frames without a custom decode.
        assert usesCustomDecode(cache, frameIndex);
        final int rowGroupLo = cache.getParquetRowGroupLo(frameIndex);
        final int rowGroupHi = cache.getParquetRowGroupHi(frameIndex);
        final int requestedRows = rowGroupHi - rowGroupLo;
        // PageFrameAddressCache requires 0 <= rowCountLo < frameSize for every inexact frame.
        assert requestedRows > 0;
        if (countRowGroupBuffers == null) {
            countRowGroupBuffers = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        }
        countRowGroupBuffers.setMemoryTracker(memoryTracker);
        countRowGroupBuffers.reopen();
        try {
            prepareCountDecode(cache, frameIndex);
            final boolean isBounded = maxRows < requestedRows;
            if (isBounded) {
                partitionFrameWindowContext.prepareWindowForward(
                        cache, frameIndex, countRowGroupBuffers, (long) rowGroupLo + maxRows
                );
            } else {
                partitionFrameWindowContext.prepareWindow(cache, frameIndex, countRowGroupBuffers);
            }
            final PartitionFrameDecoder decoder = partitionFrameWindowContext.decoder();
            final long resource = isBounded
                    ? decoder.decodeSubframe(countRowGroupBuffers, rowGroupLo, rowGroupHi, maxRows)
                    : decoder.decodeSubframe(countRowGroupBuffers, rowGroupLo, rowGroupHi);
            try {
                final long reported = validateInexactRowCount(frameIndex, requestedRows, decoder.decodedRowCount(resource));
                if (isBounded) {
                    validateLeadingInputRowCount(frameIndex, requestedRows, maxRows, reported, decoder.decodedInputRowCount(resource));
                }
                return Math.min(reported, maxRows);
            } finally {
                if (resource != 0) {
                    decoder.releaseDecodeResource(resource);
                }
            }
        } catch (Throwable th) {
            releasePartitionFrameWindow();
            throw th;
        }
    }

    private void decodeAndAccount(int frameIndex, DecodedFrameBuffers decodedFrameBuffers) {
        final int rowGroupLo = addressCache.getParquetRowGroupLo(frameIndex);
        final int rowGroupHi = addressCache.getParquetRowGroupHi(frameIndex);
        decodeWindowAndAccount(frameIndex, decodedFrameBuffers, rowGroupLo, rowGroupHi, 0);
    }

    /**
     * Acquire (or reuse) this pool's per-frame {@link CoveringBuffers} for a
     * single-key covered frame and decode its covered columns into them, returning
     * the buffers; returns {@code null} for a non-covered frame or a frame already
     * materialized by its producer. Shared by the flyweight
     * ({@link #patchCoveredFrameMemory}) and record ({@link #navigateCoveredRecord})
     * arms so both decode identically.
     */
    @Nullable
    private CoveringBuffers decodeCoveredFrame(int frameIndex) {
        if (!addressCache.isFrameCovered(frameIndex)) {
            return null;
        }
        final int key = addressCache.getCoveredKey(frameIndex);
        if (key == SymbolTable.VALUE_NOT_FOUND) {
            // Multi-key (merged) covered frame: cannot be reproduced from a single
            // detached cursor.
            return null;
        }
        final IndexReader reader = addressCache.getCoveredIndexReader(frameIndex);
        if (reader == null) {
            // The producer already materialized this covered frame.
            return null;
        }
        final long rowLo = addressCache.getCoveredRowLo(frameIndex);
        final long rowHi = addressCache.getCoveredRowHi(frameIndex);
        final int[] includeIndices = addressCache.getCoveredIncludeIndices(frameIndex);
        // The frame's declared size is the covered (matched) row count, NOT the
        // base range width: see CoveringPageFrameCursor#finalizeFrame, which sets
        // partitionHi = count. It is bounded by the table's page-frame row cap in
        // practice, but guard the int cast so a pathological >2^31-row covered frame
        // fails loud rather than truncating and silently under-sizing every buffer.
        final long frameSize = addressCache.getFrameSize(frameIndex);
        if (frameSize > Integer.MAX_VALUE) {
            throw CairoException.nonCritical().put("covered frame too large [rows=").put(frameSize).put(']');
        }
        final int rowCount = (int) frameSize;
        // One CoveringBuffers per frame, retained for the query (see coveringByFrame).
        final int keyIndex = coveringByFrame.keyIndex(frameIndex);
        CoveringBuffers buffers = coveringByFrame.valueAt(keyIndex);
        if (buffers == null) {
            buffers = new CoveringBuffers();
            coveringByFrame.putAt(keyIndex, frameIndex, buffers);
        }
        // Idempotent: decode() is a no-op once this frame has been decoded, so a
        // repeat navigate to the same frame reuses the live buffers (and keeps any
        // pointers stable aggregates stored into them).
        buffers.decode(frameIndex, reader, key, rowLo, rowHi, includeIndices, rowCount);
        return buffers;
    }

    private void decodeLeadingAndAccount(int frameIndex, DecodedFrameBuffers decodedFrameBuffers, int rowLo, int rowHi, int maxRows) {
        try {
            partitionFrameWindowContext.prepareWindowForward(
                    addressCache, frameIndex, decodedFrameBuffers.rowGroupBuffers, (long) rowLo + maxRows
            );
            decodedFrameBuffers.decodeLeading(partitionFrameWindowContext.decoder(), decodeColumns, rowLo, rowHi, maxRows);
        } catch (Throwable th) {
            evictHalfInitialized(decodedFrameBuffers, th);
            releasePartitionFrameWindow();
            throw th;
        }
        decodedFrameBuffers.decodedFrameFormat = getDecodedFrameFormat(frameIndex, addressCache.getFrameFormat(frameIndex));
        decodedFrameBuffers.rowIdOffset = addressCache.getRowIdOffset(frameIndex);
        decodedFrameBuffers.isFullRowGroupWindow = decodedFrameBuffers.trailingMaxRows == 0
                && decodedFrameBuffers.decodedRowLo <= addressCache.getParquetRowGroupLo(frameIndex)
                && decodedFrameBuffers.decodedRowHi >= addressCache.getParquetRowGroupHi(frameIndex);
        decodedFrameBuffers.isFullProjection = hasFullProjectionMap;
        accountDecode(decodedFrameBuffers);
    }

    private void decodeTrailingAndAccount(int frameIndex, DecodedFrameBuffers decodedFrameBuffers, int rowLo, int rowHi, int maxRows) {
        final boolean isFullProjection = hasFullProjectionMap;
        try {
            final long frameState = addressCache.getPartitionFrameState(frameIndex);
            final int window = addressCache.getParquetRowGroup(frameIndex);
            if (rowHi == PartitionFrameState.getLogicalRowCount(frameState, window)
                    && partitionFrameWindowContext.tryPrepareWindowTrailing(
                    addressCache, frameIndex, decodedFrameBuffers.rowGroupBuffers, rowLo, maxRows)) {
                decodedFrameBuffers.decodeTrailing(partitionFrameWindowContext.decoder(), decodeColumns, rowLo, rowHi, maxRows);
            } else if (partitionFrameWindowContext.hasExtraParquetPayloadColumns(addressCache, frameIndex, decodeColumns)) {
                decodeTrailingParquetTwoPhase(frameIndex, decodedFrameBuffers, rowLo, rowHi, maxRows);
            } else {
                partitionFrameWindowContext.prepareWindow(addressCache, frameIndex, decodedFrameBuffers.rowGroupBuffers);
                decodedFrameBuffers.decodeTrailing(partitionFrameWindowContext.decoder(), decodeColumns, rowLo, rowHi, maxRows);
            }
        } catch (Throwable th) {
            evictHalfInitialized(decodedFrameBuffers, th);
            releasePartitionFrameWindow();
            throw th;
        }
        decodedFrameBuffers.decodedFrameFormat = getDecodedFrameFormat(frameIndex, addressCache.getFrameFormat(frameIndex));
        decodedFrameBuffers.rowIdOffset = addressCache.getRowIdOffset(frameIndex);
        decodedFrameBuffers.isFullRowGroupWindow = decodedFrameBuffers.trailingMaxRows == 0
                && decodedFrameBuffers.decodedRowLo <= addressCache.getParquetRowGroupLo(frameIndex)
                && decodedFrameBuffers.decodedRowHi >= addressCache.getParquetRowGroupHi(frameIndex);
        decodedFrameBuffers.isFullProjection = isFullProjection;
        accountDecode(decodedFrameBuffers);
    }

    private void decodeTrailingParquetTwoPhase(int frameIndex, DecodedFrameBuffers decodedFrameBuffers, int rowLo, int rowHi, int maxRows) {
        if (countRowGroupBuffers == null) {
            countRowGroupBuffers = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        }
        countRowGroupBuffers.setMemoryTracker(memoryTracker);
        countRowGroupBuffers.reopen();
        // Phase 1: keys-only backward resolve (decodes only timestamp + dedup keys from Parquet base).
        hasFullProjectionMap = false;
        partitionFrameWindowContext.prepareKeysOnlyWindow(addressCache, frameIndex, countRowGroupBuffers);
        final PartitionFrameDecoder decoder = partitionFrameWindowContext.decoder();
        final int requestedRows = rowHi - rowLo;
        final long keysResource = decoder.decodeTrailingSubframe(countRowGroupBuffers, rowLo, rowHi, maxRows, true);
        final long reported;
        final int consumed;
        final long baseRowRange;
        try {
            reported = validateInexactRowCount(frameIndex, requestedRows, decoder.decodedRowCount(keysResource));
            consumed = validateLeadingInputRowCount(frameIndex, requestedRows, maxRows, reported, decoder.decodedInputRowCount(keysResource));
            baseRowRange = decoder.decodedBaseRowRange(keysResource);
        } finally {
            if (keysResource != 0) {
                decoder.releaseDecodeResource(keysResource);
            }
        }
        if (baseRowRange < 0) {
            // Fallback for custom decoders that do not support base-row-range materialization.
            prepareDecode(frameIndex);
            partitionFrameWindowContext.prepareWindow(addressCache, frameIndex, decodedFrameBuffers.rowGroupBuffers);
            decodedFrameBuffers.decodeTrailing(decoder, decodeColumns, rowLo, rowHi, maxRows);
            return;
        }
        if (reported == 0) {
            decodedFrameBuffers.installEmptyTrailing(rowLo, rowHi, maxRows, consumed);
            return;
        }
        // Phase 2: decode Parquet payload columns only for [baseLo, baseHi) and replay retained runs.
        final int baseLo = Numbers.decodeLowInt(baseRowRange);
        final int baseHi = Numbers.decodeHighInt(baseRowRange);
        partitionFrameWindowContext.preparePayloadBaseViews(
                addressCache,
                frameIndex,
                decodeColumns,
                decodedFrameBuffers.rowGroupBuffers,
                baseLo,
                baseHi
        );
        try {
            decodedFrameBuffers.decodeRetainedTrailing(
                    decoder,
                    partitionFrameWindowContext.normalizedTargetColumns(),
                    partitionFrameWindowContext.payloadBaseViewsAddress(),
                    partitionFrameWindowContext.payloadBaseViewsCount(),
                    rowLo,
                    rowHi,
                    maxRows,
                    reported,
                    consumed
            );
        } finally {
            partitionFrameWindowContext.clearPayloadBaseViews();
        }
    }

    private void decodeRowFilteredAndAccount(int frameIndex, DecodedFrameBuffers decodedFrameBuffers, long slice) {
        final int sliceLo = Numbers.decodeLowInt(slice);
        final int sliceHi = Numbers.decodeHighInt(slice);
        decodeRowFilteredAndAccount(frameIndex, decodedFrameBuffers, recordAtRows.getAddress() + 8L * sliceLo, sliceHi - sliceLo, true);
    }

    private void decodeRowFilteredAndAccount(int frameIndex, DecodedFrameBuffers decodedFrameBuffers, long localRowsAddr, long localRowCount, boolean recordKnownBytes) {
        final int rowGroupIndex = addressCache.getParquetRowGroup(frameIndex);
        final int rowGroupLo = addressCache.getParquetRowGroupLo(frameIndex);
        final int rowGroupHi = addressCache.getParquetRowGroupHi(frameIndex);
        try {
            if (isPartitionFrameDecodeActive()) {
                partitionFrameWindowContext.prepareWindow(addressCache, frameIndex, decodedFrameBuffers.rowGroupBuffers);
                decodedFrameBuffers.decodeRowFiltered(
                        partitionFrameWindowContext.decoder(), decodeColumns, rowGroupLo, rowGroupHi,
                        localRowsAddr, localRowCount
                );
            } else {
                decodedFrameBuffers.decodeRowFiltered(
                        activeDecoder, decodeColumns, rowGroupIndex, rowGroupLo, rowGroupHi,
                        localRowsAddr, localRowCount
                );
            }
        } catch (Throwable th) {
            evictHalfInitialized(decodedFrameBuffers, th);
            releasePartitionFrameWindow();
            throw th;
        }
        decodedFrameBuffers.decodedFrameFormat = getDecodedFrameFormat(frameIndex, addressCache.getFrameFormat(frameIndex));
        decodedFrameBuffers.rowIdOffset = addressCache.getRowIdOffset(frameIndex);
        decodedFrameBuffers.isFullRowGroupWindow = true;
        decodedFrameBuffers.isFullProjection = hasFullProjectionMap;
        accountDecode(decodedFrameBuffers, recordKnownBytes);
    }

    private void decodeWindowAndAccount(int frameIndex, DecodedFrameBuffers decodedFrameBuffers, int decodeLo, int decodeHi, int frameRowLo) {
        final int rowGroupIndex = addressCache.getParquetRowGroup(frameIndex);
        try {
            if (isPartitionFrameDecodeActive()) {
                final int rowGroupLo = addressCache.getParquetRowGroupLo(frameIndex);
                final int rowGroupHi = addressCache.getParquetRowGroupHi(frameIndex);
                final boolean isExact = addressCache.isFrameRowCountExact(frameIndex);
                if (isExact && decodeHi < rowGroupHi) {
                    partitionFrameWindowContext.prepareWindowForward(
                            addressCache, frameIndex, decodedFrameBuffers.rowGroupBuffers, decodeHi
                    );
                } else if (isExact
                        && decodeLo > rowGroupLo
                        && decodeHi == rowGroupHi
                        && decodeHi == PartitionFrameState.getLogicalRowCount(
                        addressCache.getPartitionFrameState(frameIndex), rowGroupIndex)) {
                    partitionFrameWindowContext.prepareWindowTrailing(
                            addressCache, frameIndex, decodedFrameBuffers.rowGroupBuffers, decodeLo, decodeHi - decodeLo
                    );
                } else {
                    partitionFrameWindowContext.prepareWindow(addressCache, frameIndex, decodedFrameBuffers.rowGroupBuffers);
                }
                decodedFrameBuffers.decode(partitionFrameWindowContext.decoder(), decodeColumns, decodeLo, decodeHi, frameRowLo);
            } else {
                decodedFrameBuffers.decode(activeDecoder, decodeColumns, rowGroupIndex, decodeLo, decodeHi, frameRowLo);
            }
        } catch (Throwable th) {
            evictHalfInitialized(decodedFrameBuffers, th);
            releasePartitionFrameWindow();
            throw th;
        }
        decodedFrameBuffers.decodedFrameFormat = getDecodedFrameFormat(frameIndex, addressCache.getFrameFormat(frameIndex));
        decodedFrameBuffers.rowIdOffset = addressCache.getRowIdOffset(frameIndex);
        decodedFrameBuffers.isFullRowGroupWindow = decodeLo <= addressCache.getParquetRowGroupLo(frameIndex)
                && decodeHi >= addressCache.getParquetRowGroupHi(frameIndex);
        decodedFrameBuffers.isFullProjection = hasFullProjectionMap;
        accountDecode(decodedFrameBuffers);
    }

    private void evictAndClose(DecodedFrameBuffers buffers) {
        // A record may alias the buffer without pinning it, see acquireBuffer().
        bindGeneration++;
        cachedBytes -= buffers.retainedBytes;
        cachedNativeBytes -= buffers.retainedNativeBytes;
        if (buffers.frameIndex >= 0) {
            byFrameIndex.remove(buffers.frameIndex);
        }
        lruUnlink(buffers);
        buffers.close();
        if (freeDecodedFrameBufferShells.size() < SHELL_POOL_CAP) {
            freeDecodedFrameBufferShells.add(buffers);
        }
    }

    private void evictHalfInitialized(DecodedFrameBuffers buffers, Throwable failure) {
        classifyReadFailure(failure);
        // The buffer may be aliased by records bound before the failed decode;
        // bumping the generation fails their fast-path check so they rebind
        // instead of reading the freed memory.
        bindGeneration++;
        if (boundForRecordA == buffers) {
            boundForRecordA = null;
        }
        if (boundForRecordB == buffers) {
            boundForRecordB = null;
        }
        if (boundForFrameMemory == buffers) {
            boundForFrameMemory = null;
            frameMemory.clear();
        }
        evictAndClose(buffers);
    }

    private void evictRowFiltered(DecodedFrameBuffers b) {
        if (b.usageFlags == 0) {
            evictAndClose(b);
        } else if (b.frameIndex >= 0) {
            // Existing pins keep their selected rows. Later lookups must not see their NULL padding.
            bindGeneration++;
            byFrameIndex.remove(b.frameIndex);
            b.frameIndex = -1;
        }
    }

    private boolean evictRowFilteredBuffers() {
        boolean isEvicted = false;
        DecodedFrameBuffers b = lruHead;
        while (b != null) {
            final DecodedFrameBuffers next = b.next;
            if (b.isRowFiltered) {
                evictRowFiltered(b);
                isEvicted = true;
            }
            b = next;
        }
        return isEvicted;
    }

    /**
     * The cached buffer a full cache gives up first: the least recently used one, or the most recently decoded one
     * for a cyclic walk.
     */
    private DecodedFrameBuffers firstVictim() {
        return decodeHint == ParquetDecodeHint.CYCLIC ? lruTail : lruHead;
    }

    private DecodedFrameBuffers getBound(byte usageBit) {
        return switch (usageBit) {
            case RECORD_A_MASK -> boundForRecordA;
            case RECORD_B_MASK -> boundForRecordB;
            case FRAME_MEMORY_MASK -> boundForFrameMemory;
            default -> {
                assert false : "unknown usage bit";
                yield null;
            }
        };
    }

    // A custom (cold-delta) frame materializes into native buffers, so it presents as NATIVE to
    // records and cursors even though its storage format is PARQUET (or NATIVE with delta runs).
    private byte getDecodedFrameFormat(int frameIndex, byte storageFormat) {
        return addressCache.getPartitionFrameState(frameIndex) != 0 ? PartitionFormat.NATIVE : storageFormat;
    }

    private DirectLongList getNullColumnAddresses() {
        final int columnCount = addressCache.getColumnCount();
        if (nullColumnAddresses == null) {
            nullColumnAddresses = new DirectLongList(Math.max(columnCount, 16), MemoryTag.NATIVE_DEFAULT);
        }
        if (nullColumnAddresses.size() < columnCount) {
            nullColumnAddresses.setCapacity(columnCount);
            nullColumnAddresses.zero();
            nullColumnAddresses.setPos(columnCount);
        }
        return nullColumnAddresses;
    }

    // Zero-budget pools (per-worker parallel reduce slots, new PageFrameMemoryPool(0L)) never
    // cache, so they skip the per-decode byte sum: cachedBytes is unused for them.
    private boolean isAccountingEnabled() {
        return effectiveBudgetBytes != 0;
    }

    private boolean isOverBudget() {
        return cachedBytes > effectiveBudgetBytes
                // a budget of zero accounts no bytes, see isAccountingEnabled()
                || (isReleasingUnreadFrames && effectiveBudgetBytes == 0 && byFrameIndex.size() > 0)
                || cachedNativeBytes > maxNativeBytes
                || byFrameIndex.size() > maxCachedBuffers(decodeHint);
    }

    // Fast path for repeat visits: a native binding covers any window; a parquet
    // binding covers the request only when the buffer still belongs to the frame
    // and its decoded window spans the requested rows. An empty-window binding
    // (currentDecodedFrameBuffers == null) never covers a non-empty request.
    private boolean isFrameMemoryCovering(int frameIndex, int inFrameRowLo, int inFrameRowHi) {
        // A true native (or covered) frame is fully mapped and always covers. A custom (cold-delta)
        // frame also reports NATIVE but is served by a windowed decode buffer, so it must fall
        // through to the window-bounds check below instead of claiming blanket coverage (including
        // after an empty-window null binding where currentDecodedFrameBuffers is null).
        if (isFrameStable(frameIndex)) {
            return true;
        }
        final DecodedFrameBuffers buffers = frameMemory.currentDecodedFrameBuffers;
        if (buffers == null || buffers.frameIndex != frameIndex || buffers.isRowFiltered || buffers.trailingMaxRows > 0) {
            return false;
        }
        final int rowGroupLo = addressCache.getParquetRowGroupLo(frameIndex);
        final int rowGroupHi = addressCache.getParquetRowGroupHi(frameIndex);
        final int decodeLo = (int) Math.min(rowGroupHi, rowGroupLo + (long) inFrameRowLo);
        final int decodeHi = (int) Math.min(rowGroupHi, rowGroupLo + (long) inFrameRowHi);
        return buffers.decodedRowLo <= decodeLo && buffers.decodedRowHi >= decodeHi;
    }

    private boolean isBufferCoveringTrailingRows(DecodedFrameBuffers buffers, int rowGroupLo, int rowGroupHi, int maxRows) {
        if (buffers.isRowFiltered) {
            return false;
        }
        if (buffers.trailingMaxRows == maxRows) {
            return true;
        }
        return buffers.trailingMaxRows == 0 && buffers.decodedRowLo <= rowGroupLo && buffers.decodedRowHi >= rowGroupHi;
    }

    private boolean isFrameMemoryCoveringLeadingRows(int frameIndex, int maxRows) {
        assert !isFrameStable(frameIndex);
        final DecodedFrameBuffers buffers = frameMemory.currentDecodedFrameBuffers;
        if (buffers == null || buffers.trailingMaxRows > 0) {
            return false;
        }
        assert buffers.frameIndex == frameIndex && !buffers.isRowFiltered;
        final int rowGroupLo = addressCache.getParquetRowGroupLo(frameIndex);
        final int rowGroupHi = addressCache.getParquetRowGroupHi(frameIndex);
        assert buffers.decodedRowLo <= rowGroupLo;
        return buffers.rowCount >= maxRows || buffers.decodedRowHi >= rowGroupHi;
    }

    private boolean isFrameMemoryCoveringTrailingRows(int frameIndex, int maxRows) {
        assert !isFrameStable(frameIndex);
        final DecodedFrameBuffers buffers = frameMemory.currentDecodedFrameBuffers;
        if (buffers == null) {
            return false;
        }
        assert buffers.frameIndex == frameIndex;
        final int rowGroupLo = addressCache.getParquetRowGroupLo(frameIndex);
        final int rowGroupHi = addressCache.getParquetRowGroupHi(frameIndex);
        return isBufferCoveringTrailingRows(buffers, rowGroupLo, rowGroupHi, maxRows);
    }

    private boolean isFullWindowDecoded(int frameIndex, DecodedFrameBuffers buffers) {
        return addressCache == null
                || frameIndex < 0
                || frameIndex >= addressCache.getFrameCount()
                || (addressCache.getFrameFormat(frameIndex) != PartitionFormat.PARQUET && !usesCustomDecode(frameIndex))
                || (buffers.trailingMaxRows == 0
                && buffers.decodedRowLo <= addressCache.getParquetRowGroupLo(frameIndex)
                && buffers.decodedRowHi >= addressCache.getParquetRowGroupHi(frameIndex));
    }

    private boolean isPartitionFrameDecodeActive() {
        return partitionFrameWindowContext != null && partitionFrameWindowContext.isActive();
    }

    private boolean isRowFilterEligible(int frameIndex, long declaredRowCount) {
        return declaredRowCount * 2 < addressCache.getParquetRowGroupHi(frameIndex) - addressCache.getParquetRowGroupLo(frameIndex);
    }

    private void lruAppend(DecodedFrameBuffers b) {
        b.prev = lruTail;
        b.next = null;
        if (lruTail != null) {
            lruTail.next = b;
        } else {
            lruHead = b;
        }
        lruTail = b;
    }

    private void lruMoveToTail(DecodedFrameBuffers b) {
        if (b == lruTail) {
            return;
        }
        lruUnlink(b);
        lruAppend(b);
    }

    private void lruUnlink(DecodedFrameBuffers b) {
        if (b.prev != null) {
            b.prev.next = b.next;
        } else {
            lruHead = b.next;
        }
        if (b.next != null) {
            b.next.prev = b.prev;
        } else {
            lruTail = b.prev;
        }
        b.prev = null;
        b.next = null;
    }

    // Row-filtered buffers retain only the declared rows, so a declaration may need
    // more entries than the hint's cap before the byte budget binds; it never needs
    // more than the declared frame count.
    private int maxCachedBuffers(ParquetDecodeHint hint) {
        return Math.max(hint.maxCachedBuffers, recordAtSlices.size());
    }

    /**
     * Worker-side covered decode arm for the RECORD fast-path (row filters,
     * {@link PageFrameFilteredMemoryRecord} late materialization /
     * {@code recordAt}, negative-limit, {@code AbstractPageFrameRecordCursor}).
     * Mirrors {@link #patchCoveredFrameMemory} but binds a {@link Record} instead
     * of the flyweight: when {@code frameIndex} is a single-key covered frame,
     * decode its covered columns into this pool's per-frame {@link CoveringBuffers}
     * and point {@code record} at them.
     * <p>
     * The bind uses the SAME guard as the parquet record arm -- {@code boundPool ==
     * this} and {@code boundGeneration == bindGeneration} -- because a covered
     * record points at per-pool buffers that a bulk release recycles or a different
     * generation may own, exactly like parquet buffers and UNLIKE the query-stable
     * address-cache arrays a plain native record uses. Stamping the pool/generation
     * lets {@link #navigateTo(int, PageFrameMemoryRecord)} take the cheap
     * fast-return on a repeat visit while rejecting a stale binding, and ensures a
     * covered record never takes the frame-index-only NATIVE fast-return.
     * <p>
     * Returns {@code true} when the frame was handled as covered (the record is now
     * bound), {@code false} for a non-covered or multi-key frame (the caller falls
     * through to the normal native bind, keeping the eager flat addresses).
     */
    private boolean navigateCoveredRecord(int frameIndex, PageFrameMemoryRecord record) {
        // Fast-return: the record already points at THIS pool's live covered
        // buffers for this frame. The pool/generation guard distinguishes "still
        // ours and live" from "bound elsewhere or recycled", mirroring the parquet
        // record arm; a bulk release (releaseDecodedFrameBuffers) bumps bindGeneration so
        // a stale covered binding rebinds instead of reading recycled buffers.
        if (record.getFrameIndex() == frameIndex && record.getBoundPool() == this && record.getBoundGeneration() == bindGeneration) {
            // Only covered frames stamp boundPool == this; a non-covered native
            // record leaves boundPool null, so reaching here proves this frame is
            // the covered one the record is bound to.
            return true;
        }
        final CoveringBuffers buffers = decodeCoveredFrame(frameIndex);
        if (buffers == null) {
            return false;
        }
        record.init(
                frameIndex,
                PartitionFormat.NATIVE,
                addressCache.getRowIdOffset(frameIndex),
                buffers.getPageAddresses(),
                buffers.getAuxPageAddresses(),
                buffers.getPageSizes(),
                buffers.getAuxPageSizes(),
                0, // covered buffers are frame-specific, so they use a 0 column offset
                addressCache.getColumnCount(),
                false, // covered NATIVE frames have no parquet-style lazy type conversion
                null,
                null
        );
        record.setBoundPool(this, bindGeneration);
        return true;
    }

    private DecodedFrameBuffers nextVictim(DecodedFrameBuffers victim) {
        return decodeHint == ParquetDecodeHint.CYCLIC ? victim.prev : victim.next;
    }

    /**
     * Worker-side covered decode arm. When {@code frameIndex} is a covered frame
     * with a single resolved key, decode its covered columns from the posting
     * sidecar into this pool's per-worker {@link CoveringBuffers} and rebind
     * {@code frameMemory} to those buffers (a covered frame's whole row is
     * sidecar-decoded, so every column is rebound). This OVERRIDES the flat
     * addresses just rebound by the NATIVE arm, so the result is correct
     * regardless of what those addresses hold -- single-key covered frames are
     * produced metadata-only (those addresses are PLACEHOLDER zeroes), and this
     * is their SOLE decoder. No-op for non-covered frames.
     * <p>
     * Multi-key covered frames ({@code key == VALUE_NOT_FOUND}) interleave several
     * keys per row in a merge order a single detached cursor cannot reproduce, so
     * they are left on the eager flat addresses (still produced eagerly at frame
     * production -- see {@code fillMergedFrame}).
     */
    private void patchCoveredFrameMemory(int frameIndex) {
        final CoveringBuffers buffers = decodeCoveredFrame(frameIndex);
        if (buffers == null) {
            // Non-covered or multi-key frame: keep the eager flat addresses the
            // NATIVE arm bound.
            return;
        }
        frameMemory.currentDecodedFrameBuffers = null;
        frameMemory.pageAddresses = buffers.getPageAddresses();
        frameMemory.auxPageAddresses = buffers.getAuxPageAddresses();
        frameMemory.pageSizes = buffers.getPageSizes();
        frameMemory.auxPageSizes = buffers.getAuxPageSizes();
        frameMemory.columnOffset = 0;
    }

    private void prepareCountDecode(PageFrameAddressCache cache, int frameIndex) {
        activateDecoder(cache, frameIndex);
        hasFullProjectionMap = false;
        decodeColumns.reopen();
        decodeColumns.clear();
        partitionFrameWindowContext.updateProjection(
                decodeColumns,
                null,
                cache.getColumnMapping(),
                cache.getColumnTypes()
        );
    }

    private PageFrameAddressCache prepareCountScratchCache(@Transient PageFrame frame) {
        if (countScratchCache == null) {
            countScratchCache = new PageFrameAddressCache();
            try {
                countScratchCache.ofSchema(addressCache);
            } catch (Throwable th) {
                countScratchCache = Misc.free(countScratchCache);
                throw th;
            }
        } else {
            countScratchCache.clearFrames();
        }
        countScratchCache.add(0, frame);
        return countScratchCache;
    }

    private void prepareDecode(int frameIndex) {
        activateDecoder(frameIndex);
        if (hasFullProjectionMap) {
            return;
        }
        prepareDecodeProjection(frameIndex, null, false);
        hasFullProjectionMap = true;
    }

    private void prepareDecode(int frameIndex, IntHashSet columnIndexes, boolean isInclude) {
        activateDecoder(frameIndex);
        hasFullProjectionMap = false;
        prepareDecodeProjection(frameIndex, columnIndexes, isInclude);
    }

    private void prepareDecodeProjection(int frameIndex, @Nullable IntHashSet columnIndexes, boolean isInclude) {
        // A custom (cold-delta) frame addresses the base by stable column ID and materializes through the
        // partition frame decoder; a plain parquet frame goes through the file decoder and may carry a
        // lazy ALTER COLUMN TYPE conversion. The two never mix in one frame.
        final boolean customFrame = addressCache.getPartitionFrameState(frameIndex) != 0;

        decodeColumns.reopen();
        decodeColumns.clear();
        decodeColumnToSlot.clear();

        final ColumnMapping columnMapping = addressCache.getColumnMapping();
        final int queryColumnCount = columnMapping.getColumnCount();
        queryToSlot.setPos(queryColumnCount);
        for (int q = 0; q < queryColumnCount; q++) {
            queryToSlot.setQuick(q, -1);
        }
        // Always start conversion scratch metadata from a clean slate; DecodedFrameBuffers
        // owns the per-frame snapshot across passes, and remapRemainingColumns() merges newly
        // resolved remaining-column casts into the frame's existing snapshot without clobbering
        // filter-column casts captured on the first pass.
        sourceColumnTypes.setAll(queryColumnCount, -1);
        hasTypeCasts = false;
        final IntHashSet projection = addressCache.getFrameFormat(frameIndex) == PartitionFormat.PARQUET
                ? this.projection
                : null;
        for (int i = 0; i < queryColumnCount; i++) {
            if ((columnIndexes != null && columnIndexes.contains(i) != isInclude)
                    || (projection != null && !projection.contains(i))) {
                continue;
            }
            if (customFrame) {
                resolveCustomFrameColumn(i, columnMapping);
            } else {
                resolveParquetColumn(i, columnMapping, activeDecoder);
            }
        }
        assert decodeColumns.size() % 2 == 0 : "decodeColumns must hold [decoderColumn, columnType] pairs";
        if (customFrame && (columnIndexes == null || isInclude)) {
            partitionFrameWindowContext.updateProjection(
                    decodeColumns,
                    columnIndexes,
                    columnMapping,
                    addressCache.getColumnTypes()
            );
        }
    }

    /**
     * Frees every per-frame covered decode buffer. Called only at query
     * boundaries ({@link #of}, {@link #clear}, {@link #close}); see
     * {@link #coveringByFrame} for why covered buffers are query-lifetime rather
     * than per-frame.
     */
    private void releaseCoveringBuffers() {
        if (coveringByFrame.size() == 0) {
            return;
        }
        final int[] keys = coveringByFrame.getKeys();
        final int noEntry = coveringByFrame.getNoEntryKey();
        for (int i = 0, n = keys.length; i < n; i++) {
            if (keys[i] != noEntry) {
                final CoveringBuffers b = coveringByFrame.get(keys[i]);
                if (b != null) {
                    b.close();
                }
            }
        }
        coveringByFrame.clear();
        // Every CoveringBuffers.close() above subtracted its own allocation, so the
        // running total must net to zero; reset defensively in case a buffer was added
        // to the map but never decoded (no allocation, no subtraction).
        assert coveredCachedBytes == 0 : "covered byte accounting leaked: " + coveredCachedBytes;
        coveredCachedBytes = 0;
    }

    private void resolveCustomFrameColumn(int i, ColumnMapping columnMapping) {
        // Custom (cold-delta) frames use the original writer index as a stable column ID and decode to the
        // current column type: a delta-active partition freezes its physical type and rejects
        // ALTER COLUMN TYPE, so no lazy source->target conversion is pending here.
        final int decoderColumn = columnMapping.getOriginalWriterIndex(i);
        if (decoderColumn < 0) {
            return;
        }
        final int columnType = addressCache.getColumnTypes().getQuick(i);
        queryToSlot.setQuick(i, addDecodeSlotIfAbsent(decoderColumn, columnType));
    }

    private void resolveParquetColumn(int i, ColumnMapping columnMapping, ParquetDecoder parquetMetadata) {
        final int columnWriterIndex = columnMapping.getWriterIndex(i);
        int parquetIdx = columnIdToParquetIdx.get(columnWriterIndex);

        if (parquetIdx < 0) {
            // Direct writer index lookup failed. The column may have been type-converted
            // (ALTER COLUMN TYPE), so the parquet file stores it under the original writer index.
            final int origWriterIndex = columnMapping.getOriginalWriterIndex(i);
            if (origWriterIndex >= 0 && origWriterIndex != columnWriterIndex) {
                parquetIdx = columnIdToParquetIdx.get(origWriterIndex);
            }
            if (parquetIdx >= 0) {
                int targetType = addressCache.getColumnTypes().getQuick(i);
                final int sourceType = parquetMetadata.getColumnType(parquetIdx);
                final int sourceTag = ColumnType.tagOf(sourceType);
                final int targetTag = ColumnType.tagOf(targetType);
                if (ColumnType.isSymbol(targetTag) && !ColumnType.isSymbol(sourceTag)) {
                    // Non-symbol -> symbol: the pre-pass in ConvertOperatorImpl should have
                    // converted this parquet partition to native. If we get here, it's a bug.
                    throw CairoException.critical(0)
                            .put("unexpected non-symbol->symbol in parquet, column=").put(i)
                            .put(", sourceType=").put(ColumnType.nameOf(sourceTag))
                            .put(", targetType=").put(ColumnType.nameOf(targetTag));
                }
                if (sourceTag == targetTag) {
                    // Same type, just a writer index mismatch after ALTER COLUMN TYPE.
                    // No conversion needed, decode normally.
                    if (ColumnType.tagOf(targetType) == ColumnType.VARCHAR) {
                        targetType = ColumnType.VARCHAR_SLICE;
                    }
                    queryToSlot.setQuick(i, addDecodeSlotIfAbsent(parquetIdx, targetType));
                    return;
                }

                if (ColumnType.isSymbol(sourceTag) && !ColumnType.isSymbol(targetTag)) {
                    // Symbol -> non-symbol: decode as VARCHAR_SLICE, Java converts lazily.
                    // For Symbol->VARCHAR, the fallthrough below handles it (VARCHAR_SLICE is native format).
                    if (targetTag != ColumnType.VARCHAR && targetTag != ColumnType.STRING) {
                        queryToSlot.setQuick(i, addDecodeSlotIfAbsent(parquetIdx, ColumnType.VARCHAR_SLICE));
                        // Negative VARCHAR tag signals var->fixed/var->string conversion.
                        // Same target-type metadata layout as the var->fixed branch
                        // below; the Symbol-as-VARCHAR_SLICE rows are converted by
                        // the same lazy converters in PageFrameMemoryRecord.
                        int encoded = ColumnType.VARCHAR;
                        if (ColumnType.isDecimal(targetType)) {
                            encoded |= (ColumnType.getDecimalPrecision(targetType) << 8)
                                    | (ColumnType.getDecimalScale(targetType) << 16);
                        } else if (ColumnType.isTimestampNano(targetType)) {
                            encoded |= (1 << 24);
                        }
                        sourceColumnTypes.setQuick(i, -encoded);
                        hasTypeCasts = true;
                        return;
                    }
                    // Symbol->VARCHAR falls through to the bottom of this method.
                }

                if (!ColumnType.isVarSize(sourceTag) && !ColumnType.isSymbol(sourceTag)
                        && (targetTag == ColumnType.VARCHAR || targetTag == ColumnType.STRING)) {
                    // Fixed -> var-size: decode as source fixed type.
                    // Java does lazy per-row conversion in PageFrameMemoryRecord.
                    queryToSlot.setQuick(i, addDecodeSlotIfAbsent(parquetIdx, sourceType));
                    sourceColumnTypes.setQuick(i, sourceType);
                    hasTypeCasts = true;
                    return;
                }

                if (ColumnType.isVarSize(sourceTag) && !ColumnType.isVarSize(targetTag)
                        && !ColumnType.isSymbol(targetTag)) {
                    // Var -> fixed-size: decode as source var type.
                    // Java does lazy per-row conversion in PageFrameMemoryRecord.
                    int decodeType = (sourceTag == ColumnType.VARCHAR)
                            ? ColumnType.VARCHAR_SLICE : sourceType;
                    queryToSlot.setQuick(i, addDecodeSlotIfAbsent(parquetIdx, decodeType));
                    // Negative value signals var->fixed direction.
                    // -1 remains the "no conversion" sentinel.
                    // Bit layout of the encoded value (target-specific metadata
                    // in the upper bits - only one target family fills 8-23 at a time):
                    //   bits 0-7:   source tag (STRING or VARCHAR)
                    //   bits 8-15:  target decimal precision (decimal targets)
                    //   bits 16-23: target decimal scale (decimal targets)
                    //   bit  24:    target timestamp precision (0 = micros, 1 = nanos)
                    int encoded = ColumnType.tagOf(sourceType);
                    if (ColumnType.isDecimal(targetType)) {
                        encoded |= (ColumnType.getDecimalPrecision(targetType) << 8)
                                | (ColumnType.getDecimalScale(targetType) << 16);
                    } else if (ColumnType.isTimestampNano(targetType)) {
                        encoded |= (1 << 24);
                    }
                    sourceColumnTypes.setQuick(i, -encoded);
                    hasTypeCasts = true;
                    return;
                }

                // Fixed -> fixed type conversion: tell Rust to decode as target type.
                if (targetTag == ColumnType.VARCHAR) {
                    targetType = ColumnType.VARCHAR_SLICE;
                }
                queryToSlot.setQuick(i, addDecodeSlotIfAbsent(parquetIdx, targetType));
                return;
            }
        }

        if (parquetIdx >= 0) {
            int columnType = addressCache.getColumnTypes().getQuick(i);
            if (ColumnType.tagOf(columnType) == ColumnType.VARCHAR) {
                columnType = ColumnType.VARCHAR_SLICE;
            }
            queryToSlot.setQuick(i, addDecodeSlotIfAbsent(parquetIdx, columnType));
        }
        // Column missing from parquet (ADD COLUMN): stays at address 0 (NULL).
        // Repeated parquet column: decode once; remapColumns() fans the
        // buffer out to every query column that shares the parquet column.
    }

    private void freeSortedTieGroup() {
        sortedTieGroup.close();
        sortedTieGroupOwner = null;
        sortedTieGroupLo = -1;
        sortedTieGroupHi = -1;
    }

    private void releaseSortedTieGroupForFrame(DecodedFrameBuffers owner) {
        if (sortedTieGroupOwner == owner) {
            sortedTieGroupOwner = null;
            sortedTieGroupLo = -1;
            sortedTieGroupHi = -1;
            if (sortedTieGroup.getCapacity() > SORTED_TIE_GROUP_RETAIN_LONGS) {
                sortedTieGroup.clear();
                sortedTieGroup.setCapacity(SORTED_TIE_GROUP_RETAIN_LONGS);
            }
        }
    }

    private void setBound(byte usageBit, DecodedFrameBuffers b) {
        switch (usageBit) {
            case RECORD_A_MASK -> boundForRecordA = b;
            case RECORD_B_MASK -> boundForRecordB = b;
            case FRAME_MEMORY_MASK -> {
                if (boundForFrameMemory != null && boundForFrameMemory != b) {
                    boundForFrameMemory.scannedTieGroupLo = -1;
                    releaseSortedTieGroupForFrame(boundForFrameMemory);
                }
                boundForFrameMemory = b;
            }
            default -> {
                assert false : "unknown usage bit";
            }
        }
    }

    private boolean shouldDecodeRowFiltered(int frameIndex, long slice) {
        if (slice == -1) {
            return false;
        }
        // Row IDs over an inexact frame address its dense decoded output, not input rows,
        // so a row filter expressed in input positions cannot select them: decode in full.
        if (!addressCache.isFrameRowCountExact(frameIndex)) {
            return false;
        }
        return isRowFilterEligible(frameIndex, Numbers.decodeHighInt(slice) - Numbers.decodeLowInt(slice));
    }

    private void trimToBudget() {
        DecodedFrameBuffers b = firstVictim();
        while (b != null && isOverBudget()) {
            final DecodedFrameBuffers next = nextVictim(b);
            if (b.usageFlags == 0) {
                evictAndClose(b);
            }
            b = next;
        }
    }

    @Nullable
    private DecodedFrameBuffers tryHit(int frameIndex, byte usageBit) {
        final DecodedFrameBuffers previousBound = getBound(usageBit);
        if (previousBound != null && previousBound.frameIndex == frameIndex) {
            if (decodeHint == ParquetDecodeHint.SCATTERED) {
                lruMoveToTail(previousBound);
            }
            return previousBound;
        }
        final DecodedFrameBuffers hit = byFrameIndex.get(frameIndex);
        if (hit == null) {
            unbind(usageBit);
            return null;
        }
        unbind(usageBit);
        hit.usageFlags |= usageBit;
        setBound(usageBit, hit);
        if (decodeHint == ParquetDecodeHint.SCATTERED) {
            lruMoveToTail(hit);
        }
        return hit;
    }

    private static long validateInexactRowCount(int frameIndex, int requestedRows, long reported) {
        if (reported < 0) {
            throw CairoException.critical(0)
                    .put("decoder did not report a row count for an inexact frame [frameIndex=").put(frameIndex)
                    .put(']');
        }
        if (reported > requestedRows) {
            throw CairoException.critical(0)
                    .put("decoder produced more rows than the frame declares [frameIndex=").put(frameIndex)
                    .put(", requested=").put(requestedRows)
                    .put(", decoded=").put(reported)
                    .put(']');
        }
        return reported;
    }

    private static int validateLeadingInputRowCount(int frameIndex, int requestedRows, int maxRows, long reported, long reportedInput) {
        if (reportedInput < 0) {
            return requestedRows;
        }
        if (reportedInput < reported || reportedInput > requestedRows) {
            throw CairoException.critical(0)
                    .put("decoder consumed input row count is out of bounds [frameIndex=").put(frameIndex)
                    .put(", requested=").put(requestedRows)
                    .put(", decoded=").put(reported)
                    .put(", consumedInput=").put(reportedInput)
                    .put(']');
        }
        if (reported < maxRows && reportedInput < requestedRows) {
            throw CairoException.critical(0)
                    .put("decoder stopped before reaching requested output rows or frame end [frameIndex=").put(frameIndex)
                    .put(", requested=").put(requestedRows)
                    .put(", maxRows=").put(maxRows)
                    .put(", decoded=").put(reported)
                    .put(", consumedInput=").put(reportedInput)
                    .put(']');
        }
        return (int) reportedInput;
    }

    private void unbind(byte usageBit) {
        final DecodedFrameBuffers bound = getBound(usageBit);
        if (bound != null) {
            bound.usageFlags &= (byte) ~usageBit;
            setBound(usageBit, null);
            // An unmapped entry serves no later lookup. The trim after the last decode could leave this one over the
            // budget while it was pinned.
            if (bound.usageFlags == 0 && (bound.frameIndex < 0 || isReleasingUnreadFrames && isOverBudget())) {
                evictAndClose(bound);
            }
        }
    }

    boolean isFrameStable(int frameIndex) {
        return addressCache.getFrameFormat(frameIndex) == PartitionFormat.NATIVE
                && !usesCustomDecode(frameIndex);
    }

    /**
     * Per-worker decoded buffers for a single covered (posting-index sidecar)
     * frame. It owns native column buffers and the four published address/size
     * lists that the navigateTo covered arm rebinds the frame memory to. There is
     * one instance PER FRAME (keyed in {@link #coveringByFrame}), retained for the
     * whole query, because a covered frame reports NATIVE and so a record read of
     * a covered VARCHAR/STRING is stable: zero-copy first()/last() aggregates
     * store the raw buffer pointer for the merge phase, so the buffer must not be
     * reused for another frame or freed mid-query. The eager production path has
     * the same lifetime (fresh per-frame buffers, freed at cursor close).
     * <p>
     * {@link #decode} opens a DETACHED covering cursor that this worker owns
     * outright (see {@code PostingIndexFwdReader#getDetachedCursor}), drains it
     * fully into the native buffers, and closes it within the call -- so the
     * cursor never outlives a single decode and the buffers, once filled, no
     * longer depend on the reader's mmaps. Concurrent same-reader safety during
     * the drain comes from the reader being frozen (reload is a no-op) and warm
     * (no gen-load mutates shared state); the covering pipeline establishes both
     * before any worker decodes. {@link #decode} is idempotent: a repeat navigate
     * to the already-decoded frame reuses the live buffers untouched.
     */
    private class CoveringBuffers implements QuietCloseable, CoveredColumnDecoder.VarDataSink {
        private final DirectLongList auxPageAddresses;
        private final DirectLongList auxPageSizes;
        private final DirectLongList pageAddresses;
        private final DirectLongList pageSizes;
        // Per query column primary native buffer: the fixed-width data vector, or
        // the aux (offsets/headers) vector for a var-size column. The symbol-key
        // column shares symAddr instead. 0 when unallocated. Lazily sized to the
        // query's column count on first decode.
        private long[] colAddr;
        private long[] colCap;
        // Per query column size (bytes) for fixed-width columns; type tag; full
        // type; and the sidecar include index (>= 0 covered, -1 symbol key).
        // Query-constant, built once with the column buffers.
        private int[] columnSizeBytes;
        private int[] columnTypeTags;
        private int[] columnTypes;
        // Per query column: true iff served by the covered-decode arm (a covered INCLUDE
        // or the synthesized symbol key). False for a non-covered column introduced by a
        // null-pad / projection wrapper over the covered frame — published as a NULL column.
        private boolean[] coveredColumn;
        private int[] coveredIncludeIdx;
        private int frameIndex = -1;
        // Synthesized symbol-key column (broadcast int), shared by every DIRECT
        // (indexed key) column of the covered frame. 0 when unallocated.
        private long symAddr;
        private int symCap;
        // Per query column var-size data vector (VARCHAR/STRING/BINARY/ARRAY). 0
        // for fixed-width columns and the symbol key.
        private long[] varDataAddr;
        private int[] varDataCap;
        private int[] varDataPos;

        CoveringBuffers() {
            DirectLongList auxPageAddresses = null;
            DirectLongList auxPageSizes = null;
            DirectLongList pageAddresses = null;
            DirectLongList pageSizes = null;
            try {
                auxPageAddresses = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT);
                auxPageSizes = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT);
                pageAddresses = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT);
                pageSizes = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT);
            } catch (Throwable th) {
                Misc.free(auxPageAddresses);
                Misc.free(auxPageSizes);
                Misc.free(pageAddresses);
                Misc.free(pageSizes);
                throw th;
            }
            this.auxPageAddresses = auxPageAddresses;
            this.auxPageSizes = auxPageSizes;
            this.pageAddresses = pageAddresses;
            this.pageSizes = pageSizes;
        }

        @Override
        public void advance(int q, int written) {
            varDataPos[q] += written;
        }

        @Override
        public void close() {
            freeColumnBuffers();
            Misc.free(pageAddresses);
            Misc.free(pageSizes);
            Misc.free(auxPageAddresses);
            Misc.free(auxPageSizes);
        }

        @Override
        public long ensureCapacity(int q, int needed) {
            // Cumulative var-data position is int-addressed; compute the grow target in
            // long and guard against int overflow so a column whose accumulated var-data
            // approaches 2GB fails loud rather than wrapping the cap negative and reallocs
            // an under-sized buffer that the next write overruns.
            final long required = (long) varDataPos[q] + needed;
            if (required > varDataCap[q]) {
                final long newCapLong = Math.max(Math.max((long) varDataCap[q] * 2, required), 32);
                if (newCapLong > Integer.MAX_VALUE) {
                    throw CairoException.nonCritical()
                            .put("covered var-data column too large [bytes=").put(newCapLong).put(']');
                }
                final int newCap = (int) newCapLong;
                // Charge the per-query tracker at alloc so covered decode is capped by
                // the query memory limit (a breach throws here); the matching release
                // is deferred to MemoryTracker.reconcileCovered() at tracker teardown,
                // NOT to the global-only free below. See growNative().
                varDataAddr[q] = Unsafe.realloc(varDataAddr[q], varDataCap[q], newCap, MemoryTag.NATIVE_INDEX_READER, memoryTracker);
                final long delta = (long) newCap - varDataCap[q];
                coveredCachedBytes += delta;
                if (memoryTracker != null) {
                    memoryTracker.addCoveredBytes(delta);
                }
                varDataCap[q] = newCap;
            }
            return varDataAddr[q];
        }

        @Override
        public long position(int q) {
            return varDataPos[q];
        }

        // Allocate / grow the per-column native buffers to hold rowCount rows, and
        // (re)resolve the per-column type / include metadata from the address cache.
        // colAddr[q] is the fixed-width data vector (rowCount * sizeOf) or the
        // var-size aux vector; var-size columns additionally get an initial data
        // vector grown on demand via ensureCapacity. STRING/BINARY aux carries a
        // trailing sentinel offset, so it is sized rowCount + 1.
        private void ensureColumnBuffers(int frameIndex, int rowCount) {
            final int queryColCount = queryColCount();
            if (colAddr == null) {
                colAddr = new long[queryColCount];
                colCap = new long[queryColCount];
                varDataAddr = new long[queryColCount];
                varDataCap = new int[queryColCount];
                varDataPos = new int[queryColCount];
                columnTypes = new int[queryColCount];
                columnTypeTags = new int[queryColCount];
                columnSizeBytes = new int[queryColCount];
                coveredIncludeIdx = new int[queryColCount];
                coveredColumn = new boolean[queryColCount];
                final IntList types = addressCache.getColumnTypes();
                for (int q = 0; q < queryColCount; q++) {
                    final int type = types.getQuick(q);
                    columnTypes[q] = type;
                    columnTypeTags[q] = ColumnType.tagOf(type);
                    columnSizeBytes[q] = ColumnType.sizeOf(type);
                }
            }
            // The covered include mapping is query-constant across a query's covered
            // frames, but resolve it per decode so the slot stays correct even if a
            // pool is reused across address caches.
            for (int q = 0; q < queryColCount; q++) {
                coveredIncludeIdx[q] = addressCache.getCoveredIncludeIndex(frameIndex, q);
                coveredColumn[q] = addressCache.isColumnCovered(frameIndex, q);
            }
            // Guard against a theoretical int overflow in initDataCap = rowCount * 32
            // (var-size initial data cap). In practice a covered frame is bounded by
            // the table's page-frame row cap (order of thousands). Throw (not assert) so
            // a pathological rowCount fails loud even with -ea off, matching the >2GB
            // var-data guards below rather than silently truncating the int cap.
            if ((long) rowCount * 32 > Integer.MAX_VALUE) {
                throw CairoException.critical(0).put("covered frame too large for int varDataCap init [rows=").put(rowCount).put(']');
            }
            for (int q = 0; q < queryColCount; q++) {
                varDataPos[q] = 0;
                if (!coveredColumn[q] || coveredIncludeIdx[q] < 0) {
                    // Non-covered column (published as NULL) or the symbol key column
                    // (broadcast via symAddr) — neither needs a per-column decode buffer.
                    continue;
                }
                final long auxBytes;
                final int initDataCap;
                switch (columnTypeTags[q]) {
                    case ColumnType.VARCHAR -> {
                        auxBytes = (long) rowCount * VarcharTypeDriver.VARCHAR_AUX_WIDTH_BYTES;
                        initDataCap = rowCount * 32;
                    }
                    case ColumnType.STRING, ColumnType.BINARY -> {
                        auxBytes = (long) (rowCount + 1) * Long.BYTES;
                        initDataCap = rowCount * 32;
                    }
                    case ColumnType.ARRAY -> {
                        auxBytes = (long) rowCount * ArrayTypeDriver.ARRAY_AUX_WIDTH_BYTES;
                        initDataCap = rowCount * 32;
                    }
                    default -> {
                        auxBytes = (long) rowCount * columnSizeBytes[q];
                        initDataCap = 0;
                    }
                }
                if (colCap[q] < auxBytes) {
                    colAddr[q] = growNative(colAddr[q], colCap[q], auxBytes);
                    colCap[q] = auxBytes;
                }
                if (initDataCap > 0 && varDataCap[q] < initDataCap) {
                    varDataAddr[q] = growNative(varDataAddr[q], varDataCap[q], initDataCap);
                    varDataCap[q] = initDataCap;
                }
            }
            final long symBytes = (long) rowCount * Integer.BYTES;
            if (symCap < symBytes) {
                // Only ever grow: symCap must stay the true allocation size so the
                // matching Unsafe.free() in freeColumnBuffers() accounts the right
                // number of bytes (a smaller frame must not shrink it).
                // Guard the int symCap cast below: symBytes = rowCount * 4 cannot
                // exceed int range for any page-frame-bounded rowCount, but never
                // say never — throw (not assert) so a pathological rowCount fails loud
                // even with -ea off rather than letting the cast truncate symCap and
                // under-account the matching Unsafe.free().
                if (symBytes > Integer.MAX_VALUE) {
                    throw CairoException.critical(0).put("covered frame too large for int symCap [rows=").put(rowCount).put(']');
                }
                symAddr = growNative(symAddr, symCap, symBytes);
                symCap = (int) symBytes;
            }
        }

        private void ensureListCapacity(DirectLongList list, int size) {
            list.setCapacity(size);
            list.zero();
            list.setPos(size);
        }

        private void freeColumnBuffers() {
            if (colAddr != null) {
                for (int q = 0, n = colAddr.length; q < n; q++) {
                    if (colAddr[q] != 0) {
                        Unsafe.free(colAddr[q], colCap[q], MemoryTag.NATIVE_INDEX_READER);
                        coveredCachedBytes -= colCap[q];
                        colAddr[q] = 0;
                        colCap[q] = 0;
                    }
                    if (varDataAddr[q] != 0) {
                        Unsafe.free(varDataAddr[q], varDataCap[q], MemoryTag.NATIVE_INDEX_READER);
                        coveredCachedBytes -= varDataCap[q];
                        varDataAddr[q] = 0;
                        varDataCap[q] = 0;
                    }
                }
            }
            if (symAddr != 0) {
                Unsafe.free(symAddr, symCap, MemoryTag.NATIVE_INDEX_READER);
                coveredCachedBytes -= symCap;
                symAddr = 0;
                symCap = 0;
            }
        }

        // Grow a native buffer to newBytes when it is too small, preserving no
        // content (each decode rewrites every row). Reuses the existing allocation
        // when it already covers newBytes so a steady-state frame size never
        // reallocs. oldBytes == 0 means unallocated.
        //
        // Allocation charges the per-query MemoryTracker (enforcing the query memory
        // limit; a breach throws), but the matching free in freeColumnBuffers() is
        // global-only. That asymmetry is deliberate: covered buffers outlive the
        // owning query's tracker (freed lazily by the NEXT query's clear()/of() on
        // the shared reduce-task pool), so decrementing the tracker at free would
        // target a recycled block. MemoryTracker.reconcileCovered() instead releases
        // the charge from used at tracker teardown; addCoveredBytes() feeds it.
        private long growNative(long addr, long oldBytes, long newBytes) {
            if (newBytes <= 0) {
                return addr;
            }
            if (addr != 0 && oldBytes >= newBytes) {
                return addr;
            }
            final long result = Unsafe.realloc(addr, oldBytes, newBytes, MemoryTag.NATIVE_INDEX_READER, memoryTracker);
            final long delta = newBytes - oldBytes;
            coveredCachedBytes += delta;
            if (memoryTracker != null) {
                memoryTracker.addCoveredBytes(delta);
            }
            return result;
        }

        // Fan the decoded native buffers out to the four published per-column
        // address/size lists, exactly mirroring CoveringPageFrameCursor#finalizeFrame
        // so a downstream native reader sees the same layout the eager production
        // path produces. Covered var-size columns publish aux+data (with the
        // STRING/BINARY trailing sentinel offset); covered fixed-width columns
        // publish data only; the symbol key column publishes the broadcast ints.
        private void publishAddresses(int count) {
            final int queryColCount = queryColCount();
            ensureListCapacity(pageAddresses, queryColCount);
            ensureListCapacity(pageSizes, queryColCount);
            ensureListCapacity(auxPageAddresses, queryColCount);
            ensureListCapacity(auxPageSizes, queryColCount);
            for (int q = 0; q < queryColCount; q++) {
                final int includeIdx = coveredIncludeIdx[q];
                if (!coveredColumn[q]) {
                    // Non-covered column in a covered frame (e.g. a null-pad synthetic added by
                    // a wrapper above the covering frame). The covered-decode arm owns only the
                    // covered includes and the symbol key; a non-covered column has no decoded
                    // data, so publish it as a NULL column (address 0) — matching how the address
                    // cache already stores such a column — rather than mis-binding it to the
                    // 4-byte symbol-key buffer (which would read the key int and, for a wider
                    // type, run past it). Today the only such columns are null-pad synthetics.
                    pageAddresses.set(q, 0);
                    pageSizes.set(q, 0);
                    auxPageAddresses.set(q, 0);
                    auxPageSizes.set(q, 0);
                    continue;
                }
                if (includeIdx < 0) {
                    // Indexed symbol key column (covered: synthesized broadcast).
                    pageAddresses.set(q, symAddr);
                    pageSizes.set(q, (long) count * Integer.BYTES);
                    auxPageAddresses.set(q, 0);
                    auxPageSizes.set(q, 0);
                    continue;
                }
                switch (columnTypeTags[q]) {
                    case ColumnType.VARCHAR -> {
                        auxPageAddresses.set(q, colAddr[q]);
                        auxPageSizes.set(q, (long) count * VarcharTypeDriver.VARCHAR_AUX_WIDTH_BYTES);
                        pageAddresses.set(q, varDataAddr[q]);
                        pageSizes.set(q, varDataPos[q]);
                    }
                    case ColumnType.STRING, ColumnType.BINARY -> {
                        // Trailing sentinel offset at slot [count]. Guard colAddr[q] != 0:
                        // covered frames currently always have rowCount >= 1 so the buffer
                        // is always allocated, but the check makes this robust against a
                        // hypothetical zero-row covered frame (which would leave colAddr[q] == 0).
                        if (colAddr[q] != 0) {
                            Unsafe.putLong(colAddr[q] + (long) count * Long.BYTES, varDataPos[q]);
                        }
                        auxPageAddresses.set(q, colAddr[q]);
                        auxPageSizes.set(q, (long) (count + 1) * Long.BYTES);
                        pageAddresses.set(q, varDataAddr[q]);
                        pageSizes.set(q, varDataPos[q]);
                    }
                    case ColumnType.ARRAY -> {
                        auxPageAddresses.set(q, colAddr[q]);
                        auxPageSizes.set(q, (long) count * ArrayTypeDriver.ARRAY_AUX_WIDTH_BYTES);
                        pageAddresses.set(q, varDataAddr[q]);
                        pageSizes.set(q, varDataPos[q]);
                    }
                    default -> {
                        pageAddresses.set(q, colAddr[q]);
                        pageSizes.set(q, (long) count * columnSizeBytes[q]);
                        auxPageAddresses.set(q, 0);
                        auxPageSizes.set(q, 0);
                    }
                }
            }
        }

        private int queryColCount() {
            return addressCache.getColumnCount();
        }

        /**
         * Decode the covered columns of {@code frameIndex} (resolved single key
         * {@code key} over base range {@code [rowLo, rowHi)}) into native buffers
         * and publish their addresses. Idempotent per frame: a repeat call for the
         * already-decoded frame is a no-op. Returns after the detached cursor has
         * been fully drained and closed.
         */
        void decode(int frameIndex, IndexReader reader, int key, long rowLo, long rowHi, int[] includeIndices, int rowCount) {
            if (this.frameIndex == frameIndex) {
                return;
            }
            ensureColumnBuffers(frameIndex, rowCount);
            // Open a detached cursor this worker owns; drain it fully, then close
            // it so it never outlives the decode. rowHi is exclusive at the frame
            // API; the index cursor's maxValue is inclusive, hence rowHi - 1.
            final RowCursor rowCursor = reader.getDetachedCursor(TableUtils.toIndexKey(key), rowLo, rowHi - 1, includeIndices);
            try {
                int count = 0;
                if (rowCursor instanceof CoveringRowCursor crc) {
                    while (crc.hasNext()) {
                        crc.next();
                        // The frame's declared size caps the cursor; the buffers are
                        // sized for exactly rowCount rows. Defensive guard only.
                        assert count < rowCount : "covered cursor yielded more rows than the frame's declared size";
                        if (count >= rowCount) {
                            break;
                        }
                        CoveredColumnDecoder.writeCoveredRow(
                                colAddr, this, count, crc, queryColCount(), coveredIncludeIdx, columnTypeTags, columnTypes);
                        count++;
                    }
                }
                // The detached re-scan must reproduce production's chunk row-for-row:
                // downstream aggregation reads exactly getFrameSize() (== rowCount) values
                // from these buffers regardless of how many the cursor yielded, so an
                // under-fill would read the uninitialized buffer tail. The loop above caps
                // over-fill, so count <= rowCount here; a short count is an invariant break
                // (frozen-reader or reseal corruption). Fail loud as a hard error — NOT just
                // an -ea assert — so a release build rejects the query instead of silently
                // aggregating uninitialized memory.
                if (count != rowCount) {
                    throw CairoException.critical(0)
                            .put("covered re-decode row count mismatch: decoded ").put(count)
                            .put(" of ").put(rowCount).put(" [frameIndex=").put(frameIndex).put(']');
                }
                // Single resolved key per covered frame: broadcast it across the
                // synthesized symbol column.
                CoveredColumnDecoder.fillSymbolKey(symAddr, key, count);
                publishAddresses(count);
                this.frameIndex = frameIndex;
            } finally {
                Misc.free(rowCursor);
            }
        }

        DirectLongList getAuxPageAddresses() {
            return auxPageAddresses;
        }

        DirectLongList getAuxPageSizes() {
            return auxPageSizes;
        }

        DirectLongList getPageAddresses() {
            return pageAddresses;
        }

        DirectLongList getPageSizes() {
            return pageSizes;
        }
    }

    private class DecodedFrameBuffers implements IndexReader.SourceRowResolver, QuietCloseable {
        private final DirectLongList auxPageAddresses;
        private final DirectLongList auxPageSizes;
        // Per query column, PageFrameMemory.COLUMN_TOP_ROWS_STRIDE longs: the address and count of
        // the column-top runs of its decode slot and the frame row of their buffer row 0. Lets a
        // lazy fixed->var conversion surface NULL for column-top rows (decoded as an in-band 0).
        private final DirectLongList columnTopRows;
        private final DirectLongList decodeResources;
        private final DirectLongList pageAddresses;
        private final DirectLongList pageSizes;
        private final RowGroupBuffers rowGroupBuffers;
        private long decodedBytes;
        private @Nullable BitSet decodedColumnsExtra;
        private long decodedColumnsMask;
        private byte decodedFrameFormat = -1;
        // decoded window bounds (row group coordinates); a cached buffer serves a
        // request only when its window covers the requested [lo, hi)
        private int decodedRowHi = -1;
        private int decodedRowLo = -1;
        private int frameIndex = -1;
        private boolean hasTypeCasts;
        private @Nullable IoParquetFile.SyncRowGroupExtents ioExtents;
        private @Nullable IoParquetFile.SyncRowGroupExtents ioRemainingExtents;
        private boolean isFullProjection;
        private boolean isFullRowGroupWindow;
        private boolean isRowFiltered;
        private DecodedFrameBuffers next;
        private DecodedFrameBuffers prev;
        // Releaser that owns the leases retained in decodeResources: the pool's parquet decoder for
        // a parquet frame, or the partition frame decoder for a custom (cold-delta) frame.
        private DecodeResourceReleaser resourceReleaser;
        // Peak decodedBytes since the native buffers were last freed. In-place
        // reuse keeps the Rust Vec capacities at this watermark, so the budget
        // accounts it rather than the current chunk's logical size.
        private long retainedBytes;
        // Retained native capacity of rowGroupBuffers (columns, descriptors, page buffers).
        private long retainedNativeBytes;
        // Exact row count of the decoded frame (PageFrameMemory#getRowCount): the declared
        // span for an exact frame, otherwise what the decoder reported. -1 until decoded.
        private long rowCount = -1;
        private long rowIdOffset = -1L;
        // First row of the large tie group the last lookup of an inexact frame scanned row by row, or -1.
        private int scannedTieGroupLo = -1;
        private int slotCount;
        private long sourceBaseRowHi = -1;
        private long sourceBaseRowLo = Long.MAX_VALUE;
        private boolean sourceBaseRowsPrepared;
        private @Nullable IntList sourceColumnTypes;
        private long sourceRowRefsAddress;
        private int sourceRowRefsRowCount;
        private long sourceRowTimestampsAddress;
        // Whether the decode reported source rows; an empty dense decode has them with no addresses.
        private boolean sourceRowsKnown;
        // > 0 when this buffer holds a trailing-only partial decode (packed at 0..rowCount-1);
        // 0 for full-frame, windowed, leading, or row-filtered buffers.
        private int trailingMaxRows;
        private byte usageFlags;

        public DecodedFrameBuffers() {
            // Each buffer below allocates native memory eagerly. If any allocation
            // throws (native OOM or RSS limit exceeded), free the ones already
            // allocated so the half-built object does not leak: acquireBuffer never
            // assigns the throwing ctor to a tracked reference, so close() would
            // never reach it.
            DirectLongList auxPageAddresses = null;
            DirectLongList auxPageSizes = null;
            DirectLongList columnTopRows = null;
            DirectLongList pageAddresses = null;
            DirectLongList decodeResources = null;
            DirectLongList pageSizes = null;
            RowGroupBuffers rowGroupBuffers;
            try {
                auxPageAddresses = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT);
                auxPageSizes = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT);
                columnTopRows = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT);
                pageAddresses = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT);
                pageSizes = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT);
                // keepClosed: defer the native buffer allocation to the first
                // reopen(), which binds the pool's per-query tracker (see
                // acquireBuffer) before RowGroupBuffers.create() captures the
                // native allocator. The other DirectLongLists above are tiny and
                // tracker-agnostic, so they stay eager.
                rowGroupBuffers = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
                decodeResources = new DirectLongList(2, MemoryTag.NATIVE_DEFAULT);
            } catch (Throwable th) {
                Misc.free(auxPageAddresses);
                Misc.free(auxPageSizes);
                Misc.free(columnTopRows);
                Misc.free(pageAddresses);
                Misc.free(decodeResources);
                Misc.free(pageSizes);
                throw th;
            }
            this.auxPageAddresses = auxPageAddresses;
            this.auxPageSizes = auxPageSizes;
            this.columnTopRows = columnTopRows;
            this.pageAddresses = pageAddresses;
            this.pageSizes = pageSizes;
            this.rowGroupBuffers = rowGroupBuffers;
            this.decodeResources = decodeResources;
        }

        @Override
        public void close() {
            releaseDecodeResources();
            if (ioExtents != null) {
                ioExtents.setMemoryTracker(null);
                ioExtents = Misc.free(ioExtents);
            }
            if (ioRemainingExtents != null) {
                ioRemainingExtents.setMemoryTracker(null);
                ioRemainingExtents = Misc.free(ioRemainingExtents);
            }
            Misc.free(decodeResources);
            Misc.free(pageAddresses);
            Misc.free(pageSizes);
            Misc.free(auxPageAddresses);
            Misc.free(auxPageSizes);
            Misc.free(columnTopRows);
            Misc.free(rowGroupBuffers);
            slotCount = 0;
            usageFlags = 0;
            frameIndex = -1;
            decodedBytes = 0;
            decodedFrameFormat = -1;
            decodedRowHi = -1;
            decodedRowLo = -1;
            retainedBytes = 0;
            retainedNativeBytes = 0;
            rowCount = -1;
            rowIdOffset = -1L;
            isFullProjection = false;
            isFullRowGroupWindow = false;
            isRowFiltered = false;
            trailingMaxRows = 0;
            hasTypeCasts = false;
            decodedColumnsMask = 0L;
            if (decodedColumnsExtra != null) {
                decodedColumnsExtra.clear();
            }
            if (sourceColumnTypes != null) {
                sourceColumnTypes.clear();
            }
            resourceReleaser = null;
            sourceBaseRowHi = -1;
            sourceBaseRowLo = Long.MAX_VALUE;
            sourceBaseRowsPrepared = false;
            sourceRowRefsAddress = 0;
            sourceRowRefsRowCount = 0;
            sourceRowTimestampsAddress = 0;
            sourceRowsKnown = false;
            scannedTieGroupLo = -1;
            releaseSortedTieGroupForFrame(this);
            // releaseDecodedFrameBuffers() parks closed shells without unlinking first; drop the
            // LRU links so a pooled shell cannot retain its former neighbours.
            prev = null;
            next = null;
        }

        public void decode(ParquetDecoder decoder, DirectIntList decodeColumns, int rowGroup, int rowLo, int rowHi, int frameRowLo) {
            // This buffer is being repurposed for a new frame; drop the prior frame's pins.
            releaseDecodeResources();
            clearAddresses();
            rowCount = exactRowCount();
            final ParquetFileDecoder ioBacked = decoder instanceof ParquetFileDecoder fd && fd.getIoFile() != null ? fd : null;
            if (decodeColumns.size() > 0) {
                if (ioBacked != null) {
                    if (ioExtents == null) {
                        ioExtents = new IoParquetFile.SyncRowGroupExtents();
                    }
                    ioExtents.setMemoryTracker(memoryTracker);
                    final long extAddr = ioExtents.readRowGroup(ioBacked.getIoFile(), rowGroup, decodeColumns, ioBacked.getIoGapBytes());
                    ioBacked.bindIoExtents(extAddr);
                    boolean decodedOk = false;
                    try {
                        decoder.decodeRowGroup(rowGroupBuffers, decodeColumns, rowGroup, rowLo, rowHi, null, false);
                        decodedOk = true;
                    } finally {
                        ioBacked.unbindIoExtents();
                        if (!decodedOk || !rowGroupBuffers.isMmapReferenced()) {
                            ioExtents.releaseMemory();
                        }
                    }
                } else {
                    decoder.decodeRowGroup(rowGroupBuffers, decodeColumns, rowGroup, rowLo, rowHi, null, decoder instanceof ParquetPartitionDecoder);
                }
                retainDecodeResource(decoder, decoder.takeDecodeResource());
                slotCount = (int) (decodeColumns.size() / 2);
                decodedBytes = isAccountingEnabled() ? rowGroupBuffers.sumChunkBytes(0, slotCount) : 0;
            } else {
                if (ioBacked != null) {
                    ioBacked.getIoFile().verifyUnchanged();
                }
                slotCount = 0;
                decodedBytes = 0;
            }
            decodedRowLo = rowLo;
            decodedRowHi = rowHi;
            isRowFiltered = false;
            trailingMaxRows = 0;
            remapColumns(frameRowLo);
        }

        public void decode(PartitionFrameDecoder decoder, DirectIntList columns, int rowLo, int rowHi, int frameRowLo) {
            // This buffer is being repurposed for a new frame; drop the prior frame's pins.
            releaseDecodeResources();
            clearAddresses();
            final long resource = decoder.decodeSubframe(rowGroupBuffers, rowLo, rowHi);
            retainDecodeResource(decoder, resource);
            rowCount = decodedRowCount(decoder, resource, rowHi - rowLo, frameRowLo);
            if (frameRowLo == 0) {
                sourceRowRefsAddress = decoder.sourceRowRefsAddress(resource);
                // An inexact frame decodes densely: its source rows are the rows that survived.
                sourceRowRefsRowCount = addressCache.isFrameRowCountExact(frameIndex) ? rowHi - rowLo : (int) rowCount;
                sourceRowTimestampsAddress = decoder.sourceRowTimestampsAddress(resource);
                // Every hit of a frame that decoded no rows resolves to absent.
                sourceRowsKnown = sourceRowRefsRowCount == 0 || (sourceRowRefsAddress != 0 && sourceRowTimestampsAddress != 0);
            }
            if (columns.size() > 0) {
                slotCount = (int) (columns.size() / 2);
                decodedBytes = isAccountingEnabled() ? rowGroupBuffers.sumChunkBytes(0, slotCount) : 0;
            } else {
                slotCount = 0;
                decodedBytes = 0;
            }
            decodedRowLo = rowLo;
            decodedRowHi = rowHi;
            isRowFiltered = false;
            trailingMaxRows = 0;
            remapColumns(frameRowLo);
        }

        public void decodeLeading(PartitionFrameDecoder decoder, DirectIntList columns, int rowLo, int rowHi, int maxRows) {
            releaseDecodeResources();
            clearAddresses();
            final long resource = decoder.decodeSubframe(rowGroupBuffers, rowLo, rowHi, maxRows);
            retainDecodeResource(decoder, resource);
            final int requestedRows = rowHi - rowLo;
            final long reported = decodedRowCount(decoder, resource, requestedRows, 0);
            final int consumedInputRows = validateLeadingInputRowCount(
                    frameIndex, requestedRows, maxRows, reported, decoder.decodedInputRowCount(resource)
            );
            rowCount = reported;
            sourceRowRefsAddress = decoder.sourceRowRefsAddress(resource);
            sourceRowRefsRowCount = (int) rowCount;
            sourceRowTimestampsAddress = decoder.sourceRowTimestampsAddress(resource);
            sourceRowsKnown = sourceRowRefsRowCount == 0 || (sourceRowRefsAddress != 0 && sourceRowTimestampsAddress != 0);
            if (columns.size() > 0) {
                slotCount = (int) (columns.size() / 2);
                decodedBytes = isAccountingEnabled() ? rowGroupBuffers.sumChunkBytes(0, slotCount) : 0;
            } else {
                slotCount = 0;
                decodedBytes = 0;
            }
            decodedRowLo = rowLo;
            decodedRowHi = rowLo + consumedInputRows;
            isRowFiltered = false;
            trailingMaxRows = 0;
            remapColumns(0);
        }

        public void decodeRetainedTrailing(
                PartitionFrameDecoder decoder,
                DirectIntList columns,
                long baseViewsAddress,
                int baseViewCount,
                int rowLo,
                int rowHi,
                int maxRows,
                long expectedRowCount,
                int consumedInputRows
        ) {
            releaseDecodeResources();
            clearAddresses();
            final long resource = decoder.materializeRetainedWithBase(
                    rowGroupBuffers,
                    rowLo,
                    rowHi,
                    columns,
                    baseViewsAddress,
                    baseViewCount
            );
            retainDecodeResource(decoder, resource);
            final int requestedRows = rowHi - rowLo;
            final long reported = decodedRowCount(decoder, resource, requestedRows, 0);
            if (reported != expectedRowCount) {
                throw CairoException.critical(0)
                        .put("retained trailing materialization row count mismatch [frameIndex=").put(frameIndex)
                        .put(", expected=").put(expectedRowCount)
                        .put(", actual=").put(reported)
                        .put(']');
            }
            rowCount = reported;
            sourceRowRefsAddress = decoder.sourceRowRefsAddress(resource);
            sourceRowRefsRowCount = (int) rowCount;
            sourceRowTimestampsAddress = decoder.sourceRowTimestampsAddress(resource);
            sourceRowsKnown = sourceRowRefsRowCount == 0 || (sourceRowRefsAddress != 0 && sourceRowTimestampsAddress != 0);
            if (columns.size() > 0) {
                slotCount = (int) (columns.size() / 2);
                decodedBytes = isAccountingEnabled() ? rowGroupBuffers.sumChunkBytes(0, slotCount) : 0;
            } else {
                slotCount = 0;
                decodedBytes = 0;
            }
            decodedRowLo = rowHi - consumedInputRows;
            decodedRowHi = rowHi;
            isRowFiltered = false;
            trailingMaxRows = decodedRowLo > rowLo ? maxRows : 0;
            remapColumns(0);
        }

        public void decodeTrailing(PartitionFrameDecoder decoder, DirectIntList columns, int rowLo, int rowHi, int maxRows) {
            releaseDecodeResources();
            clearAddresses();
            final long resource = decoder.decodeTrailingSubframe(rowGroupBuffers, rowLo, rowHi, maxRows, false);
            retainDecodeResource(decoder, resource);
            final int requestedRows = rowHi - rowLo;
            final long reported = decodedRowCount(decoder, resource, requestedRows, 0);
            final int consumedInputRows = validateLeadingInputRowCount(
                    frameIndex, requestedRows, maxRows, reported, decoder.decodedInputRowCount(resource)
            );
            rowCount = reported;
            sourceRowRefsAddress = decoder.sourceRowRefsAddress(resource);
            sourceRowRefsRowCount = (int) rowCount;
            sourceRowTimestampsAddress = decoder.sourceRowTimestampsAddress(resource);
            sourceRowsKnown = sourceRowRefsRowCount == 0 || (sourceRowRefsAddress != 0 && sourceRowTimestampsAddress != 0);
            if (columns.size() > 0) {
                slotCount = (int) (columns.size() / 2);
                decodedBytes = isAccountingEnabled() ? rowGroupBuffers.sumChunkBytes(0, slotCount) : 0;
            } else {
                slotCount = 0;
                decodedBytes = 0;
            }
            decodedRowLo = rowHi - consumedInputRows;
            decodedRowHi = rowHi;
            isRowFiltered = false;
            trailingMaxRows = decodedRowLo > rowLo ? maxRows : 0;
            remapColumns(0);
        }

        public void installEmptyTrailing(int rowLo, int rowHi, int maxRows, int consumedInputRows) {
            releaseDecodeResources();
            clearAddresses();
            rowCount = 0;
            sourceRowRefsAddress = 0;
            sourceRowRefsRowCount = 0;
            sourceRowTimestampsAddress = 0;
            sourceRowsKnown = true;
            slotCount = 0;
            decodedBytes = 0;
            decodedRowLo = rowHi - consumedInputRows;
            decodedRowHi = rowHi;
            isRowFiltered = false;
            trailingMaxRows = decodedRowLo > rowLo ? maxRows : 0;
        }

        @Override
        public int find(long timestamp, long sourceRowRef) {
            if (!hasSourceRows()) {
                return -1;
            }
            int lo = 0;
            int hi = sourceRowRefsRowCount;
            while (lo < hi) {
                final int mid = (lo + hi) >>> 1;
                final long midTimestamp = Unsafe.getLong(sourceRowTimestampsAddress + (long) mid * Long.BYTES);
                if (midTimestamp < timestamp) {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            final int timestampLo = lo;
            hi = sourceRowRefsRowCount;
            while (lo < hi) {
                final int mid = (lo + hi) >>> 1;
                final long midTimestamp = Unsafe.getLong(sourceRowTimestampsAddress + (long) mid * Long.BYTES);
                if (midTimestamp <= timestamp) {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            if (!addressCache.isFrameRowCountExact(frameIndex)) {
                // Dedup on read keeps a replacing row where the row it replaced was, so the tie
                // group of a frame that resolved duplicates need not follow source row refs.
                if (lo - timestampLo > TIE_GROUP_SCAN_ROWS) {
                    if (sortedTieGroupOwner == this && sortedTieGroupLo == timestampLo) {
                        return findInSortedTieGroup(sourceRowRef, timestampLo);
                    }
                    // A second lookup into one large tie group, as a multi-key index scan makes, sorts it.
                    if (scannedTieGroupLo == timestampLo) {
                        sortTieGroup(timestampLo, lo);
                        return findInSortedTieGroup(sourceRowRef, timestampLo);
                    }
                    scannedTieGroupLo = timestampLo;
                }
                for (int row = timestampLo; row < lo; row++) {
                    if (Unsafe.getLong(sourceRowRefsAddress + (long) row * Long.BYTES) == sourceRowRef) {
                        return row;
                    }
                }
                return -1;
            }
            hi = lo;
            lo = timestampLo;
            // Query-local refs preserve merge order inside one timestamp tie group.
            while (lo < hi) {
                final int mid = (lo + hi) >>> 1;
                final long midSourceRowRef = Unsafe.getLong(sourceRowRefsAddress + (long) mid * Long.BYTES);
                if (Long.compareUnsigned(midSourceRowRef, sourceRowRef) < 0) {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            return lo < sourceRowRefsRowCount
                    && Unsafe.getLong(sourceRowTimestampsAddress + (long) lo * Long.BYTES) == timestamp
                    && Unsafe.getLong(sourceRowRefsAddress + (long) lo * Long.BYTES) == sourceRowRef
                    ? lo
                    : -1;
        }

        @Override
        public int findNext(long timestamp, long sourceRowRef, int after) {
            if (sortedTieGroupOwner == this
                    && after >= sortedTieGroupLo && after < sortedTieGroupHi
                    && Unsafe.getLong(sourceRowTimestampsAddress + (long) sortedTieGroupLo * Long.BYTES) == timestamp) {
                return findInSortedTieGroup(sourceRowRef, after + 1);
            }
            for (int row = after + 1; row < sourceRowRefsRowCount
                    && Unsafe.getLong(sourceRowTimestampsAddress + (long) row * Long.BYTES) == timestamp; row++) {
                if (Unsafe.getLong(sourceRowRefsAddress + (long) row * Long.BYTES) == sourceRowRef) {
                    return row;
                }
            }
            return -1;
        }

        @Override
        public long getBaseRowHi() {
            prepareSourceBaseRows();
            return sourceBaseRowHi;
        }

        @Override
        public long getBaseRowLo() {
            prepareSourceBaseRows();
            return sourceBaseRowLo;
        }

        @Override
        public SqlExecutionCircuitBreaker getCircuitBreaker() {
            return circuitBreaker;
        }

        @Override
        public long getTimestampHi() {
            if (!hasSourceRows() || sourceRowRefsRowCount == 0) {
                return Long.MAX_VALUE;
            }
            return Unsafe.getLong(sourceRowTimestampsAddress + (long) (sourceRowRefsRowCount - 1) * Long.BYTES);
        }

        @Override
        public long getTimestampLo() {
            if (!hasSourceRows() || sourceRowRefsRowCount == 0) {
                return Long.MIN_VALUE;
            }
            return Unsafe.getLong(sourceRowTimestampsAddress);
        }

        @Override
        public boolean isExactRowCount() {
            return addressCache.isFrameRowCountExact(frameIndex);
        }

        public long decodeRemainingColumns(
                ParquetDecoder decoder,
                IntHashSet filterColumnIndexes,
                DirectIntList decodeColumns,
                int rowGroup,
                int rowLo,
                int rowHi,
                DirectLongList filteredRows,
                boolean fillWithNulls
        ) {
            if (decodeColumns.size() == 0) {
                return 0;
            }
            final int columnOffset = slotCount;
            final boolean allowBorrowed = decoder instanceof ParquetPartitionDecoder;
            final ParquetFileDecoder ioBacked = decoder instanceof ParquetFileDecoder fd && fd.getIoFile() != null ? fd : null;
            if (ioBacked != null) {
                if (ioRemainingExtents == null) {
                    ioRemainingExtents = new IoParquetFile.SyncRowGroupExtents();
                }
                ioRemainingExtents.setMemoryTracker(memoryTracker);
                final long extAddr = ioRemainingExtents.readRowGroup(ioBacked.getIoFile(), rowGroup, decodeColumns, ioBacked.getIoGapBytes());
                ioBacked.bindIoExtents(extAddr);
                boolean decodedOk = false;
                try {
                    if (fillWithNulls) {
                        decoder.decodeRowGroupWithRowFilterFillNulls(rowGroupBuffers, columnOffset, decodeColumns, rowGroup, rowLo, rowHi,
                                filteredRows.getAddress(), filteredRows.size(), false);
                    } else {
                        decoder.decodeRowGroupWithRowFilter(rowGroupBuffers, columnOffset, decodeColumns, rowGroup, rowLo, rowHi,
                                filteredRows.getAddress(), filteredRows.size(), false);
                    }
                    decodedOk = true;
                } finally {
                    ioBacked.unbindIoExtents();
                    if (!decodedOk || !rowGroupBuffers.isMmapReferenced()) {
                        ioRemainingExtents.releaseMemory();
                    }
                }
            } else if (fillWithNulls) {
                decoder.decodeRowGroupWithRowFilterFillNulls(rowGroupBuffers, columnOffset, decodeColumns, rowGroup, rowLo, rowHi,
                        filteredRows.getAddress(), filteredRows.size(), allowBorrowed);
            } else {
                decoder.decodeRowGroupWithRowFilter(rowGroupBuffers, columnOffset, decodeColumns, rowGroup, rowLo, rowHi,
                        filteredRows.getAddress(), filteredRows.size(), allowBorrowed);
            }
            final int extraSlots = (int) (decodeColumns.size() / 2);
            final long extra = isAccountingEnabled() ? rowGroupBuffers.sumChunkBytes(columnOffset, extraSlots) : 0;
            if (extraSlots > 0) {
                slotCount += extraSlots;
            }
            retainDecodeResource(decoder, decoder.takeDecodeResource());
            remapRemainingColumns(columnOffset, filterColumnIndexes);
            return extra;
        }

        public long decodeRemainingColumns(
                PartitionFrameWindowContext windowContext,
                PageFrameAddressCache addressCache,
                int frameIndex,
                IntHashSet filterColumnIndexes,
                DirectIntList columns,
                int rowLo,
                int rowHi,
                DirectLongList filteredRows,
                boolean fillWithNulls
        ) {
            if (columns.size() == 0) {
                return 0;
            }
            final int columnOffset = slotCount;
            final long resource = windowContext.materializeRemaining(
                    addressCache,
                    frameIndex,
                    rowGroupBuffers,
                    columnOffset,
                    columns,
                    rowLo,
                    rowHi,
                    filteredRows.getAddress(),
                    filteredRows.size(),
                    fillWithNulls
            );
            retainDecodeResource(windowContext.decoder(), resource);
            final int extraSlots = (int) (columns.size() / 2);
            final long extra = isAccountingEnabled() ? rowGroupBuffers.sumChunkBytes(columnOffset, extraSlots) : 0;
            if (extraSlots > 0) {
                slotCount += extraSlots;
            }
            remapRemainingColumns(columnOffset, filterColumnIndexes);
            return extra;
        }

        public void decodeRowFiltered(
                ParquetDecoder decoder,
                DirectIntList decodeColumns,
                int rowGroup,
                int rowLo,
                int rowHi,
                long localRowsAddr,
                long localRowCount
        ) {
            // This buffer is being repurposed for a new frame; drop the prior frame's pins.
            releaseDecodeResources();
            clearAddresses();
            rowCount = exactRowCount();
            final ParquetFileDecoder ioBacked = decoder instanceof ParquetFileDecoder fd && fd.getIoFile() != null ? fd : null;
            if (decodeColumns.size() > 0) {
                if (ioBacked != null) {
                    if (ioExtents == null) {
                        ioExtents = new IoParquetFile.SyncRowGroupExtents();
                    }
                    ioExtents.setMemoryTracker(memoryTracker);
                    final long extAddr = ioExtents.readRowGroup(ioBacked.getIoFile(), rowGroup, decodeColumns, ioBacked.getIoGapBytes());
                    ioBacked.bindIoExtents(extAddr);
                    boolean decodedOk = false;
                    try {
                        decoder.decodeRowGroupWithRowFilterFillNulls(rowGroupBuffers, 0, decodeColumns, rowGroup, rowLo, rowHi,
                                localRowsAddr, localRowCount, false);
                        decodedOk = true;
                    } finally {
                        ioBacked.unbindIoExtents();
                        if (!decodedOk || !rowGroupBuffers.isMmapReferenced()) {
                            ioExtents.releaseMemory();
                        }
                    }
                } else {
                    decoder.decodeRowGroupWithRowFilterFillNulls(rowGroupBuffers, 0, decodeColumns, rowGroup, rowLo, rowHi,
                            localRowsAddr, localRowCount, decoder instanceof ParquetPartitionDecoder);
                }
                retainDecodeResource(decoder, decoder.takeDecodeResource());
                slotCount = (int) (decodeColumns.size() / 2);
                decodedBytes = isAccountingEnabled() ? rowGroupBuffers.sumChunkBytes(0, slotCount) : 0;
            } else {
                if (ioBacked != null) {
                    ioBacked.getIoFile().verifyUnchanged();
                }
                slotCount = 0;
                decodedBytes = 0;
            }
            // The buffer's addresses span the full [rowLo, rowHi) range (undeclared
            // rows read as NULLs), so the record path's window-coverage check must
            // not trigger a full re-decode; the frame paths reject row-filtered
            // buffers via isRowFiltered before consulting the window.
            decodedRowLo = rowLo;
            decodedRowHi = rowHi;
            isRowFiltered = true;
            trailingMaxRows = 0;
            remapColumns(0);
        }

        public void decodeRowFiltered(
                PartitionFrameDecoder decoder,
                DirectIntList columns,
                int rowLo,
                int rowHi,
                long localRowsAddr,
                long localRowCount
        ) {
            // This buffer is being repurposed for a new frame; drop the prior frame's pins.
            releaseDecodeResources();
            clearAddresses();
            if (columns.size() > 0) {
                final long resource = decoder.decodeFilteredSubframe(
                        rowGroupBuffers, 0, rowLo, rowHi,
                        localRowsAddr, localRowCount, true
                );
                retainDecodeResource(decoder, resource);
                // Null-filled output spans the whole requested range, so the decoder's
                // count is the frame's dense row count in both the exact and inexact case.
                rowCount = decodedRowCount(decoder, resource, rowHi - rowLo, 0);
                slotCount = (int) (columns.size() / 2);
                decodedBytes = isAccountingEnabled() ? rowGroupBuffers.sumChunkBytes(0, slotCount) : 0;
            } else {
                rowCount = exactRowCount();
                slotCount = 0;
                decodedBytes = 0;
            }
            decodedRowLo = rowLo;
            decodedRowHi = rowHi;
            isRowFiltered = true;
            trailingMaxRows = 0;
            remapColumns(0);
        }

        public long getSlotAuxPtr(int slot) {
            return rowGroupBuffers.getChunkAuxPtr(slot);
        }

        public long getSlotAuxSize(int slot) {
            return rowGroupBuffers.getChunkAuxSize(slot);
        }

        public long getSlotDataPtr(int slot) {
            return rowGroupBuffers.getChunkDataPtr(slot);
        }

        public long getSlotDataSize(int slot) {
            return rowGroupBuffers.getChunkDataSize(slot);
        }

        public boolean markRemainingColumnsAndCheckFull(int queryColumnCount, IntHashSet skipColumnIndexes) {
            boolean isAllDecoded = true;
            for (int i = 0; i < queryColumnCount; i++) {
                if (!skipColumnIndexes.contains(i)) {
                    markColumnDecoded(i);
                } else if (!isColumnDecoded(i)) {
                    isAllDecoded = false;
                }
            }
            return isAllDecoded;
        }

        public void recordDecodedColumns(int queryColumnCount, IntHashSet columnIndexes, @Nullable IntHashSet projection) {
            decodedColumnsMask = 0L;
            if (decodedColumnsExtra != null) {
                decodedColumnsExtra.clear();
            }
            for (int i = 0; i < queryColumnCount; i++) {
                if (columnIndexes.contains(i) && (projection == null || projection.contains(i))) {
                    markColumnDecoded(i);
                }
            }
        }

        public void reopen() {
            pageAddresses.reopen();
            pageSizes.reopen();
            auxPageAddresses.reopen();
            auxPageSizes.reopen();
            columnTopRows.reopen();
            // Bind the pool's per-query tracker before the lazy create() inside
            // reopen() captures the native allocator into the Rust struct.
            rowGroupBuffers.setMemoryTracker(memoryTracker);
            decodeResources.reopen();
            rowGroupBuffers.reopen();
        }

        private void clearAddresses() {
            pageAddresses.clear();
            pageSizes.clear();
            auxPageAddresses.clear();
            auxPageSizes.clear();
            columnTopRows.clear();
            rowCount = -1;
            decodedFrameFormat = -1;
            hasTypeCasts = false;
            isFullRowGroupWindow = false;
            rowIdOffset = -1L;
            decodedColumnsMask = 0L;
            if (decodedColumnsExtra != null) {
                decodedColumnsExtra.clear();
            }
            if (sourceColumnTypes != null) {
                sourceColumnTypes.clear();
            }
            sourceBaseRowHi = -1;
            sourceBaseRowLo = Long.MAX_VALUE;
            sourceBaseRowsPrepared = false;
            sourceRowRefsAddress = 0;
            sourceRowRefsRowCount = 0;
            sourceRowTimestampsAddress = 0;
            sourceRowsKnown = false;
            scannedTieGroupLo = -1;
            releaseSortedTieGroupForFrame(this);
        }

        // Resolves the frame's dense row count after a custom decode of [rowLo, rowHi).
        // An exact frame keeps its declared span (the decoder, when it reports, must agree);
        // an inexact frame takes the decoder's count and refuses to proceed without one,
        // since a missing count is not a proof that nothing was dropped. A partial window
        // (frameRowLo > 0) over an inexact frame is rejected: its rows before the window
        // are addressed in input coordinates while the decoded tail is dense output, and
        // that translation is not defined yet.
        private long decodedRowCount(PartitionFrameDecoder decoder, long resource, int requestedRows, int frameRowLo) {
            final long reported = decoder.decodedRowCount(resource);
            if (addressCache.isFrameRowCountExact(frameIndex)) {
                if (reported >= 0 && reported != requestedRows) {
                    throw CairoException.critical(0)
                            .put("decoder row count does not match exact frame [frameIndex=").put(frameIndex)
                            .put(", requested=").put(requestedRows)
                            .put(", decoded=").put(reported)
                            .put(']');
                }
                return addressCache.getFrameSize(frameIndex);
            }
            final long validated = validateInexactRowCount(frameIndex, requestedRows, reported);
            if (frameRowLo > 0) {
                throw CairoException.critical(0)
                        .put("partial window decode is not supported for an inexact frame [frameIndex=").put(frameIndex)
                        .put(", frameRowLo=").put(frameRowLo)
                        .put(']');
            }
            return validated;
        }

        private void ensureCapacityAndZero(DirectLongList list, int size) {
            list.setCapacity(size);
            list.zero();
            list.setPos(size);
        }

        // Row count of a frame decoded by a path that never drops rows (plain parquet, or a
        // custom decode that read no columns and so produced no count): only valid for an
        // exact frame, whose declared span is the answer. An inexact frame needs a real decode.
        private long exactRowCount() {
            if (!addressCache.isFrameRowCountExact(frameIndex)) {
                throw CairoException.critical(0)
                        .put("decode path cannot report a row count for an inexact frame [frameIndex=").put(frameIndex)
                        .put(']');
            }
            return addressCache.getFrameSize(frameIndex);
        }

        // The first frame row at or after rowLo that sourceRowRef supplies in the sorted tie group, or -1.
        private int findInSortedTieGroup(long sourceRowRef, int rowLo) {
            final long addr = sortedTieGroup.getAddress();
            final int count = (int) (sortedTieGroup.size() >>> 1);
            int lo = 0;
            int hi = count;
            while (lo < hi) {
                final int mid = (lo + hi) >>> 1;
                final long entryAddr = addr + ((long) mid << 4);
                final long midSourceRowRef = Unsafe.getLong(entryAddr);
                final int cmp = Long.compareUnsigned(midSourceRowRef, sourceRowRef);
                if (cmp < 0 || (cmp == 0 && Unsafe.getLong(entryAddr + Long.BYTES) < rowLo)) {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            if (lo < count) {
                final long entryAddr = addr + ((long) lo << 4);
                if (Unsafe.getLong(entryAddr) == sourceRowRef) {
                    return (int) Unsafe.getLong(entryAddr + Long.BYTES);
                }
            }
            return -1;
        }

        private long getNativeBytes() {
            return retainedNativeBytes;
        }

        private boolean hasSourceRows() {
            return sourceRowsKnown;
        }

        private boolean isColumnDecoded(int columnIndex) {
            if (columnIndex < Long.SIZE) {
                return (decodedColumnsMask & (1L << columnIndex)) != 0L;
            }
            return decodedColumnsExtra != null && decodedColumnsExtra.get(columnIndex - Long.SIZE);
        }

        private void markColumnDecoded(int columnIndex) {
            if (columnIndex < Long.SIZE) {
                decodedColumnsMask |= 1L << columnIndex;
            } else {
                if (decodedColumnsExtra == null) {
                    decodedColumnsExtra = new BitSet();
                }
                decodedColumnsExtra.set(columnIndex - Long.SIZE);
            }
        }

        private void prepareSourceBaseRows() {
            if (sourceBaseRowsPrepared) {
                return;
            }
            sourceBaseRowsPrepared = true;
            if (sourceRowRefsAddress == 0) {
                return;
            }
            for (int row = 0; row < sourceRowRefsRowCount; row++) {
                final long sourceRowRef = Unsafe.getLong(sourceRowRefsAddress + (long) row * Long.BYTES);
                if (sourceRowRef >= 0) {
                    sourceBaseRowLo = Math.min(sourceBaseRowLo, sourceRowRef);
                    sourceBaseRowHi = Math.max(sourceBaseRowHi, sourceRowRef);
                }
            }
        }

        // Releases the chunk leases this buffer holds via the releaser that acquired them -- the
        // parquet decoder for a parquet frame, the partition frame decoder for a custom frame
        // (a no-op for the legacy/OSS decoders, which hold no per-decode resource).
        private void releaseDecodeResources() {
            if (ioExtents != null) {
                ioExtents.releaseMemory();
            }
            if (ioRemainingExtents != null) {
                ioRemainingExtents.releaseMemory();
            }
            for (long i = 0, n = decodeResources.size(); i < n; i++) {
                if (resourceReleaser != null) {
                    resourceReleaser.releaseDecodeResource(decodeResources.get(i));
                }
            }
            decodeResources.clear();
            resourceReleaser = null;
        }

        // Fan the decoded buffers out to query columns. decodeColumns is
        // deduplicated, so when several query columns reference the same
        // parquet column they share one decode slot and copy the same
        // address pair into their respective query slots.
        //
        // frameRowLo > 0 means the decode dropped the first frameRowLo frame rows,
        // yet readers keep addressing rows by absolute frame-relative index. The
        // remap shifts the published base pointer back by frameRowLo entries so that
        // index arithmetic lands on the right decoded row, and grows the published
        // size by the same amount so addr+size still marks the buffer end. Fixed-size
        // columns shift the data base pointer; var-size columns shift only the aux
        // base pointer -- the data base is left as is because the offset values
        // stored inside the aux entries (or absolute pointers, for varchar slices)
        // index the compacted data and need no adjustment.
        private void remapColumns(int frameRowLo) {
            final int columnCount = addressCache.getColumnCount();
            if (columnCount == 0) {
                // The query reads no columns (e.g. count(*)). clearAddresses() already
                // left the lists empty, which is the correct state; there is nothing to
                // remap. Sizing them to 0 would trip DirectLongList.setCapacity()'s
                // assert capacity > 0.
                return;
            }
            ensureCapacityAndZero(pageAddresses, columnCount);
            ensureCapacityAndZero(pageSizes, columnCount);
            ensureCapacityAndZero(auxPageAddresses, columnCount);
            ensureCapacityAndZero(auxPageSizes, columnCount);
            ensureCapacityAndZero(columnTopRows, PageFrameMemory.COLUMN_TOP_ROWS_STRIDE * columnCount);

            if (decodeColumns.size() == 0) {
                // No parquet column was decoded (every projected column was added
                // after this partition became parquet). prepareDecode() only adds a
                // column to decodeColumns when columnIdToParquetIdx maps it to a
                // present parquet column, so an empty decodeColumns means every
                // column below would resolve to parquetIdx < 0 and continue. The
                // zeroing above already left them all at address 0 (NULL), so skip
                // the dead remap loop.
                return;
            }

            final int queryColumnCount = queryToSlot.size();
            for (int q = 0; q < queryColumnCount; q++) {
                final int slot = queryToSlot.getQuick(q);
                if (slot < 0) {
                    continue; // ADD COLUMN / not part of this decode pass: stays at address 0 (NULL).
                }
                // Use the decode type rather than the target type: type-converted
                // columns may decode as a fixed source even though the target is
                // var-size (or vice versa), and the aux pointers (and the row stride
                // for the frameRowLo shift) only exist on the side the rust decoder
                // actually produced.
                final int decodeType = decodeColumns.get(2L * slot + 1);
                long dataAddr = getSlotDataPtr(slot);
                long dataSize = getSlotDataSize(slot);
                setColumnTopRows(q, slot, frameRowLo);
                if (ColumnType.isVarSize(decodeType)) {
                    long auxAddr = getSlotAuxPtr(slot);
                    long auxSize = getSlotAuxSize(slot);
                    if (frameRowLo > 0 && auxAddr != 0) {
                        final long auxShift = ColumnType.getDriver(decodeType).getAuxVectorOffset(frameRowLo);
                        auxAddr -= auxShift;
                        auxSize += auxShift;
                    }
                    auxPageAddresses.set(q, auxAddr);
                    auxPageSizes.set(q, auxSize);
                } else if (frameRowLo > 0 && dataAddr != 0) {
                    final long dataShift = (long) frameRowLo << ColumnType.pow2SizeOf(decodeType);
                    dataAddr -= dataShift;
                    dataSize += dataShift;
                }
                pageAddresses.set(q, dataAddr);
                pageSizes.set(q, dataSize);
            }
            if (PageFrameMemoryPool.this.hasTypeCasts) {
                final int n = PageFrameMemoryPool.this.sourceColumnTypes.size();
                if (sourceColumnTypes == null) {
                    sourceColumnTypes = new IntList(n);
                }
                sourceColumnTypes.setPos(n);
                for (int i = 0; i < n; i++) {
                    sourceColumnTypes.setQuick(i, PageFrameMemoryPool.this.sourceColumnTypes.getQuick(i));
                }
                hasTypeCasts = true;
            }
        }

        private void remapRemainingColumns(int columnOffset, IntHashSet filterColumnIndexes) {
            final int queryColumnCount = queryToSlot.size();
            for (int q = 0; q < queryColumnCount; q++) {
                // Filter columns hold full data read by absolute index; never overwrite
                // them with the compacted buffer when a remaining column shares their
                // parquet column. Guard only: the optimizer keeps filters below
                // duplicating projections, so the late-mat frame has no duplicate today.
                if (filterColumnIndexes.contains(q)) {
                    continue;
                }
                final int slot = queryToSlot.getQuick(q);
                if (slot < 0) {
                    continue; // Excluded from this decode pass; the previous decode set its address.
                }
                final int decodeType = decodeColumns.get(2L * slot + 1);
                pageAddresses.set(q, rowGroupBuffers.getChunkDataPtr(columnOffset + slot));
                pageSizes.set(q, rowGroupBuffers.getChunkDataSize(columnOffset + slot));
                // A compacted column is read at the index of the filtered row, the row of its buffer.
                setColumnTopRows(q, columnOffset + slot, 0);
                if (ColumnType.isVarSize(decodeType)) {
                    auxPageAddresses.set(q, rowGroupBuffers.getChunkAuxPtr(columnOffset + slot));
                    auxPageSizes.set(q, rowGroupBuffers.getChunkAuxSize(columnOffset + slot));
                }
            }
            if (PageFrameMemoryPool.this.hasTypeCasts) {
                final int n = PageFrameMemoryPool.this.sourceColumnTypes.size();
                if (sourceColumnTypes == null) {
                    sourceColumnTypes = new IntList(n);
                    sourceColumnTypes.setAll(n, -1);
                } else if (sourceColumnTypes.size() < n) {
                    final int oldSize = sourceColumnTypes.size();
                    sourceColumnTypes.setPos(n);
                    for (int i = oldSize; i < n; i++) {
                        sourceColumnTypes.setQuick(i, -1);
                    }
                }
                // prepareDecodeProjection() sets filter-column entries in PageFrameMemoryPool.this.sourceColumnTypes
                // to -1, so only newly decoded remaining columns carry a non-`-1` source type here.
                for (int q = 0; q < n; q++) {
                    final int srcType = PageFrameMemoryPool.this.sourceColumnTypes.getQuick(q);
                    if (srcType != -1) {
                        sourceColumnTypes.setQuick(q, srcType);
                        hasTypeCasts = true;
                    }
                }
            }
        }

        // Takes ownership of the lease the just-completed decode acquired, if any. All leases in one
        // buffer come from the same releaser: a buffer decodes either a parquet frame or a custom
        // frame, never both, so a mismatch means the buffer was reused without a prior release.
        private void retainDecodeResource(DecodeResourceReleaser releaser, long resource) {
            if (resource != 0) {
                try {
                    if (resourceReleaser != null && resourceReleaser != releaser) {
                        throw new IllegalStateException("decoded frame resources have different releasers");
                    }
                    decodeResources.add(resource);
                } catch (Throwable th) {
                    releaser.releaseDecodeResource(resource);
                    throw th;
                }
                resourceReleaser = releaser;
            }
        }

        // Points query column q at the column-top runs of decode slot `slot`, whose buffer row 0
        // is frame row `frameRowLo`.
        private void setColumnTopRows(int q, int slot, int frameRowLo) {
            final long base = (long) PageFrameMemory.COLUMN_TOP_ROWS_STRIDE * q;
            columnTopRows.set(base, rowGroupBuffers.getChunkTopRowsPtr(slot));
            columnTopRows.set(base + 1, rowGroupBuffers.getChunkTopRowCount(slot));
            columnTopRows.set(base + 2, frameRowLo);
        }

        private void sortTieGroup(int groupLo, int groupHi) {
            final long groupLen = groupHi - groupLo;
            final long requiredLongs = 2L * groupLen;
            sortedTieGroupOwner = null;
            sortedTieGroupLo = -1;
            sortedTieGroupHi = -1;
            final long cap = sortedTieGroup.getCapacity();
            if (cap < requiredLongs) {
                final long nextCap = requiredLongs <= SORTED_TIE_GROUP_RETAIN_LONGS
                        ? Math.min(SORTED_TIE_GROUP_RETAIN_LONGS, Math.max(cap << 1, requiredLongs))
                        : (cap > SORTED_TIE_GROUP_RETAIN_LONGS ? Math.max(cap << 1, requiredLongs) : requiredLongs);
                sortedTieGroup.close();
                sortedTieGroup.setCapacity(nextCap);
            }
            final long addr = sortedTieGroup.getAddress();
            long dst = addr;
            for (int row = groupLo; row < groupHi; row++) {
                Unsafe.putLong(dst, Unsafe.getLong(sourceRowRefsAddress + (long) row * Long.BYTES));
                Unsafe.putLong(dst + Long.BYTES, row);
                dst += 2L * Long.BYTES;
            }
            sortedTieGroup.setPos(requiredLongs);
            Vect.sortEncodedEntries(addr, groupLen, 1, Long.MAX_VALUE, 0, 0);
            sortedTieGroupOwner = this;
            sortedTieGroupLo = groupLo;
            sortedTieGroupHi = groupHi;
        }
    }

    private class PageFrameMemoryImpl implements PageFrameMemory, Mutable {
        private DirectLongList auxPageAddresses;
        private DirectLongList auxPageSizes;
        // the columns a Parquet binding decoded when a navigation named them, null when it decoded the projection
        private @Nullable IntHashSet columnIndexes;
        private int columnOffset;
        private DirectLongList columnTopRows;
        private DecodedFrameBuffers currentDecodedFrameBuffers;
        private byte frameFormat = -1;
        private int frameIndex = -1;
        private DirectLongList pageAddresses;
        private DirectLongList pageSizes;

        @Override
        public void clear() {
            frameIndex = -1;
            frameFormat = -1;
            columnIndexes = null;
            columnOffset = 0;
            pageAddresses = null;
            auxPageAddresses = null;
            pageSizes = null;
            auxPageSizes = null;
            columnTopRows = null;
            currentDecodedFrameBuffers = null;
        }

        @Override
        public long getAuxPageAddress(int columnIndex) {
            return auxPageAddresses.get(columnOffset + columnIndex);
        }

        @Override
        public DirectLongList getAuxPageAddresses() {
            return auxPageAddresses;
        }

        @Override
        public DirectLongList getAuxPageSizes() {
            return auxPageSizes;
        }

        @Override
        public int getColumnCount() {
            return addressCache.getColumnCount();
        }

        @Override
        public int getColumnOffset() {
            return columnOffset;
        }

        @Override
        public DirectLongList getColumnTopRows() {
            return columnTopRows;
        }

        @Override
        public byte getFrameFormat() {
            return frameFormat;
        }

        @Override
        public int getFrameIndex() {
            return frameIndex;
        }

        @Override
        public long getFullWindowDecodedBytes() {
            if (currentDecodedFrameBuffers == null
                    || !currentDecodedFrameBuffers.isFullProjection
                    || currentDecodedFrameBuffers.isRowFiltered
                    || !isFullWindowDecoded(frameIndex, currentDecodedFrameBuffers)) {
                return -1L;
            }
            return currentDecodedFrameBuffers.slotCount > 0
                    ? currentDecodedFrameBuffers.rowGroupBuffers.sumChunkBytes(0, currentDecodedFrameBuffers.slotCount)
                    : 0L;
        }

        @Override
        public long getPageAddress(int columnIndex) {
            return pageAddresses.get(columnOffset + columnIndex);
        }

        @Override
        public DirectLongList getPageAddresses() {
            return pageAddresses;
        }

        @Override
        public long getPageSize(int columnIndex) {
            return pageSizes.get(columnOffset + columnIndex);
        }

        @Override
        public DirectLongList getPageSizes() {
            return pageSizes;
        }

        @Override
        public PageFrameMemoryPool getPool() {
            return PageFrameMemoryPool.this;
        }

        @Override
        public long getRowCount() {
            if (currentDecodedFrameBuffers != null) {
                final long rowCount = currentDecodedFrameBuffers.rowCount;
                assert rowCount >= 0 : "decoded frame buffers bound without a row count";
                return rowCount;
            }
            // No decoded buffers are bound: a native or covered frame published as is (the
            // address cache only admits inexact frames that go through a custom decode), or a
            // decoded frame whose requested window was empty. The declared span is the answer
            // whenever it is exact; an inexact frame with nothing decoded has no count to give.
            if (addressCache.isFrameRowCountExact(frameIndex)) {
                return addressCache.getFrameSize(frameIndex);
            }
            throw CairoException.critical(0)
                    .put("row count of an inexact page frame is unknown before decode [frameIndex=").put(frameIndex)
                    .put(']');
        }

        @Override
        public long getRowIdOffset() {
            return addressCache.getRowIdOffset(frameIndex);
        }

        @Override
        public IndexReader.SourceRowResolver getSourceRowResolver() {
            return currentDecodedFrameBuffers != null && currentDecodedFrameBuffers.hasSourceRows()
                    ? currentDecodedFrameBuffers
                    : IndexReader.SourceRowResolver.NONE;
        }

        @Override
        public int getSourceColumnType(int columnIndex) {
            if (frameFormat == PartitionFormat.PARQUET
                    && currentDecodedFrameBuffers != null
                    && currentDecodedFrameBuffers.hasTypeCasts) {
                return currentDecodedFrameBuffers.sourceColumnTypes.getQuick(columnIndex);
            }
            return -1;
        }

        @Override
        public boolean hasColumnTops() {
            for (int i = 0, n = addressCache.getColumnCount(); i < n; i++) {
                // VARCHAR column that contains short strings will have zero data vector,
                // so for such columns we also need to check that the aux (index) vector is zero.
                if (pageAddresses.get(columnOffset + i) == 0 && auxPageAddresses.get(columnOffset + i) == 0) {
                    return true;
                }
            }
            return false;
        }

        @Override
        public boolean hasColumnTypeCasts() {
            return frameFormat == PartitionFormat.PARQUET
                    && currentDecodedFrameBuffers != null
                    && currentDecodedFrameBuffers.hasTypeCasts;
        }

        @Override
        public boolean populateRemainingColumns(IntHashSet filterColumnIndexes, DirectLongList filteredRows, boolean fillWithNulls) {
            if (currentDecodedFrameBuffers == null) {
                return false;
            }
            assert frameFormat == PartitionFormat.PARQUET || usesCustomDecode(frameIndex);
            if (filterColumnIndexes.size() == addressCache.getColumnCount()) {
                return false;
            }

            prepareDecode(frameIndex, filterColumnIndexes, false);
            final int rowGroupIndex = addressCache.getParquetRowGroup(frameIndex);
            final int rowGroupLo = addressCache.getParquetRowGroupLo(frameIndex);
            final int rowGroupHi = addressCache.getParquetRowGroupHi(frameIndex);
            if (filteredRows.size() != 0) {
                final long extra;
                try {
                    if (isPartitionFrameDecodeActive()) {
                        extra = currentDecodedFrameBuffers.decodeRemainingColumns(
                                partitionFrameWindowContext,
                                addressCache,
                                frameIndex,
                                filterColumnIndexes,
                                decodeColumns,
                                rowGroupLo,
                                rowGroupHi,
                                filteredRows,
                                fillWithNulls
                        );
                    } else {
                        extra = currentDecodedFrameBuffers.decodeRemainingColumns(
                                activeDecoder,
                                filterColumnIndexes,
                                decodeColumns,
                                rowGroupIndex,
                                rowGroupLo,
                                rowGroupHi,
                                filteredRows,
                                fillWithNulls
                        );
                    }
                } catch (Throwable th) {
                    evictHalfInitialized(currentDecodedFrameBuffers, th);
                    clear();
                    throw th;
                }
                if (!currentDecodedFrameBuffers.isFullProjection
                        && projection == null
                        && !currentDecodedFrameBuffers.isRowFiltered
                        && filteredRows.size() == rowGroupHi - rowGroupLo
                        && currentDecodedFrameBuffers.markRemainingColumnsAndCheckFull(addressCache.getColumnCount(), filterColumnIndexes)) {
                    currentDecodedFrameBuffers.isFullProjection = true;
                }
                currentDecodedFrameBuffers.decodedBytes += extra;
                accountDecode(currentDecodedFrameBuffers);
                return true;
            }
            return false;
        }
    }
}
