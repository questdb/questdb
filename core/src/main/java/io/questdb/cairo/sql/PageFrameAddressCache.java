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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.griffin.engine.table.parquet.ParquetDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.std.ByteList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rows;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

import java.util.Arrays;

/**
 * Holds formats, addresses and sizes for page frames.
 * <p>
 * For native (mmapped) page frames we store addresses that correspond
 * to aux/data vectors for each column. For parquet page frames we store
 * addresses of mmapped files, as well as the list of row groups.
 * <p>
 * Once initialized, this cache is thread-safe.
 * <p>
 * Meant to be used along with {@link PageFrameMemoryPool}.
 */
public class PageFrameAddressCache implements QuietCloseable, Mutable {
    private static final int ADDRESS_LIST_INITIAL_CAPACITY = 64;
    // Flat arrays storing per-frame, per-column data. Indexed as: frameIndex * columnCount + columnIndex.
    // These are off-heap to reduce GC pressure for large and wide tables.
    private final DirectLongList auxPageAddresses;
    private final DirectLongList auxPageSizes;
    private final ColumnMapping columnMapping = new ColumnMapping();
    private final IntList columnTypes = new IntList();
    // Per-frame covered (posting-index sidecar) decode metadata. Populated
    // additively for frames that report at least one DataSource.COVERED column
    // (see PageFrame#getColumnSource); parallel to frameSizes/frameFormats so
    // every accessor indexes by frameIndex. Frames with no covered columns
    // store sentinels: key = SymbolTable.VALUE_NOT_FOUND (-2), rowLo/rowHi = -1L
    // (a row-index sentinel, NOT VALUE_NOT_FOUND — the two are deliberately different
    // to prevent conflating a missing key with a missing row range), null reader/desc.
    // Mirrors the parquet stash (parquetDecoders/parquetRowGroup*).
    // null entry => frame has no covered columns.
    private final ObjList<boolean[]> coveredColumns = new ObjList<>();
    // Per covered frame, the deduplicated sidecar include indices its covered
    // columns decode from (the required-cover-columns argument for opening a
    // covering cursor). null for non-covered frames. Same array every covered
    // frame of a query, but stored per frame to keep accessors index-uniform.
    private final ObjList<int[]> coveredIncludeIndices = new ObjList<>();
    // Per covered frame, the per-query-column sidecar include index (>= 0 for a
    // covered column, -1 for the symbol key / non-covered column). null for
    // non-covered frames. Mirrors PageFrame#getCoveredIncludeIndex.
    private final ObjList<int[]> coveredColumnIncludes = new ObjList<>();
    private final ObjList<IndexReader> coveredIndexReaders = new ObjList<>();
    private final IntList coveredKeys = new IntList();
    private final LongList coveredRowHis = new LongList();
    private final LongList coveredRowLos = new LongList();
    // Historical key unions can differ between partitions of the same cursor.
    private final IntList dedupKeyPageCounts = new IntList();
    private final IntList dedupKeyPageOffsets = new IntList();
    private final LongList dedupKeyPages = new LongList();
    private final LongList designatedTimestampPageAddresses = new LongList();
    private final LongList designatedTimestampPageSizes = new LongList();
    private final LongList designatedTimestampPageTops = new LongList();
    private final ByteList frameFormats = new ByteList();
    // Per-frame lower bound on the decoded row count (PageFrame#getRowCountLo). The upper
    // bound is the declared span in frameSizes; the two are equal for an exact frame.
    private final LongList frameRowCountLos = new LongList();
    private final LongList frameSizes = new LongList();
    // The INDEX row each frame's first row sits at - a file row, which on a composite partition differs
    // from the partition row in rowIdOffsets by the piece's shift. See PageFrame#getIndexRowLo().
    private final LongList indexRowLos = new LongList();
    private final DirectLongList pageAddresses;
    private final DirectLongList pageSizes;
    private final DirectLongList pageTops;
    private final ObjList<ParquetDecoder> parquetDecoders = new ObjList<>();
    private final IntList parquetRowGroupHis = new IntList();
    private final IntList parquetRowGroupLos = new IntList();
    private final IntList parquetRowGroups = new IntList();
    private final LongList partitionFrameStates = new LongList();
    // Makes it possible to determine real row id, not the one relative to the page.
    private final LongList rowIdOffsets = new LongList();
    private int columnCount;
    // True in case of external parquet files, false in case of table partition files.
    private boolean external;
    private boolean hasCoveredFrames;
    private boolean hasCustomFrames;
    private boolean hasDecodedFrames;
    private boolean hasInexactFrames;

    public PageFrameAddressCache() {
        this.auxPageAddresses = new DirectLongList(ADDRESS_LIST_INITIAL_CAPACITY, MemoryTag.NATIVE_DEFAULT, true);
        this.auxPageSizes = new DirectLongList(ADDRESS_LIST_INITIAL_CAPACITY, MemoryTag.NATIVE_DEFAULT, true);
        this.pageAddresses = new DirectLongList(ADDRESS_LIST_INITIAL_CAPACITY, MemoryTag.NATIVE_DEFAULT, true);
        this.pageSizes = new DirectLongList(ADDRESS_LIST_INITIAL_CAPACITY, MemoryTag.NATIVE_DEFAULT, true);
        this.pageTops = new DirectLongList(ADDRESS_LIST_INITIAL_CAPACITY, MemoryTag.NATIVE_DEFAULT, true);
    }

    public void add(int frameIndex, @Transient PageFrame frame) {
        if (frameSizes.size() >= frameIndex + 1) {
            if (describesCachedFrame(frameIndex, frame)) {
                // The page frame is already cached; covered stash was populated on the
                // first call for this frame, so no patching is needed here.
                return;
            }
            // A scan that skips rows materializes a different set of frames than a full scan does: the
            // skip discards whole frames and lands part-way into the one it stops at, so the frame that
            // takes an index in one pass is not the frame that took it in the previous one. Serving the
            // previous frame's addresses under this frame's row count reads past the end of its columns,
            // so the index takes the frame the scan is about to read instead. Row IDs handed out before
            // this point address the frames of the pass that produced them and do not survive it.
            store(frameIndex, frame, false);
            return;
        }
        store(frameIndex, frame, true);
    }

    /**
     * Cross-checks that a frame's per-column {@link DataSource#COVERED} flags agree with its
     * per-frame covered accessors. A covering frame produces both together; a wrapper that
     * propagates one but not the other is a bug that would otherwise silently mis-handle the
     * frame. Only meaningful for NATIVE frames (covered frames always report NATIVE).
     *
     * @param covered the per-column covered flags collected in the native pass (null = none covered)
     * @return true if consistent (used via {@code assert})
     */
    private static boolean coveredMetadataConsistent(@Transient PageFrame frame, boolean[] covered, byte format) {
        if (format != PartitionFormat.NATIVE) {
            // Non-native (e.g. parquet) frames are never covered and skip the covered accessors.
            return covered == null;
        }
        final boolean anyColumnCovered = covered != null;
        final int[] perFrameIncludes = frame.getCoveredIncludeIndices();
        // The per-column COVERED flags and the per-frame include set are produced together, so
        // exactly one of two states is valid: both present (covered frame) or both absent (plain).
        if (anyColumnCovered != (perFrameIncludes != null)) {
            return false;
        }
        if (anyColumnCovered) {
            // Every COVERED column must carry a valid sidecar include index: >= 0 for an
            // INCLUDE-mapped column, or -1 for the synthesized symbol key. Anything below -1
            // means the per-column include remap was dropped/garbled.
            for (int c = 0; c < covered.length; c++) {
                if (covered[c] && frame.getCoveredIncludeIndex(c) < -1) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * Copies a published frame descriptor into a cache the consumer can read independently.
     */
    public void appendFrame(PageFrameAddressCache source, int frame) {
        assert source.columnCount == columnCount;
        assert source.hasCustomFrames == hasCustomFrames;
        final int offset = source.toColumnOffset(frame);
        for (int i = offset, n = offset + columnCount; i < n; i++) {
            pageAddresses.add(source.pageAddresses.get(i));
            pageSizes.add(source.pageSizes.get(i));
            if (hasCustomFrames) {
                pageTops.add(source.pageTops.get(i));
            }
            auxPageAddresses.add(source.auxPageAddresses.get(i));
            auxPageSizes.add(source.auxPageSizes.get(i));
        }
        if (hasCustomFrames) {
            designatedTimestampPageAddresses.add(source.designatedTimestampPageAddresses.getQuick(frame));
            designatedTimestampPageSizes.add(source.designatedTimestampPageSizes.getQuick(frame));
            designatedTimestampPageTops.add(source.designatedTimestampPageTops.getQuick(frame));
            final long state = source.partitionFrameStates.getQuick(frame);
            partitionFrameStates.add(state);
            final int keyPageCount = source.dedupKeyPageCounts.getQuick(frame);
            final int keyOffset = source.dedupKeyPageOffsets.getQuick(frame);
            dedupKeyPageCounts.add(keyPageCount);
            dedupKeyPageOffsets.add(dedupKeyPages.size());
            for (int k = 0, m = keyPageCount * PageFrame.DEDUP_KEY_PAGE_CELLS; k < m; k++) {
                dedupKeyPages.add(source.dedupKeyPages.getQuick(keyOffset + k));
            }
            final int rg = source.parquetRowGroups.getQuick(frame);
            if (rg >= 0 && state != 0 && PartitionFrameState.requiresMaterialization(state, rg)) {
                hasDecodedFrames = true;
            }
        }
        final byte format = source.frameFormats.getQuick(frame);
        final long frameSize = source.frameSizes.getQuick(frame);
        final long rowCountLo = source.frameRowCountLos.getQuick(frame);
        frameFormats.add(format);
        frameSizes.add(frameSize);
        frameRowCountLos.add(rowCountLo);
        rowIdOffsets.add(source.rowIdOffsets.getQuick(frame));
        indexRowLos.add(source.indexRowLos.getQuick(frame));
        parquetDecoders.add(source.parquetDecoders.getQuick(frame));
        parquetRowGroups.add(source.parquetRowGroups.getQuick(frame));
        parquetRowGroupLos.add(source.parquetRowGroupLos.getQuick(frame));
        parquetRowGroupHis.add(source.parquetRowGroupHis.getQuick(frame));
        coveredColumns.add(source.coveredColumns.getQuick(frame));
        coveredColumnIncludes.add(source.coveredColumnIncludes.getQuick(frame));
        coveredKeys.add(source.coveredKeys.getQuick(frame));
        coveredRowLos.add(source.coveredRowLos.getQuick(frame));
        coveredRowHis.add(source.coveredRowHis.getQuick(frame));
        coveredIncludeIndices.add(source.coveredIncludeIndices.getQuick(frame));
        coveredIndexReaders.add(source.coveredIndexReaders.getQuick(frame));
        hasDecodedFrames |= format != PartitionFormat.NATIVE;
        hasCoveredFrames |= source.isFrameCovered(frame);
        hasInexactFrames |= rowCountLo != frameSize;
    }

    @Override
    public void clear() {
        clearFrames();
        external = false;
    }

    /**
     * Clears per-frame entries while retaining schema metadata ({@code columnCount},
     * {@code columnTypes}, {@code columnMapping}, {@code external}, {@code hasCustomFrames})
     * and native list capacity so a scratch cache can be reused across frames.
     */
    public void clearFrames() {
        if (frameSizes.size() == 0 && pageAddresses.size() == 0) {
            // no frame came, nor a part of one that failed
            return;
        }
        frameSizes.clear();
        frameRowCountLos.clear();
        frameFormats.clear();
        designatedTimestampPageAddresses.clear();
        designatedTimestampPageSizes.clear();
        designatedTimestampPageTops.clear();
        dedupKeyPages.clear();
        dedupKeyPageCounts.clear();
        dedupKeyPageOffsets.clear();
        parquetDecoders.clear();
        partitionFrameStates.clear();
        parquetRowGroups.clear();
        parquetRowGroupLos.clear();
        parquetRowGroupHis.clear();
        coveredColumns.clear();
        coveredColumnIncludes.clear();
        coveredIncludeIndices.clear();
        coveredIndexReaders.clear();
        coveredKeys.clear();
        coveredRowLos.clear();
        coveredRowHis.clear();
        pageAddresses.clear();
        auxPageAddresses.clear();
        pageSizes.clear();
        pageTops.clear();
        auxPageSizes.clear();
        rowIdOffsets.clear();
        indexRowLos.clear();
        hasCoveredFrames = false;
        hasDecodedFrames = false;
        hasInexactFrames = false;
    }

    @Override
    public void close() {
        clear();
        pageAddresses.close();
        pageSizes.close();
        auxPageAddresses.close();
        auxPageSizes.close();
        pageTops.close();
    }

    /**
     * Tells whether the entry cached at {@code frameIndex} already stands for {@code frame}, i.e. the two
     * describe the same rows in the same partition, in the same format. Only then do the cached addresses
     * belong to the frame the caller is adding, and only then may {@link #add(int, PageFrame)} keep them.
     */
    public boolean describesCachedFrame(int frameIndex, @Transient PageFrame frame) {
        if (frameIndex < 0 || frameIndex >= frameSizes.size()) {
            return false;
        }
        final byte format = frame.getFormat();
        if (frameFormats.getQuick(frameIndex) != format
                || frameSizes.getQuick(frameIndex) != frame.getPartitionHi() - frame.getPartitionLo()
                || rowIdOffsets.getQuick(frameIndex) != Rows.toRowID(frame.getPartitionIndex(), frame.getPartitionLo())
                || indexRowLos.getQuick(frameIndex) != frame.getIndexRowLo()) {
            return false;
        }
        if (hasCustomFrames && partitionFrameStates.getQuick(frameIndex) != frame.getPartitionFrameState()) {
            return false;
        }
        if (format == PartitionFormat.PARQUET || frame.getPartitionFrameState() != 0) {
            return parquetRowGroups.getQuick(frameIndex) == frame.getParquetRowGroup()
                    && parquetRowGroupLos.getQuick(frameIndex) == frame.getParquetRowGroupLo()
                    && parquetRowGroupHis.getQuick(frameIndex) == frame.getParquetRowGroupHi()
                    && parquetDecoders.getQuick(frameIndex) == frame.getParquetDecoder();
        }
        return true;
    }

    /**
     * Returns the flat auxPageAddresses list for direct access.
     * Use with {@link #toColumnOffset(int)} for efficient batch operations.
     */
    public DirectLongList getAuxPageAddresses() {
        return auxPageAddresses;
    }

    /**
     * Returns the flat auxPageSizes list for direct access.
     * Use with {@link #toColumnOffset(int)} for efficient batch operations.
     */
    public DirectLongList getAuxPageSizes() {
        return auxPageSizes;
    }

    public int getColumnCount() {
        return columnCount;
    }

    public ColumnMapping getColumnMapping() {
        return columnMapping;
    }

    public IntList getColumnTypes() {
        return columnTypes;
    }

    /**
     * The per-partition posting (index) reader the covered frame's columns
     * decode from, or {@code null} when the frame has no covered columns or its
     * producer already materialized them.
     */
    public IndexReader getCoveredIndexReader(int frameIndex) {
        return coveredIndexReaders.getQuick(frameIndex);
    }

    /**
     * The posting-index sidecar include index that covered column {@code col} of
     * {@code frameIndex} decodes from (the argument for
     * {@code CoveringRowCursor.getCoveredXxx}), or {@code -1} for the symbol key,
     * a non-covered column, or any column of a non-covered frame. Matches
     * {@code PageFrame#getCoveredIncludeIndex(col)} for the frame that was added.
     */
    public int getCoveredIncludeIndex(int frameIndex, int col) {
        final int[] columnInclude = coveredColumnIncludes.getQuick(frameIndex);
        return columnInclude != null ? columnInclude[col] : -1;
    }

    /**
     * The deduplicated sidecar include indices a covered frame's columns decode
     * from — the required-cover-columns argument for opening a covering cursor
     * over {@link #getCoveredIndexReader(int)}. {@code null} for a frame with no
     * covered columns.
     */
    public int[] getCoveredIncludeIndices(int frameIndex) {
        return coveredIncludeIndices.getQuick(frameIndex);
    }

    /**
     * The resolved WHERE symbol key for a covered frame, or
     * {@link SymbolTable#VALUE_NOT_FOUND} for a frame with no covered columns.
     */
    public int getCoveredKey(int frameIndex) {
        return coveredKeys.getQuick(frameIndex);
    }

    /**
     * Exclusive high base-partition row index of a covered frame's source
     * range, or {@code -1} for a frame with no covered columns.
     */
    public long getCoveredRowHi(int frameIndex) {
        return coveredRowHis.getQuick(frameIndex);
    }

    /**
     * Inclusive low base-partition row index of a covered frame's source
     * range, or {@code -1} for a frame with no covered columns.
     */
    public long getCoveredRowLo(int frameIndex) {
        return coveredRowLos.getQuick(frameIndex);
    }

    /**
     * One {@code PageFrame.DEDUP_KEY_PAGE_*} cell of a dedup key page of a custom-capable frame.
     */
    public long getDedupKeyPage(int frameIndex, int key, int cell) {
        return dedupKeyPages.getQuick(dedupKeyPageOffsets.getQuick(frameIndex) + key * PageFrame.DEDUP_KEY_PAGE_CELLS + cell);
    }

    public int getDedupKeyPageCount(int frameIndex) {
        return hasCustomFrames ? dedupKeyPageCounts.getQuick(frameIndex) : 0;
    }

    public long getDesignatedTimestampPageAddress(int frameIndex) {
        return hasCustomFrames ? designatedTimestampPageAddresses.getQuick(frameIndex) : 0;
    }

    public long getDesignatedTimestampPageSize(int frameIndex) {
        return hasCustomFrames ? designatedTimestampPageSizes.getQuick(frameIndex) : 0;
    }

    public long getDesignatedTimestampPageTop(int frameIndex) {
        return hasCustomFrames ? designatedTimestampPageTops.getQuick(frameIndex) : 0;
    }

    public int getFrameCount() {
        return frameSizes.size();
    }

    public byte getFrameFormat(int frameIndex) {
        return frameFormats.getQuick(frameIndex);
    }

    /**
     * Upper bound on the frame's decoded row count: the declared input span. Same as
     * {@link #getFrameSize(int)}; see {@link PageFrame#getRowCountHi()}.
     */
    public long getFrameRowCountHi(int frameIndex) {
        return frameSizes.getQuick(frameIndex);
    }

    /**
     * Lower bound on the frame's decoded row count; see {@link PageFrame#getRowCountLo()}.
     */
    public long getFrameRowCountLo(int frameIndex) {
        return frameRowCountLos.getQuick(frameIndex);
    }

    /**
     * Declared input span of the frame, {@code partitionHi - partitionLo}. This is the
     * exact decoded row count only when {@link #isFrameRowCountExact(int)}; otherwise
     * it is an upper bound and the decoded count must be read from
     * {@link PageFrameMemory#getRowCount()}.
     */
    public long getFrameSize(int frameIndex) {
        return frameSizes.getQuick(frameIndex);
    }

    /**
     * The bytes of the lists that {@link #setMemoryTracker} has a tracker pay for.
     */
    public long getNativeBytes() {
        return (pageAddresses.getCapacity() + pageSizes.getCapacity() + pageTops.getCapacity()
                + auxPageAddresses.getCapacity() + auxPageSizes.getCapacity()) * Long.BYTES;
    }

    /**
     * Returns the flat pageAddresses list for direct access.
     * Use with {@link #toColumnOffset(int)} for efficient batch operations.
     */
    public DirectLongList getPageAddresses() {
        return pageAddresses;
    }

    /**
     * Returns the flat pageSizes list for direct access.
     * Use with {@link #toColumnOffset(int)} for efficient batch operations.
     */
    public DirectLongList getPageSizes() {
        return pageSizes;
    }

    public DirectLongList getPageTops() {
        return pageTops;
    }

    public ParquetDecoder getParquetDecoder(int frameIndex) {
        return parquetDecoders.getQuick(frameIndex);
    }

    public int getParquetRowGroup(int frameIndex) {
        return parquetRowGroups.getQuick(frameIndex);
    }

    public int getParquetRowGroupHi(int frameIndex) {
        return parquetRowGroupHis.getQuick(frameIndex);
    }

    public int getParquetRowGroupLo(int frameIndex) {
        return parquetRowGroupLos.getQuick(frameIndex);
    }

    public long getIndexRowLo(int frameIndex) {
        return indexRowLos.getQuick(frameIndex);
    }

    public long getPartitionFrameState(int frameIndex) {
        return hasCustomFrames ? partitionFrameStates.getQuick(frameIndex) : 0;
    }

    public long getRowIdOffset(int frameIndex) {
        return rowIdOffsets.getQuick(frameIndex);
    }

    /**
     * Returns {@code true} if the frame at {@code frameIndex} carries any covered
     * (posting-index sidecar) columns; {@code false} for plain native and parquet
     * frames. This is a per-frame predicate — see {@link #hasCoveredFrames()} for
     * the cache-level flag.
     */
    public boolean isFrameCovered(int frameIndex) {
        return coveredColumns.getQuick(frameIndex) != null;
    }

    /**
     * Freeze every per-partition posting reader backing a covered frame, so that
     * {@link IndexReader#reloadConditionally()} becomes a no-op and the value /
     * sidecar mmaps stay stable while async workers iterate detached covering
     * cursors over them concurrently. Must be called once, AFTER the readers have
     * been positioned at the query txn and warmed (the eager production decode in
     * {@link #add} does both as a side effect of its full iteration) and BEFORE
     * any worker decode is dispatched. {@link #unfreezeCoveredReaders()} reverses
     * it at query teardown. {@code setFrozen} is idempotent, so the duplicate
     * reader entries multi-frame partitions produce are harmless.
     */
    public void freezeCoveredReaders() {
        if (!hasCoveredFrames) {
            return;
        }
        // Pass 1: ensure every covered reader's genLookup cache, sidecar prefix-sum
        // memo, and required sidecar mmaps are populated for its frame's key before
        // freezing. A concurrent write during multi-frame partition listing (e.g.
        // descending sub-frames or multi-interval scans) can trigger
        // reloadConditionally() and invalidate the cache built for an earlier frame
        // of the same partition.
        IndexReader prevReader = null;
        int prevKey = SymbolTable.VALUE_NOT_FOUND;
        int[] prevIncludes = null;
        for (int i = 0, n = coveredIndexReaders.size(); i < n; i++) {
            final IndexReader reader = coveredIndexReaders.getQuick(i);
            if (reader != null) {
                final int rawKey = coveredKeys.getQuick(i);
                final int[] includes = coveredIncludeIndices.getQuick(i);
                if (reader != prevReader || rawKey != prevKey || includes != prevIncludes) {
                    if (rawKey != SymbolTable.VALUE_NOT_FOUND) {
                        reader.prepareForFreeze(TableUtils.toIndexKey(rawKey), includes);
                    } else if (reader != prevReader) {
                        reader.prepareForFreeze(-1, includes);
                    }
                    prevReader = reader;
                    prevKey = rawKey;
                    prevIncludes = includes;
                }
            }
        }
        for (int i = 0, n = coveredIndexReaders.size(); i < n; i++) {
            final IndexReader reader = coveredIndexReaders.getQuick(i);
            if (reader != null) {
                reader.setFrozen(true);
            }
        }
    }

    /**
     * Unfreeze the covered posting readers frozen by {@link #freezeCoveredReaders()}
     * so later queries can reload them. Must run once all worker cursors over this
     * cache have finished (e.g. after the frame sequence has been awaited / the
     * vector aggregate done-latch has drained). A reader left frozen would make
     * its {@code reloadConditionally()} a permanent no-op and break the next
     * query against the same partition.
     */
    public void unfreezeCoveredReaders() {
        if (!hasCoveredFrames) {
            return;
        }
        for (int i = 0, n = coveredIndexReaders.size(); i < n; i++) {
            final IndexReader reader = coveredIndexReaders.getQuick(i);
            if (reader != null) {
                reader.setFrozen(false);
            }
        }
    }

    /**
     * Whether this cache holds at least one covered frame. Mirrors
     * {@link #hasDecodedFrames()}.
     */
    public boolean hasCoveredFrames() {
        return hasCoveredFrames;
    }

    public boolean hasDecodedFrames() {
        return hasDecodedFrames;
    }

    /**
     * Whether at least one cached frame reports an inexact row count. False for every
     * cache over plain native, parquet and covered frames, which lets consumers keep
     * their declared-count shortcuts without a per-frame check.
     */
    public boolean hasInexactFrames() {
        return hasInexactFrames;
    }

    /**
     * Whether column {@code col} of {@code frameIndex} is served from the
     * posting-index sidecar (matches {@code PageFrame#getColumnSource(col) ==
     * DataSource.COVERED} for the frame that was added). False for any column
     * of a non-covered frame.
     */
    public boolean isColumnCovered(int frameIndex, int col) {
        final boolean[] covered = coveredColumns.getQuick(frameIndex);
        return covered != null && covered[col];
    }

    public boolean isExternal() {
        return external;
    }

    /**
     * Whether the declared span of the frame is its exact decoded row count; see
     * {@link PageFrame#isExactRowCount()}.
     */
    public boolean isFrameRowCountExact(int frameIndex) {
        return frameRowCountLos.getQuick(frameIndex) == frameSizes.getQuick(frameIndex);
    }

    public boolean isVarSizeColumn(int columnIndex) {
        return ColumnType.isVarSize(columnTypes.getQuick(columnIndex));
    }

    public void of(
            @Transient RecordMetadata metadata,
            @Transient PageFrameCursor frameCursor
    ) {
        final boolean hasCustomFrames = frameCursor.hasCustomFrames();
        reopenLists(hasCustomFrames);
        // Reset frame-derived state and external flag.
        clear();

        this.columnCount = metadata.getColumnCount();
        columnTypes.clear();
        for (int columnIndex = 0; columnIndex < columnCount; columnIndex++) {
            columnTypes.add(metadata.getColumnType(columnIndex));
        }
        this.columnMapping.copyFrom(frameCursor.getColumnMapping());
        this.external = frameCursor.isExternal();
        this.hasCustomFrames = hasCustomFrames;
    }

    /**
     * Initializes this cache with the schema and flags of {@code source} without copying any
     * cached frames. Used by single-frame scratch caches that count frames without growing
     * the query's main address cache.
     */
    public void ofSchema(PageFrameAddressCache source) {
        reopenLists(source.hasCustomFrames);
        clear();

        this.columnCount = source.columnCount;
        this.columnTypes.clear();
        this.columnTypes.addAll(source.columnTypes);
        this.columnMapping.copyFrom(source.columnMapping);
        this.external = source.external;
        this.hasCustomFrames = source.hasCustomFrames;
    }

    private void reopenLists(boolean hasCustomFrames) {
        // Reopen off-heap lists atomically: reopen() can trip the memory limit, so if a
        // later one fails, close the ones already reopened. A caller that propagates the
        // failure without ever reaching close() then leaks nothing.
        try {
            pageAddresses.reopen();
            pageSizes.reopen();
            if (hasCustomFrames) {
                pageTops.reopen();
            } else {
                pageTops.close();
            }
            auxPageAddresses.reopen();
            auxPageSizes.reopen();
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    public void setMemoryTracker(@Nullable MemoryTracker tracker) {
        pageAddresses.setMemoryTracker(tracker);
        pageSizes.setMemoryTracker(tracker);
        pageTops.setMemoryTracker(tracker);
        auxPageAddresses.setMemoryTracker(tracker);
        auxPageSizes.setMemoryTracker(tracker);
    }

    /**
     * Converts a frame index to an offset into the flat column arrays.
     * Usage: {@code cache.getPageAddresses().getQuick(cache.toColumnOffset(frameIndex) + columnIndex)}
     */
    public int toColumnOffset(int frameIndex) {
        return frameIndex * columnCount;
    }

    /**
     * Updates column addresses and parquet decoder for an existing frame entry.
     * Called during lazy partition opening to patch zero-address skeleton entries
     * with real mmap addresses. The row-group fields are also patched because a
     * skeleton native frame has no partition-decoder window until its partition is open.
     */
    public void updateAddresses(int frameIndex, @Transient PageFrame frame) {
        // Validate before patching anything, as in store().
        final long frameSize = frameSizes.getQuick(frameIndex);
        final long partitionFrameState = hasCustomFrames ? frame.getPartitionFrameState() : 0;
        final int parquetRowGroup = frame.getParquetRowGroup();
        final boolean customDecode = parquetRowGroup >= 0
                && partitionFrameState != 0
                && PartitionFrameState.requiresMaterialization(partitionFrameState, parquetRowGroup);
        final long rowCountLo = rowCountLo(frame, frameSize, customDecode);
        final int keyPageCount = checkDedupKeyPageCount(frame);

        // An uninitialized frame (see TimeFrameCursorImpl) is added before its partition is opened, when
        // the piece shift is not known yet; the real frame carries it.
        indexRowLos.setQuick(frameIndex, frame.getIndexRowLo());
        final int offset = frameIndex * columnCount;
        if (frame.getFormat() == PartitionFormat.NATIVE) {
            for (int columnIndex = 0; columnIndex < columnCount; columnIndex++) {
                pageAddresses.set(offset + columnIndex, frame.getPageAddress(columnIndex));
                pageSizes.set(offset + columnIndex, frame.getPageSize(columnIndex));
                if (hasCustomFrames) {
                    pageTops.set(offset + columnIndex, frame.getPageTop(columnIndex));
                }
                if (ColumnType.isVarSize(columnTypes.getQuick(columnIndex))) {
                    auxPageAddresses.set(offset + columnIndex, frame.getAuxPageAddress(columnIndex));
                    auxPageSizes.set(offset + columnIndex, frame.getAuxPageSize(columnIndex));
                }
            }
            if (hasCustomFrames) {
                designatedTimestampPageAddresses.setQuick(frameIndex, frame.getDesignatedTimestampPageAddress());
                designatedTimestampPageSizes.setQuick(frameIndex, frame.getDesignatedTimestampPageSize());
                designatedTimestampPageTops.setQuick(frameIndex, frame.getDesignatedTimestampPageTop());
            }
        } else {
            parquetDecoders.setQuick(frameIndex, frame.getParquetDecoder());
        }
        if (hasCustomFrames) {
            partitionFrameStates.setQuick(frameIndex, partitionFrameState);
            setDedupKeyPages(frameIndex, frame, keyPageCount);
        }
        parquetRowGroups.setQuick(frameIndex, parquetRowGroup);
        parquetRowGroupLos.setQuick(frameIndex, frame.getParquetRowGroupLo());
        parquetRowGroupHis.setQuick(frameIndex, frame.getParquetRowGroupHi());
        if (customDecode) {
            hasDecodedFrames = true;
        }
        frameRowCountLos.setQuick(frameIndex, rowCountLo);
        if (rowCountLo != frameSize) {
            hasInexactFrames = true;
        }
    }

    private int checkDedupKeyPageCount(@Transient PageFrame frame) {
        if (!hasCustomFrames) {
            return 0;
        }
        final int count = frame.getDedupKeyPageCount();
        if (count < 0) {
            throw CairoException.critical(0)
                    .put("invalid page frame dedup key page count [actual=").put(count).put(']');
        }
        return count;
    }

    /**
     * Writes the frame's addresses and structure into the {@code frameIndex} slot, either appending a new
     * slot ({@code append}) or overwriting the one a previous scan pass left there.
     */
    // Validates the frame's row-count bounds and returns the lower one: the hi bound must be
    // the declared span and the lo bound must sit within [0, hi]. Only a frame that goes
    // through a custom (partition-state) decode can be inexact, because that is the one path
    // able to report how many rows it actually produced; a native, plain parquet or covered
    // frame is served as is and must declare its exact span. Anything else is a broken frame
    // producer, which must fail loud rather than feed consumers an impossible or unverifiable
    // estimate. Pure validation: the caller records the result once every other check passed.
    private long rowCountLo(@Transient PageFrame frame, long frameSize, boolean customDecode) {
        final long hi = frame.getRowCountHi();
        final long lo = frame.getRowCountLo();
        if (hi != frameSize || lo < 0 || lo > hi) {
            throw CairoException.critical(0)
                    .put("invalid page frame row count bounds [lo=").put(lo)
                    .put(", hi=").put(hi)
                    .put(", declared=").put(frameSize)
                    .put(']');
        }
        if (lo != hi && !customDecode) {
            throw CairoException.critical(0)
                    .put("page frame without a custom decode cannot report an inexact row count [lo=").put(lo)
                    .put(", hi=").put(hi)
                    .put(']');
        }
        return lo;
    }

    // Overwrites the dedup key pages of an existing frame slot, reusing its region when the
    // page count is unchanged and appending a new one otherwise.
    private void setDedupKeyPages(int frameIndex, @Transient PageFrame frame, int keyPageCount) {
        final int keyOffset;
        if (keyPageCount == dedupKeyPageCounts.getQuick(frameIndex)) {
            keyOffset = dedupKeyPageOffsets.getQuick(frameIndex);
        } else {
            keyOffset = dedupKeyPages.size();
            dedupKeyPages.setPos(keyOffset + keyPageCount * PageFrame.DEDUP_KEY_PAGE_CELLS);
            dedupKeyPageOffsets.setQuick(frameIndex, keyOffset);
            dedupKeyPageCounts.setQuick(frameIndex, keyPageCount);
        }
        for (int key = 0; key < keyPageCount; key++) {
            for (int cell = 0; cell < PageFrame.DEDUP_KEY_PAGE_CELLS; cell++) {
                dedupKeyPages.setQuick(keyOffset + key * PageFrame.DEDUP_KEY_PAGE_CELLS + cell, frame.getDedupKeyPage(key, cell));
            }
        }
    }

    private void store(int frameIndex, @Transient PageFrame frame, boolean append) {
        // Validate the row-count bounds before touching any list: a rejected frame must leave
        // the parallel per-frame lists in step, or the next add() for this index would find a
        // half-filed entry and silently skip the frame.
        final long frameSize = frame.getPartitionHi() - frame.getPartitionLo();
        final long partitionFrameState = hasCustomFrames ? frame.getPartitionFrameState() : 0;
        final int parquetRowGroup = frame.getParquetRowGroup();
        final boolean customDecode = parquetRowGroup >= 0
                && partitionFrameState != 0
                && PartitionFrameState.requiresMaterialization(partitionFrameState, parquetRowGroup);
        final long rowCountLo = rowCountLo(frame, frameSize, customDecode);
        final int keyPageCount = checkDedupKeyPageCount(frame);

        final int offset = frameIndex * columnCount;
        // Covered-frame stash (mirrors the parquet stash below) built in the SAME pass as the
        // native page addresses, so a plain (non-covered) frame pays no second per-column loop.
        // A covered frame always reports NATIVE, so only the native branch can populate this; for
        // a parquet (or any non-covered) frame covered stays null and we store sentinels below.
        boolean[] covered = null;
        int[] columnInclude = null;
        final byte format = frame.getFormat();
        if (format == PartitionFormat.NATIVE) {
            for (int columnIndex = 0; columnIndex < columnCount; columnIndex++) {
                final long auxAddress;
                final long auxSize;
                if (ColumnType.isVarSize(columnTypes.getQuick(columnIndex))) {
                    auxAddress = frame.getAuxPageAddress(columnIndex);
                    auxSize = frame.getAuxPageSize(columnIndex);
                } else {
                    auxAddress = 0;
                    auxSize = 0;
                }
                if (append) {
                    pageAddresses.add(frame.getPageAddress(columnIndex));
                    if (hasCustomFrames) {
                        pageTops.add(frame.getPageTop(columnIndex));
                    }
                    pageSizes.add(frame.getPageSize(columnIndex));
                    auxPageAddresses.add(auxAddress);
                    auxPageSizes.add(auxSize);
                } else {
                    pageAddresses.set(offset + columnIndex, frame.getPageAddress(columnIndex));
                    if (hasCustomFrames) {
                        pageTops.set(offset + columnIndex, frame.getPageTop(columnIndex));
                    }
                    pageSizes.set(offset + columnIndex, frame.getPageSize(columnIndex));
                    auxPageAddresses.set(offset + columnIndex, auxAddress);
                    auxPageSizes.set(offset + columnIndex, auxSize);
                }
                if (frame.getColumnSource(columnIndex) == DataSource.COVERED) {
                    if (covered == null) {
                        covered = new boolean[columnCount];
                        columnInclude = new int[columnCount];
                        Arrays.fill(columnInclude, -1);
                    }
                    covered[columnIndex] = true;
                    columnInclude[columnIndex] = frame.getCoveredIncludeIndex(columnIndex);
                }
            }
        } else {
            // For parquet frames, we still need to reserve space in flat arrays
            // to maintain consistent indexing, but values will be unused.
            for (int columnIndex = 0; columnIndex < columnCount; columnIndex++) {
                if (append) {
                    pageAddresses.add(0);
                    if (hasCustomFrames) {
                        pageTops.add(0);
                    }
                    pageSizes.add(0);
                    auxPageAddresses.add(0);
                    auxPageSizes.add(0);
                } else {
                    pageAddresses.set(offset + columnIndex, 0);
                    if (hasCustomFrames) {
                        pageTops.set(offset + columnIndex, 0);
                    }
                    pageSizes.set(offset + columnIndex, 0);
                    auxPageAddresses.set(offset + columnIndex, 0);
                    auxPageSizes.set(offset + columnIndex, 0);
                }
            }
            hasDecodedFrames = true;
        }

        // Defensive consistency check: a covering frame produces its per-column
        // DataSource.COVERED flags and its per-frame covered accessors together, so the
        // two must agree. A future PageFrame wrapper that delegates some but not all of
        // the covered accessors (the realistic failure mode) would otherwise silently
        // record the frame as non-covered (or half-covered) here, no-op'ing the worker
        // covered-decode arm and producing wrong/NULL columns with no error. -ea is on in
        // all tests + CI, so this turns that silent corruption into a loud failure.
        assert coveredMetadataConsistent(frame, covered, format);

        if (customDecode) {
            hasDecodedFrames = true;
        }
        if (rowCountLo != frameSize) {
            hasInexactFrames = true;
        }
        final ParquetDecoder decoder = frame.getParquetDecoder();
        // a partition's decoder may read its data file on demand, and is open once it holds the metadata
        assert format != PartitionFormat.PARQUET || decoder != null
                && (decoder.getFileSize() > 0 || decoder instanceof ParquetPartitionDecoder partition && partition.getParquetMetaSize() > 0);
        final long rowIdOffset = Rows.toRowID(frame.getPartitionIndex(), frame.getPartitionLo());
        // Covered-frame stash populated in the native pass above. Single-key covered frames are
        // metadata-only at production (CoveringPageFrameCursor#finalizeFrame emits PLACEHOLDER
        // zero addresses), so those flat entries are 0 and the worker covered arm
        // (PageFrameMemoryPool#patchCoveredFrameMemory) re-decodes and rebinds; multi-key
        // (VALUE_NOT_FOUND) covered frames carry real eager addresses the worker arm leaves alone.
        final int coveredKey = covered != null ? frame.getCoveredKey() : SymbolTable.VALUE_NOT_FOUND;
        final long coveredRowLo = covered != null ? frame.getCoveredRowLo() : -1;
        final long coveredRowHi = covered != null ? frame.getCoveredRowHi() : -1;
        final int[] coveredIncludes = covered != null ? frame.getCoveredIncludeIndices() : null;
        // The covered frame carries a single per-partition posting reader;
        // column/direction are advisory (see CoveringPageFrame#getIndexReader).
        final IndexReader coveredReader = covered != null ? frame.getIndexReader(0, IndexReader.DIR_FORWARD) : null;
        if (covered != null) {
            hasCoveredFrames = true;
        }

        if (append) {
            if (hasCustomFrames) {
                designatedTimestampPageAddresses.add(frame.getDesignatedTimestampPageAddress());
                designatedTimestampPageSizes.add(frame.getDesignatedTimestampPageSize());
                designatedTimestampPageTops.add(frame.getDesignatedTimestampPageTop());
                partitionFrameStates.add(partitionFrameState);
                dedupKeyPageCounts.add(keyPageCount);
                dedupKeyPageOffsets.add(dedupKeyPages.size());
                for (int key = 0; key < keyPageCount; key++) {
                    for (int cell = 0; cell < PageFrame.DEDUP_KEY_PAGE_CELLS; cell++) {
                        dedupKeyPages.add(frame.getDedupKeyPage(key, cell));
                    }
                }
            }
            frameSizes.add(frameSize);
            frameRowCountLos.add(rowCountLo);
            frameFormats.add(format);
            parquetDecoders.add(decoder);
            parquetRowGroups.add(frame.getParquetRowGroup());
            parquetRowGroupLos.add(frame.getParquetRowGroupLo());
            parquetRowGroupHis.add(frame.getParquetRowGroupHi());
            rowIdOffsets.add(rowIdOffset);
            indexRowLos.add(frame.getIndexRowLo());
            coveredColumns.add(covered);
            coveredColumnIncludes.add(columnInclude);
            coveredKeys.add(coveredKey);
            coveredRowLos.add(coveredRowLo);
            coveredRowHis.add(coveredRowHi);
            coveredIncludeIndices.add(coveredIncludes);
            coveredIndexReaders.add(coveredReader);
        } else {
            if (hasCustomFrames) {
                designatedTimestampPageAddresses.setQuick(frameIndex, frame.getDesignatedTimestampPageAddress());
                designatedTimestampPageSizes.setQuick(frameIndex, frame.getDesignatedTimestampPageSize());
                designatedTimestampPageTops.setQuick(frameIndex, frame.getDesignatedTimestampPageTop());
                partitionFrameStates.setQuick(frameIndex, partitionFrameState);
                setDedupKeyPages(frameIndex, frame, keyPageCount);
            }
            frameSizes.setQuick(frameIndex, frameSize);
            frameRowCountLos.setQuick(frameIndex, rowCountLo);
            frameFormats.setQuick(frameIndex, format);
            parquetDecoders.setQuick(frameIndex, decoder);
            parquetRowGroups.setQuick(frameIndex, frame.getParquetRowGroup());
            parquetRowGroupLos.setQuick(frameIndex, frame.getParquetRowGroupLo());
            parquetRowGroupHis.setQuick(frameIndex, frame.getParquetRowGroupHi());
            rowIdOffsets.setQuick(frameIndex, rowIdOffset);
            indexRowLos.setQuick(frameIndex, frame.getIndexRowLo());
            coveredColumns.setQuick(frameIndex, covered);
            coveredColumnIncludes.setQuick(frameIndex, columnInclude);
            coveredKeys.setQuick(frameIndex, coveredKey);
            coveredRowLos.setQuick(frameIndex, coveredRowLo);
            coveredRowHis.setQuick(frameIndex, coveredRowHi);
            coveredIncludeIndices.setQuick(frameIndex, coveredIncludes);
            coveredIndexReaders.setQuick(frameIndex, coveredReader);
        }
    }
}
