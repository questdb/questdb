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
import io.questdb.griffin.engine.table.parquet.ParquetDecodeProgress;
import io.questdb.griffin.engine.table.parquet.ParquetDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetDictionaryFilter;
import io.questdb.griffin.engine.table.parquet.ParquetFileDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * Maps the query columns of Parquet frames to the decode slots of their files, which {@link ParquetFrameBuffers}
 * decode, and decodes through decoders of its own that it opens on the file of each frame it activates: a frame's
 * decoder belongs to the frame's cursor, so each resolver decodes through copies of it. The query columns, their types
 * and the projection are borrowed from the owner, see {@link #of}.
 * <p>
 * Like the decoders it holds, the resolver is thread-unsafe.
 */
public class ParquetColumnResolver implements QuietCloseable {
    // Per-slot bitset telling Rust which slots in parquetColumns may decode in aux-only mode.
    // Lazily opened only when auxOnlyColumns is non-empty.
    private final DirectLongList auxOnlyColumnWords = new DirectLongList(1, MemoryTag.NATIVE_DEFAULT, true);
    // Maps column ID (field_id / writer index) to parquet column index.
    // Rebuilt each time openParquet() encounters a new file.
    private final IntIntHashMap columnIdToParquetIdx = new IntIntHashMap(16);
    private final CairoConfiguration configuration;
    // Per-slot bitset telling Rust which slots in parquetColumns may emit LAYOUT_DICT codes.
    // Lazily opened only when dictColumns is non-empty.
    private final DirectLongList dictColumnWords = new DirectLongList(1, MemoryTag.NATIVE_DEFAULT, true);
    // Contains [parquet_column_index, column_type] pairs.
    // Each parquet column appears at most once even when multiple query
    // columns reference it (a SelectedRecord projection can list the same
    // base column twice). decode() iterates the query column mapping and
    // looks up the slot via parquetIdxToDecodeSlot.
    private final DirectIntList parquetColumns = new DirectIntList(32, MemoryTag.NATIVE_DEFAULT, true);
    // Maps parquet column index to its slot in parquetColumns / decoded
    // buffers. -1 when the parquet column is not part of the current
    // decode pass (excluded from the include/exclude filter, or absent
    // from the parquet file because it was added later).
    private final IntIntHashMap parquetIdxToDecodeSlot = new IntIntHashMap(16);
    private final IntList queryToSlot = new IntList(16);
    // Per-column source type tag for fixed-to-var type-cast columns.
    // Indexed by query column index; -1 means no type cast.
    private final IntList sourceColumnTypes = new IntList();
    private ParquetDecoder activeDecoder;
    private ColumnMapping columnMapping;
    private IntList columnTypes;
    // True while parquetColumns/queryToSlot hold the mapping of the
    // projection, every column without one, for the active decoder's file,
    // letting openParquet(ParquetDecoder) skip the rebuild on every subsequent frame of
    // the same file. The projection stays fixed between of() calls, and of()
    // clears this flag, so the memoized mapping always matches it.
    private boolean hasFullProjectionMap;
    private boolean hasTypeCasts;
    private boolean isExternal;
    // Created lazily on the first parquet frame of a file without a parquet meta, so a resolver of native frames
    // makes none.
    private ParquetFileDecoder legacyDecoder;
    // Created lazily on the first parquet frame so the configuration's decoder factory is fully wired.
    private ParquetPartitionDecoder parquetMetaDecoder;
    // The query columns that may decode in aux-only mode (16-byte aux headers without payload), or null.
    // Borrowed from the owner, never changed.
    private @Nullable IntHashSet auxOnlyColumns;
    // The query columns that may decode directly into dictionary codes (LAYOUT_DICT), or null.
    // Borrowed from the owner, never changed.
    private @Nullable IntHashSet dictColumns;
    // The query columns that a Parquet frame resolves and decodes, or null for every column. Borrowed from the owner,
    // never changed.
    private @Nullable IntHashSet projection;

    public ParquetColumnResolver(CairoConfiguration configuration) {
        this.configuration = configuration;
    }

    /**
     * Lets the resolver's partition decoder classify {@code failure}, a failure of a decode through it.
     */
    public void classifyReadFailure(Throwable failure) {
        if (activeDecoder instanceof ParquetPartitionDecoder partition) {
            partition.classifyReadFailure(failure);
        }
    }

    /**
     * Closes the decoders and frees the mapping, which the next activation opens again, and forgets the projection.
     */
    @Override
    public void close() {
        Misc.free(parquetMetaDecoder);
        Misc.free(legacyDecoder);
        activeDecoder = null;
        Misc.free(parquetColumns);
        Misc.free(auxOnlyColumnWords);
        Misc.free(dictColumnWords);
        auxOnlyColumns = null;
        dictColumns = null;
        projection = null;
    }

    /**
     * Tests the conjuncts of a filter over the query columns for rows {@code [rowLo, rowHi)} of row group {@code rowGroup}
     * of the file of {@code frameDecoder} on the dictionaries of its columns, see
     * {@link ParquetDecoder#filterByDictionaries}. A column that Java converts once it decoded is of no use to the test.
     */
    public boolean filterByDictionaries(ParquetDecoder frameDecoder, ParquetDictionaryFilter filter, long state, long share, int rowGroup, int rowLo, int rowHi,
                                        ParquetDecodeProgress progress) {
        return filterByDictionaries(frameDecoder, filter, null, state, share, rowGroup, rowLo, rowHi, progress);
    }

    /**
     * Tests the conjuncts of a filter over the query columns for rows {@code [rowLo, rowHi)} of row group {@code rowGroup}
     * of the file of {@code frameDecoder} on the dictionaries of its columns, see
     * {@link ParquetDecoder#filterByDictionaries}. Columns omitted from {@code consumedColumns} are not read by stages
     * after the filter, so their decompressed dictionary and data pages are discarded once the filter decides all rows.
     */
    public boolean filterByDictionaries(ParquetDecoder frameDecoder, ParquetDictionaryFilter filter, @Nullable IntHashSet consumedColumns, long state, long share,
                                        int rowGroup, int rowLo, int rowHi, ParquetDecodeProgress progress) {
        return filterByDictionaries(frameDecoder, filter, consumedColumns, state, share, rowGroup, rowLo, rowHi, progress, 0, -1);
    }

    public boolean filterByDictionaries(ParquetDecoder frameDecoder, ParquetDictionaryFilter filter, @Nullable IntHashSet consumedColumns, long state, long share,
                                        int rowGroup, int rowLo, int rowHi, ParquetDecodeProgress progress, long initialKeptAddr, int initialKeptCount) {
        openParquet(frameDecoder);
        populateDictionaryColumns(filter, consumedColumns);
        try {
            return activeDecoder.filterByDictionaries(filter, state, share, rowGroup, rowLo, rowHi, progress, initialKeptAddr, initialKeptCount);
        } catch (Throwable th) {
            classifyReadFailure(th);
            throw th;
        }
    }

    /**
     * Tests dynamic runtime filters registered on {@code filter} against the RLE dictionaries of rows
     * {@code [rowLo, rowHi)} of {@code rowGroup}.
     */
    public boolean filterByDictionariesRf(ParquetDecoder frameDecoder, ParquetDictionaryFilter filter, @Nullable IntHashSet consumedColumns,
                                          int rowGroup, int rowLo, int rowHi, ParquetDecodeProgress progress) {
        openParquet(frameDecoder);
        populateDictionaryColumns(filter, consumedColumns);
        try {
            return activeDecoder.filterByDictionariesRf(filter, rowGroup, rowLo, rowHi, progress);
        } catch (Throwable th) {
            classifyReadFailure(th);
            throw th;
        }
    }

    private void populateDictionaryColumns(ParquetDictionaryFilter filter, @Nullable IntHashSet consumedColumns) {
        filter.clearColumns();
        final int n = queryToSlot.size();
        for (int i = 0; i < n; i++) {
            final int slot = queryToSlot.getQuick(i);
            if (slot < 0) {
                filter.addColumn(ParquetDictionaryFilter.COLUMN_ABSENT, columnTypes.getQuick(i));
            } else {
                filter.addColumn(sourceColumnTypes.getQuick(i) == -1 ? parquetColumns.get(2L * slot) : ParquetDictionaryFilter.COLUMN_UNUSABLE,
                        parquetColumns.get(2L * slot + 1));
            }
        }
        filter.setConsumedColumns(consumedColumns, n);
    }

    /**
     * The query columns: those of the {@link ColumnMapping} the resolver resolves.
     */
    public int getColumnCount() {
        return columnTypes.size();
    }

    /**
     * The source type of each query column the last mapping converts lazily, see
     * {@link PageFrameMemory#getSourceColumnType}, -1 for the others.
     */
    public IntList getSourceColumnTypes() {
        return sourceColumnTypes;
    }

    public boolean hasTypeCasts() {
        return hasTypeCasts;
    }

    /**
     * Adds the file column indexes of the last {@link #openParquet} or {@link #listMissing} call into {@code target}.
     */
    public void addActiveFileColumns(IntHashSet target) {
        for (long i = 0, n = parquetColumns.size(); i < n; i += 2) {
            target.add(parquetColumns.get(i));
        }
    }

    /**
     * Number of active file columns resolved by the last {@link #openParquet} or {@link #listMissing} call.
     */
    public int getActiveFileColumnCount() {
        return (int) (parquetColumns.size() >>> 1);
    }

    /**
     * File column index at slot {@code index} of the last {@link #openParquet} or {@link #listMissing} call.
     */
    public int getActiveFileColumn(int index) {
        return parquetColumns.get(2L * index);
    }

    /**
     * Returns the sum of compressed bytes of {@code columnIndexes} (or every projected column when null) in
     * {@code rowGroup} of {@code frameDecoder} without performing I/O, or {@code -1} when unavailable.
     */
    public long compressedColumnBytes(ParquetDecoder frameDecoder, @Nullable IntHashSet columnIndexes, int rowGroup) {
        openParquet(frameDecoder, columnIndexes);
        if (activeDecoder == null) {
            return -1L;
        }
        try {
            return activeDecoder.getRowGroupColumnsCompressedBytes(rowGroup, parquetColumns);
        } catch (Throwable th) {
            classifyReadFailure(th);
            throw th;
        }
    }

    /**
     * Adds to {@code target} the columns of the file of {@code frameDecoder}, by their indexes there, that the query columns
     * {@code columnIndexes} read, or every query column when null.
     */
    public void listFileColumns(ParquetDecoder frameDecoder, @Nullable IntHashSet columnIndexes, IntHashSet target) {
        openParquet(frameDecoder, columnIndexes);
        addActiveFileColumns(target);
    }

    /**
     * Has the reader of the file of {@code frameDecoder}, which is not mapped, learn what it has to read before a decode of
     * rows {@code [rowLo, rowHi)} of row group {@code rowGroup}, or of the {@code rowCount} rows among them at
     * {@code rowsAddr} unless 0, see {@link ParquetPartitionDecoder#listMissing}: of the projection when
     * {@code columnIndexes} is null, and otherwise of the columns it names, or of the others unless {@code isInclude}.
     */
    public void listMissing(
            ParquetDecoder frameDecoder,
            @Nullable IntHashSet columnIndexes,
            boolean isInclude,
            int rowGroup,
            int rowLo,
            int rowHi,
            long rowsAddr,
            long rowCount,
            ParquetDecodeProgress progress,
            @Nullable MemoryTracker memoryTracker
    ) {
        if (columnIndexes == null) {
            openParquet(frameDecoder);
        } else {
            openParquet(frameDecoder, columnIndexes, isInclude, true);
        }
        if (activeDecoder == null) {
            throw CairoException.critical(0).put("missing parquet decoder for explicit read");
        }
        final DirectLongList auxOnlyWords = getAuxOnlyColumnWords();
        if (auxOnlyWords != null) {
            activeDecoder.setAuxOnlyColumns(auxOnlyWords);
        }
        try {
            activeDecoder.listMissing(Unsafe.getNativeAllocator(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, memoryTracker), parquetColumns,
                    rowGroup, rowLo, rowHi, rowsAddr, rowCount, progress);
        } catch (Throwable th) {
            classifyReadFailure(th);
            throw th;
        } finally {
            if (auxOnlyWords != null) {
                activeDecoder.setAuxOnlyColumns(null);
            }
        }
    }

    /**
     * Binds the resolver to the query columns of {@code columnMapping}, of types {@code columnTypes}, and limits what a
     * frame resolves to the columns of {@code projection}, or every column when null. The resolver borrows all three
     * and closes the decoders of an earlier query.
     */
    public void of(ColumnMapping columnMapping, IntList columnTypes, @Nullable IntHashSet projection) {
        of(columnMapping, columnTypes, projection, false);
    }

    public void of(ColumnMapping columnMapping, IntList columnTypes, @Nullable IntHashSet projection, boolean isExternal) {
        Misc.free(parquetMetaDecoder);
        Misc.free(legacyDecoder);
        activeDecoder = null;
        hasFullProjectionMap = false;
        this.columnMapping = columnMapping;
        this.columnTypes = columnTypes;
        this.projection = projection;
        this.auxOnlyColumns = null;
        this.dictColumns = null;
        this.isExternal = isExternal;
    }

    public void setAuxOnlyColumns(@Nullable IntHashSet auxOnlyColumns) {
        if (this.auxOnlyColumns != auxOnlyColumns) {
            this.auxOnlyColumns = auxOnlyColumns;
            hasFullProjectionMap = false;
        }
    }

    public void setDictColumns(@Nullable IntHashSet dictColumns) {
        if (this.dictColumns != dictColumns) {
            this.dictColumns = dictColumns;
            hasFullProjectionMap = false;
        }
    }

    public void setExternal(boolean isExternal) {
        if (this.isExternal != isExternal) {
            this.isExternal = isExternal;
            hasFullProjectionMap = false;
            activeDecoder = null;
        }
    }

    /**
     * Activates {@code frameDecoder} and maps the columns of the projection, every column without one, to decode slots.
     */
    public void openParquet(ParquetDecoder frameDecoder) {
        activate(frameDecoder);
        if (hasFullProjectionMap) {
            return;
        }

        parquetColumns.reopen();
        parquetColumns.clear();
        auxOnlyColumnWords.clear();
        dictColumnWords.clear();
        parquetIdxToDecodeSlot.clear();

        final int readParquetColumnCount = columnMapping.getColumnCount();
        queryToSlot.setPos(readParquetColumnCount);
        for (int q = 0; q < readParquetColumnCount; q++) {
            queryToSlot.setQuick(q, -1);
        }
        sourceColumnTypes.setAll(readParquetColumnCount, -1);
        hasTypeCasts = false;
        final IntHashSet projection = this.projection;
        for (int i = 0; i < readParquetColumnCount; i++) {
            // A column outside the projection keeps no decode slot, so it stays at address 0 (NULL)
            // with no type cast.
            if (projection == null || projection.contains(i)) {
                resolveParquetColumn(i, activeDecoder);
            }
        }
        assert parquetColumns.size() % 2 == 0 : "parquetColumns must hold [parquetIdx, columnType] pairs";
        buildAuxOnlyColumnWords();
        buildDictColumnWords();
        hasFullProjectionMap = true;
    }

    public void openParquet(ParquetDecoder frameDecoder, @Nullable IntHashSet columnIndexes) {
        if (columnIndexes == null) {
            openParquet(frameDecoder);
        } else {
            openParquet(frameDecoder, columnIndexes, true, true);
        }
    }

    /**
     * Maps the columns {@code columnIndexes} names, or with {@code isInclude} false the others, to decode slots.
     * {@code isFresh} forgets the source types of the columns a mapping before mapped; without it the call adds the
     * columns to those of that mapping.
     */
    public void openParquet(ParquetDecoder frameDecoder, IntHashSet columnIndexes, boolean isInclude, boolean isFresh) {
        activate(frameDecoder);
        hasFullProjectionMap = false;

        parquetColumns.reopen();
        parquetColumns.clear();
        auxOnlyColumnWords.clear();
        dictColumnWords.clear();
        parquetIdxToDecodeSlot.clear();

        final int readParquetColumnCount = columnMapping.getColumnCount();
        queryToSlot.setPos(readParquetColumnCount);
        for (int q = 0; q < readParquetColumnCount; q++) {
            queryToSlot.setQuick(q, -1);
        }
        if (isFresh) {
            // First-pass navigation: start from a clean slate.
            sourceColumnTypes.setAll(readParquetColumnCount, -1);
            hasTypeCasts = false;
        }
        // isInclude=false is populateRemainingColumns: retain sourceColumnTypes / hasTypeCasts
        // set by the prior isInclude=true call so that lazy conversion metadata for filter
        // columns survives. Without this, PageFrameMemoryRecord re-snapshots a stale -1
        // for filter columns and reads VARCHAR_SLICE bytes as the target fixed type.
        final IntHashSet projection = this.projection;
        for (int i = 0; i < readParquetColumnCount; i++) {
            if (columnIndexes.contains(i) != isInclude || (projection != null && !projection.contains(i))) {
                continue;
            }
            resolveParquetColumn(i, activeDecoder);
        }
        assert parquetColumns.size() % 2 == 0 : "parquetColumns must hold [parquetIdx, columnType] pairs";
        buildAuxOnlyColumnWords();
        buildDictColumnWords();
    }

    /**
     * The bytes of the decompressed pages that decoding rows {@code [rowLo, rowHi)} of row group {@code rowGroup} of the
     * file of {@code frameDecoder} through {@code progress} would hold, see {@link ParquetDecoder#windowPageBytes}: of the
     * projection, or of the columns {@code columnIndexes} names.
     */
    public long windowPageBytes(
            ParquetDecoder frameDecoder,
            @Nullable IntHashSet columnIndexes,
            int rowGroup,
            int rowLo,
            int rowHi,
            ParquetDecodeProgress progress,
            @Nullable MemoryTracker memoryTracker
    ) {
        final long allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, memoryTracker);
        openParquet(frameDecoder, columnIndexes);
        try {
            return activeDecoder.windowPageBytes(allocator, parquetColumns, rowGroup, rowLo, rowHi, progress);
        } catch (Throwable th) {
            classifyReadFailure(th);
            throw th;
        }
    }

    /**
     * The decoder of the file of the frame the resolver activated last.
     */
    ParquetDecoder getActiveDecoder() {
        return activeDecoder;
    }

    DirectIntList getParquetColumns() {
        return parquetColumns;
    }

    @Nullable DirectLongList getAuxOnlyColumnWords() {
        return auxOnlyColumnWords.size() > 0 ? auxOnlyColumnWords : null;
    }

    @Nullable DirectLongList getDictColumnWords() {
        return dictColumnWords.size() > 0 ? dictColumnWords : null;
    }

    @Nullable IntHashSet getProjection() {
        return projection;
    }

    /**
     * The decode slot of query column {@code columnIndex} in the last mapping, or -1 when the mapping leaves it out.
     */
    int getQueryToSlot(int columnIndex) {
        return queryToSlot.getQuick(columnIndex);
    }

    int getQueryToSlotCount() {
        return queryToSlot.size();
    }

    /**
     * Releases a chunk lease that a decode through the resolver's partition decoder took, see
     * {@link ParquetDecoder#takeDecodeResource()}.
     */
    void releaseDecodeResource(long resource) {
        parquetMetaDecoder.releaseDecodeResource(resource);
    }

    /**
     * Closes the decoders and forgets the mapping and the borrowed query columns, keeping the containers for the next
     * {@link #of}.
     */
    void releaseQueryResources() {
        Misc.free(parquetMetaDecoder);
        Misc.free(legacyDecoder);
        activeDecoder = null;
        columnMapping = null;
        columnTypes = null;
        projection = null;
        auxOnlyColumns = null;
        dictColumns = null;
        hasFullProjectionMap = false;
        hasTypeCasts = false;
        parquetColumns.clear();
        auxOnlyColumnWords.clear();
        dictColumnWords.clear();
        parquetIdxToDecodeSlot.clear();
        columnIdToParquetIdx.clear();
        queryToSlot.clear();
        sourceColumnTypes.clear();
    }

    /**
     * Opens the resolver's own decoder on the file of {@code frameDecoder}, the decoder of a frame, unless it is the
     * active decoder and open on that file already. No decoder is active until the decoder opens and maps the ids of
     * the file's columns, so the activation after a failure opens it again; the partition decoder classifies a failure
     * to open as it does a failure of a decode, see {@link #classifyReadFailure}.
     */
    private void activate(ParquetDecoder frameDecoder) {
        if (frameDecoder instanceof ParquetPartitionDecoder parquetMetaFrame) {
            if (parquetMetaDecoder == null) {
                // Created lazily so the configuration's decoder factory is fully wired before first use.
                parquetMetaDecoder = configuration.newParquetPartitionDecoder();
            }
            if (activeDecoder != parquetMetaDecoder || !parquetMetaDecoder.isSamePageFrameBinding(parquetMetaFrame)) {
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
            final ParquetFileDecoder legacyFrame = (ParquetFileDecoder) frameDecoder;
            if (legacyDecoder == null) {
                legacyDecoder = new ParquetFileDecoder();
            }
            if (activeDecoder != legacyDecoder || !legacyDecoder.isSamePageFrameBinding(legacyFrame)) {
                activeDecoder = null;
                legacyDecoder.of(legacyFrame);
                buildColumnIdMap(legacyDecoder);
                activeDecoder = legacyDecoder;
            }
        }
    }

    // Returns the decode slot the parquet column maps to, adding a new slot
    // (and its [parquetIdx, decodeType] entry in parquetColumns) on first sight.
    // A repeated parquet column reuses the slot recorded by the first caller, so
    // its decodeType wins; resolveParquetColumn() relies on this de-duplication.
    private int addDecodeSlotIfAbsent(int parquetIdx, int decodeType) {
        final int slotKey = parquetIdxToDecodeSlot.keyIndex(parquetIdx);
        final int existingSlot = parquetIdxToDecodeSlot.valueAt(slotKey);
        if (existingSlot >= 0) {
            return existingSlot;
        }
        final int slot = (int) (parquetColumns.size() / 2);
        parquetIdxToDecodeSlot.putAt(slotKey, parquetIdx, slot);
        parquetColumns.add(parquetIdx);
        parquetColumns.add(decodeType);
        return slot;
    }

    private void buildAuxOnlyColumnWords() {
        auxOnlyColumnWords.clear();
        final IntHashSet auxOnlyColumns = this.auxOnlyColumns;
        final int slotCount = (int) (parquetColumns.size() >>> 1);
        if (auxOnlyColumns == null || auxOnlyColumns.size() == 0 || slotCount == 0) {
            return;
        }
        final int words = (slotCount + 63) >>> 6;
        boolean hasAny = false;
        for (int q = 0, n = queryToSlot.size(); q < n; q++) {
            final int slot = queryToSlot.getQuick(q);
            if (slot < 0 || !auxOnlyColumns.contains(q) || sourceColumnTypes.getQuick(q) != -1) {
                continue;
            }
            if (parquetColumns.get(2L * slot + 1) != ColumnType.VARCHAR_SLICE) {
                continue;
            }
            if (!hasAny) {
                auxOnlyColumnWords.reopen();
                auxOnlyColumnWords.setCapacity(words);
                auxOnlyColumnWords.zero();
                auxOnlyColumnWords.setPos(words);
                hasAny = true;
            }
            final int wordIdx = slot >>> 6;
            auxOnlyColumnWords.set(wordIdx, auxOnlyColumnWords.get(wordIdx) | (1L << (slot & 63)));
        }
        if (!hasAny) {
            return;
        }
        // If two query columns alias the same parquet slot and one needs full text, decode the slot in full.
        // Scan all projected query columns (even those outside a subset openParquet call) so a partial prefix
        // cached in DecodeProgress cannot collide with a full-text alias in another phase.
        final IntHashSet projection = this.projection;
        for (int q = 0, n = columnMapping.getColumnCount(); q < n; q++) {
            if (projection != null && !projection.contains(q)) {
                continue;
            }
            int slot = queryToSlot.getQuick(q);
            if (slot < 0) {
                final int writerIndex = columnMapping.getWriterIndex(q);
                int parquetIdx = columnIdToParquetIdx.get(writerIndex);
                if (parquetIdx < 0) {
                    final int origWriterIndex = columnMapping.getOriginalWriterIndex(q);
                    if (origWriterIndex >= 0 && origWriterIndex != writerIndex) {
                        parquetIdx = columnIdToParquetIdx.get(origWriterIndex);
                    }
                }
                if (parquetIdx >= 0) {
                    slot = parquetIdxToDecodeSlot.get(parquetIdx);
                }
            }
            if (slot >= 0 && (!auxOnlyColumns.contains(q)
                    || sourceColumnTypes.getQuick(q) != -1
                    || ColumnType.tagOf(columnTypes.getQuick(q)) != ColumnType.VARCHAR)) {
                final int wordIdx = slot >>> 6;
                auxOnlyColumnWords.set(wordIdx, auxOnlyColumnWords.get(wordIdx) & ~(1L << (slot & 63)));
            }
        }
        boolean hasAnyLeft = false;
        for (int w = 0; w < words; w++) {
            if (auxOnlyColumnWords.get(w) != 0) {
                hasAnyLeft = true;
                break;
            }
        }
        if (!hasAnyLeft) {
            auxOnlyColumnWords.clear();
        }
    }

    private void buildDictColumnWords() {
        dictColumnWords.clear();
        final IntHashSet dictColumns = this.dictColumns;
        final int slotCount = (int) (parquetColumns.size() >>> 1);
        if (dictColumns == null || dictColumns.size() == 0 || slotCount == 0) {
            return;
        }
        final int words = (slotCount + 63) >>> 6;
        boolean hasAny = false;
        for (int q = 0, n = queryToSlot.size(); q < n; q++) {
            final int slot = queryToSlot.getQuick(q);
            if (slot < 0 || !dictColumns.contains(q) || sourceColumnTypes.getQuick(q) != -1) {
                continue;
            }
            if (auxOnlyColumnWords.size() > (slot >>> 6)
                    && (auxOnlyColumnWords.get(slot >>> 6) & (1L << (slot & 63))) != 0) {
                continue;
            }
            if (parquetColumns.get(2L * slot + 1) != ColumnType.VARCHAR_SLICE) {
                continue;
            }
            if (!hasAny) {
                dictColumnWords.reopen();
                dictColumnWords.setCapacity(words);
                dictColumnWords.zero();
                dictColumnWords.setPos(words);
                hasAny = true;
            }
            final int wordIdx = slot >>> 6;
            dictColumnWords.set(wordIdx, dictColumnWords.get(wordIdx) | (1L << (slot & 63)));
        }
    }

    private void buildColumnIdMap(ParquetDecoder decoder) {
        final int parquetColumnCount = decoder.getColumnCount();
        columnIdToParquetIdx.clear();
        hasFullProjectionMap = false;
        for (int i = 0; i < parquetColumnCount; i++) {
            final int id = isExternal ? i : decoder.getColumnId(i);
            // External parquet files may have missing, partial, or duplicate field IDs;
            // key external files by positional index, and fall back to positional index when id < 0.
            columnIdToParquetIdx.put(id < 0 ? i : id, i);
        }
    }

    private void resolveParquetColumn(int i, ParquetDecoder parquetMetadata) {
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
                int targetType = columnTypes.getQuick(i);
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
            int columnType = columnTypes.getQuick(i);
            if (ColumnType.tagOf(columnType) == ColumnType.VARCHAR) {
                columnType = ColumnType.VARCHAR_SLICE;
            }
            queryToSlot.setQuick(i, addDecodeSlotIfAbsent(parquetIdx, columnType));
        }
        // Column missing from parquet (ADD COLUMN): stays at address 0 (NULL).
        // Repeated parquet column: decode once; remapColumns() fans the
        // buffer out to every query column that shares the parquet column.
    }
}
