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
import io.questdb.griffin.engine.table.parquet.ParquetFileDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.std.DirectIntList;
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
    // Maps column ID (field_id / writer index) to parquet column index.
    // Rebuilt each time openParquet() encounters a new file.
    private final IntIntHashMap columnIdToParquetIdx = new IntIntHashMap(16);
    private final CairoConfiguration configuration;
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
        projection = null;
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
        this.isExternal = isExternal;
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
    }

    /**
     * The bytes of the decompressed pages that decoding rows {@code [rowLo, rowHi)} of row group {@code rowGroup} of the
     * file of {@code frameDecoder} would hold, see {@link ParquetDecoder#windowPageBytes}: of the projection, or of the
     * columns {@code columnIndexes} names, through {@code progress}, and with a {@code remainingProgress}, of the other
     * columns of the projection through it.
     */
    public long windowPageBytes(
            ParquetDecoder frameDecoder,
            @Nullable IntHashSet columnIndexes,
            int rowGroup,
            int rowLo,
            int rowHi,
            ParquetDecodeProgress progress,
            @Nullable ParquetDecodeProgress remainingProgress,
            @Nullable MemoryTracker memoryTracker
    ) {
        final long allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, memoryTracker);
        openParquet(frameDecoder, columnIndexes);
        try {
            long bytes = activeDecoder.windowPageBytes(allocator, parquetColumns, rowGroup, rowLo, rowHi, progress);
            if (remainingProgress != null) {
                // the remaining columns are those the columns a filter reads first leave out
                assert columnIndexes != null;
                openParquet(frameDecoder, columnIndexes, false, true);
                bytes += activeDecoder.windowPageBytes(allocator, parquetColumns, rowGroup, rowLo, rowHi, remainingProgress);
            }
            return bytes;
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
        hasFullProjectionMap = false;
        hasTypeCasts = false;
        parquetColumns.clear();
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
            if (activeDecoder != parquetMetaDecoder || parquetMetaDecoder.getParquetMetaAddr() != parquetMetaFrame.getParquetMetaAddr()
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
            final ParquetFileDecoder legacyFrame = (ParquetFileDecoder) frameDecoder;
            if (legacyDecoder == null) {
                legacyDecoder = new ParquetFileDecoder();
            }
            if (activeDecoder != legacyDecoder || legacyDecoder.getFileAddr() != legacyFrame.getFileAddr()
                    || legacyDecoder.getFileSize() != legacyFrame.getFileSize()) {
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
