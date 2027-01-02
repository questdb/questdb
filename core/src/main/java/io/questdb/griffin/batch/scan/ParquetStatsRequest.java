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

package io.questdb.griffin.batch.scan;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.engine.table.parquet.ParquetFileDecoder;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

import java.util.Arrays;

/**
 * Reusable request and exact-statistics accumulator for metadata-direct single-group Parquet
 * aggregations ({@code COUNT(*)}, {@code COUNT(col)}, {@code MIN(col)}, {@code MAX(col)}).
 * <p>
 * Supports both external Parquet files (via {@link ParquetFileDecoder#aggregateColumnStats})
 * and QuestDB {@code FORMAT PARQUET} tables (directly from in-memory {@code _pm} sidecar
 * metadata via {@link ParquetMetaFileReader} with zero JNI overhead).
 */
public final class ParquetStatsRequest implements QuietCloseable {
    public static final int NEED_COUNT = ParquetFileDecoder.STAT_NEED_COUNT;
    public static final int NEED_MAX = ParquetFileDecoder.STAT_NEED_MAX;
    public static final int NEED_MIN = ParquetFileDecoder.STAT_NEED_MIN;

    private static final long MILLIS_PER_DAY = 86_400_000L;
    private static final long[] POW10 = {
            1L,
            10L,
            100L,
            1_000L,
            10_000L,
            100_000L,
            1_000_000L,
            10_000_000L,
            100_000_000L,
            1_000_000_000L,
            10_000_000_000L,
            100_000_000_000L,
            1_000_000_000_000L,
            10_000_000_000_000L,
            100_000_000_000_000L,
            1_000_000_000_000_000L,
            10_000_000_000_000_000L,
            100_000_000_000_000_000L,
            1_000_000_000_000_000_000L
    };

    private final int columnCount;
    private final int[] columnTypes;
    private final int[] flags;
    private final boolean[] hasValue;
    private final int[] inputColumns;
    private final int[] mappedColumns;
    private final long[] maxBits;
    private final long[] minBits;
    private final long[] nonNullCounts;
    private @Nullable DirectIntList nativeRequests;
    private @Nullable DirectLongList nativeResults;
    private long totalRows;

    public ParquetStatsRequest(int[] inputColumns, int[] columnTypes, int[] flags) {
        assert inputColumns.length == columnTypes.length && inputColumns.length == flags.length;
        this.columnCount = inputColumns.length;
        this.inputColumns = inputColumns;
        this.columnTypes = columnTypes;
        this.flags = flags;
        this.mappedColumns = new int[columnCount];
        this.nonNullCounts = new long[columnCount];
        this.minBits = new long[columnCount];
        this.maxBits = new long[columnCount];
        this.hasValue = new boolean[columnCount];
    }

    @Override
    public void close() {
        Throwable failure = Misc.freeBestEffort(null, nativeRequests);
        nativeRequests = null;
        failure = Misc.freeBestEffort(failure, nativeResults);
        nativeResults = null;
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Folds exact per-row-group statistics from a single {@code FORMAT PARQUET} partition's
     * {@code _pm} metadata into this accumulator.
     *
     * @return {@code true} if every requested column satisfies all exactness and sentinel
     * invariants in this partition, or {@code false} to fall back to a full scan
     */
    public boolean foldPartitionMeta(
            ParquetMetaFileReader meta,
            TableReaderMetadata tableMetadata,
            @Nullable IntList scanColumnIndexes,
            long expectedPartitionRows
    ) {
        if (expectedPartitionRows < 0 || meta.getPartitionRowCount() != expectedPartitionRows) {
            return false;
        }
        final long nextTotalRows = totalRows + expectedPartitionRows;
        if (nextTotalRows < totalRows) {
            return false;
        }
        if (expectedPartitionRows == 0) {
            return verifyTableColumns(tableMetadata, scanColumnIndexes);
        }
        final int rgCount = meta.getRowGroupCount();
        final boolean isWrittenByQdb = meta.isWrittenByQuestDB();
        final int tableColCount = tableMetadata.getColumnCount();

        for (int i = 0; i < columnCount; i++) {
            final int tableCol = resolveTableColumn(mappedColumns[i], scanColumnIndexes);
            if (tableCol < 0 || tableCol >= tableColCount) {
                return false;
            }
            final int expectedType = columnTypes[i];
            if (ColumnType.setDesignatedTimestampBit(tableMetadata.getColumnType(tableCol), false) != expectedType) {
                return false;
            }
            int pqCol = meta.getColumnIndexById(tableMetadata.getWriterIndex(tableCol));
            if (pqCol < 0) {
                pqCol = meta.getColumnIndexById(tableMetadata.getColumnMetadata(tableCol).getOriginalWriterIndex());
            }
            final int colFlags = flags[i];
            final boolean needExtrema = (colFlags & (NEED_MIN | NEED_MAX)) != 0;
            final boolean needCount = (colFlags & NEED_COUNT) != 0;
            final int tag = ColumnType.tagOf(expectedType);
            final boolean isNullFree = isNullFreeTag(tag);

            if (pqCol < 0) {
                // Column did not exist when this partition was written (ALTER TABLE ADD COLUMN).
                // Nullable columns decode entirely as NULL (0 non-nulls, skipped by MIN/MAX);
                // non-nullable columns decode as 0/false, so bail out cleanly.
                if (isNullFree) {
                    return false;
                }
                continue;
            }
            if (ColumnType.setDesignatedTimestampBit(meta.getColumnType(pqCol), false) != expectedType) {
                return false;
            }
            if (meta.getColumnMaxRepLevel(pqCol) != 0) {
                return false;
            }
            final int physType = meta.getColumnPhysicalType(pqCol);
            final boolean isUnsigned = meta.isColumnUnsignedInt(pqCol);
            final int maxDefLevel = meta.getColumnMaxDefLevel(pqCol);
            if (!isCompatiblePartitionColumn(expectedType, tag, physType, isUnsigned, isWrittenByQdb, needExtrema, needCount)) {
                return false;
            }

            final boolean needBounds = needExtrema
                    || tag == ColumnType.CHAR || tag == ColumnType.FLOAT || tag == ColumnType.DOUBLE
                    || (!isWrittenByQdb && (tag == ColumnType.INT || tag == ColumnType.IPv4
                    || tag == ColumnType.LONG || tag == ColumnType.TIMESTAMP
                    || (tag == ColumnType.DATE && physType == ParquetMetaFileReader.PHYSICAL_TYPE_INT64)
                    || isSmallDecimalTag(tag)));

            if (!foldPartitionColumn(meta, i, pqCol, rgCount, expectedType, tag, physType, maxDefLevel, isNullFree, needExtrema, needBounds)) {
                return false;
            }
        }
        totalRows = nextTotalRows;
        return true;
    }

    public int getColumnCount() {
        return columnCount;
    }

    public int getColumnType(int index) {
        return columnTypes[index];
    }

    public int getFlags(int index) {
        return flags[index];
    }

    public int getMappedColumn(int index) {
        return mappedColumns[index];
    }

    public long getMaxBits(int index) {
        return maxBits[index];
    }

    public long getMinBits(int index) {
        return minBits[index];
    }

    public long getNonNullCount(int index) {
        return nonNullCounts[index];
    }

    public long getTotalRows() {
        return totalRows;
    }

    public boolean hasValue(int index) {
        return hasValue[index];
    }

    /**
     * Reads exact column statistics across all row groups of an external Parquet file via JNI.
     */
    public boolean readFromFileDecoder(
            ParquetFileDecoder decoder,
            ColumnMapping mapping,
            RecordMetadata scanMetadata,
            @Nullable MemoryTracker tracker
    ) {
        final int scanColCount = scanMetadata.getColumnCount();
        final int mappingCount = mapping.getColumnCount();
        for (int i = 0; i < columnCount; i++) {
            final int scanCol = mappedColumns[i];
            if (scanCol < 0 || scanCol >= scanColCount || scanCol >= mappingCount) {
                return false;
            }
            if (ColumnType.setDesignatedTimestampBit(scanMetadata.getColumnType(scanCol), false) != columnTypes[i]) {
                return false;
            }
            if (mapping.getColumnIndex(scanCol) < 0) {
                return false;
            }
        }
        final long fileRows = decoder.metadata().getRowCount();
        if (fileRows < 0) {
            return false;
        }
        if (columnCount == 0) {
            totalRows = fileRows;
            return true;
        }
        if (nativeRequests == null) {
            nativeRequests = new DirectIntList((long) columnCount * ParquetFileDecoder.STAT_REQUEST_INTS, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        }
        if (nativeResults == null) {
            nativeResults = new DirectLongList((long) columnCount * ParquetFileDecoder.STAT_RESULT_LONGS, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        }
        try {
            nativeRequests.setMemoryTracker(tracker);
            nativeResults.setMemoryTracker(tracker);
            nativeRequests.reopen();
            nativeResults.reopen();
            nativeRequests.clear();
            nativeResults.clear();
            for (int i = 0; i < columnCount; i++) {
                final int pqCol = mapping.getColumnIndex(mappedColumns[i]);
                nativeRequests.add(pqCol);
                nativeRequests.add(columnTypes[i]);
                nativeRequests.add(flags[i]);
            }
            if (!decoder.aggregateColumnStats(nativeRequests, nativeResults)) {
                return false;
            }
            totalRows = fileRows;
            for (int i = 0; i < columnCount; i++) {
                final long base = (long) i * ParquetFileDecoder.STAT_RESULT_LONGS;
                nonNullCounts[i] = nativeResults.get(base);
                minBits[i] = nativeResults.get(base + 1);
                maxBits[i] = nativeResults.get(base + 2);
                hasValue[i] = nativeResults.get(base + 3) != 0L;
            }
            return true;
        } finally {
            releaseNativeScratch();
        }
    }

    public void release() {
        releaseNativeScratch();
    }

    public void reset() {
        System.arraycopy(inputColumns, 0, mappedColumns, 0, columnCount);
        setEmptyResult();
    }

    public void setEmptyResult() {
        totalRows = 0;
        Arrays.fill(nonNullCounts, 0L);
        Arrays.fill(minBits, 0L);
        Arrays.fill(maxBits, 0L);
        Arrays.fill(hasValue, false);
    }

    public void setMappedColumn(int index, int scanColumn) {
        mappedColumns[index] = scanColumn;
    }

    public boolean verifyScanColumns(RecordMetadata scanMetadata) {
        final int scanColCount = scanMetadata.getColumnCount();
        for (int i = 0; i < columnCount; i++) {
            final int scanCol = mappedColumns[i];
            if (scanCol < 0 || scanCol >= scanColCount) {
                return false;
            }
            if (ColumnType.setDesignatedTimestampBit(scanMetadata.getColumnType(scanCol), false) != columnTypes[i]) {
                return false;
            }
        }
        return true;
    }

    public boolean verifyTableColumns(TableReaderMetadata tableMetadata, @Nullable IntList scanColumnIndexes) {
        final int tableColCount = tableMetadata.getColumnCount();
        for (int i = 0; i < columnCount; i++) {
            final int tableCol = resolveTableColumn(mappedColumns[i], scanColumnIndexes);
            if (tableCol < 0 || tableCol >= tableColCount) {
                return false;
            }
            if (ColumnType.setDesignatedTimestampBit(tableMetadata.getColumnType(tableCol), false) != columnTypes[i]) {
                return false;
            }
        }
        return true;
    }

    private static long decodeBeSignedFromLeWord(long rawLe, int byteLen) {
        assert byteLen >= 1 && byteLen <= 8;
        final long firstByte = rawLe & 0xFFL;
        long val = (firstByte & 0x80L) != 0 ? -1L : 0L;
        for (int k = 0; k < byteLen; k++) {
            val = (val << 8) | ((rawLe >>> (k * 8)) & 0xFFL);
        }
        return val;
    }

    private static boolean isCompatiblePartitionColumn(
            int expectedType,
            int tag,
            int physType,
            boolean isUnsigned,
            boolean isWrittenByQdb,
            boolean needExtrema,
            boolean needCount
    ) {
        return switch (tag) {
            case ColumnType.BOOLEAN -> physType == ParquetMetaFileReader.PHYSICAL_TYPE_BOOLEAN && !isUnsigned;
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT ->
                    physType == ParquetMetaFileReader.PHYSICAL_TYPE_INT32 && !isUnsigned;
            case ColumnType.CHAR -> physType == ParquetMetaFileReader.PHYSICAL_TYPE_INT32;
            case ColumnType.IPv4 ->
                    physType == ParquetMetaFileReader.PHYSICAL_TYPE_INT32 && (!needExtrema || isWrittenByQdb);
            case ColumnType.LONG, ColumnType.TIMESTAMP ->
                    physType == ParquetMetaFileReader.PHYSICAL_TYPE_INT64 && !isUnsigned;
            case ColumnType.DATE -> !isUnsigned && (physType == ParquetMetaFileReader.PHYSICAL_TYPE_INT64
                    || physType == ParquetMetaFileReader.PHYSICAL_TYPE_INT32);
            case ColumnType.FLOAT ->
                    physType == ParquetMetaFileReader.PHYSICAL_TYPE_FLOAT && (!needCount || isWrittenByQdb);
            case ColumnType.DOUBLE ->
                    physType == ParquetMetaFileReader.PHYSICAL_TYPE_DOUBLE && (!needCount || isWrittenByQdb);
            case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64 -> {
                if (isUnsigned) {
                    yield false;
                }
                final int precision = ColumnType.getDecimalPrecision(expectedType);
                if (precision <= 0 || precision > 18 || ColumnType.tagOf(ColumnType.getDecimalType(precision, 0)) != tag) {
                    yield false;
                }
                yield physType == ParquetMetaFileReader.PHYSICAL_TYPE_INT32
                        || physType == ParquetMetaFileReader.PHYSICAL_TYPE_INT64
                        || physType == ParquetMetaFileReader.PHYSICAL_TYPE_FIXED_LEN_BYTE_ARRAY;
            }
            case ColumnType.VARCHAR, ColumnType.STRING, ColumnType.SYMBOL ->
                    !needExtrema && physType == ParquetMetaFileReader.PHYSICAL_TYPE_BYTE_ARRAY;
            case ColumnType.BINARY, ColumnType.UUID, ColumnType.LONG128, ColumnType.LONG256,
                 ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT, ColumnType.GEOLONG ->
                    !needExtrema && isWrittenByQdb;
            default -> false;
        };
    }

    private static boolean isNullFreeTag(int tag) {
        return tag == ColumnType.BOOLEAN || tag == ColumnType.BYTE || tag == ColumnType.SHORT;
    }

    private static boolean isSmallDecimalTag(int tag) {
        return tag == ColumnType.DECIMAL8
                || tag == ColumnType.DECIMAL16
                || tag == ColumnType.DECIMAL32
                || tag == ColumnType.DECIMAL64;
    }

    private static int resolveTableColumn(int scanCol, @Nullable IntList scanColumnIndexes) {
        if (scanCol < 0) {
            return -1;
        }
        if (scanColumnIndexes == null) {
            return scanCol;
        }
        return scanCol < scanColumnIndexes.size() ? scanColumnIndexes.getQuick(scanCol) : -1;
    }

    private boolean foldPartitionColumn(
            ParquetMetaFileReader meta,
            int slot,
            int pqCol,
            int rgCount,
            int expectedType,
            int tag,
            int physType,
            int maxDefLevel,
            boolean isNullFree,
            boolean needExtrema,
            boolean needBounds
    ) {
        long colNonNull = nonNullCounts[slot];
        boolean colHasVal = hasValue[slot];
        long colMin = minBits[slot];
        long colMax = maxBits[slot];
        final long decimalLimit = isSmallDecimalTag(tag) ? POW10[ColumnType.getDecimalPrecision(expectedType)] : 0L;

        for (int rg = 0; rg < rgCount; rg++) {
            final long rgRows = meta.getRowGroupSize(rg);
            if (rgRows < 0) {
                return false;
            }
            if (rgRows == 0) {
                continue;
            }
            if (meta.getChunkNumValues(rg, pqCol) != rgRows) {
                return false;
            }
            final long nc;
            if (maxDefLevel == 0) {
                if (meta.hasChunkNullCount(rg, pqCol) && meta.getChunkNullCount(rg, pqCol) != 0) {
                    return false;
                }
                nc = 0;
            } else if (isNullFree && !needExtrema) {
                final long next = colNonNull + rgRows;
                if (next < colNonNull) {
                    return false;
                }
                colNonNull = next;
                continue;
            } else {
                if (!meta.hasChunkNullCount(rg, pqCol)) {
                    return false;
                }
                nc = meta.getChunkNullCount(rg, pqCol);
                if (nc < 0 || nc > rgRows) {
                    return false;
                }
            }

            if (isNullFree) {
                if (nc != 0) {
                    return false;
                }
            } else if (nc == rgRows) {
                continue;
            }

            if (needBounds) {
                if (!meta.hasExactInlinedMinStat(rg, pqCol) || !meta.hasExactInlinedMaxStat(rg, pqCol)) {
                    return false;
                }
                final int minSize = meta.getChunkMinStatSize(rg, pqCol);
                final int maxSize = meta.getChunkMaxStatSize(rg, pqCol);
                final long rawMin = meta.getChunkMinStat(rg, pqCol);
                final long rawMax = meta.getChunkMaxStat(rg, pqCol);

                switch (tag) {
                    case ColumnType.BOOLEAN -> {
                        if (minSize != 1 || maxSize != 1) {
                            return false;
                        }
                        final long lo = rawMin & 0xFFL;
                        final long hi = rawMax & 0xFFL;
                        if (lo > 1 || hi > 1 || lo > hi) {
                            return false;
                        }
                        if (!colHasVal) {
                            colMin = lo;
                            colMax = hi;
                            colHasVal = true;
                        } else {
                            if (lo < colMin) {
                                colMin = lo;
                            }
                            if (hi > colMax) {
                                colMax = hi;
                            }
                        }
                    }
                    case ColumnType.BYTE -> {
                        if (minSize != 4 || maxSize != 4) {
                            return false;
                        }
                        final int lo = (int) rawMin;
                        final int hi = (int) rawMax;
                        if (lo < Byte.MIN_VALUE || hi > Byte.MAX_VALUE || lo > hi) {
                            return false;
                        }
                        if (!colHasVal) {
                            colMin = lo;
                            colMax = hi;
                            colHasVal = true;
                        } else {
                            if (lo < colMin) {
                                colMin = lo;
                            }
                            if (hi > colMax) {
                                colMax = hi;
                            }
                        }
                    }
                    case ColumnType.SHORT -> {
                        if (minSize != 4 || maxSize != 4) {
                            return false;
                        }
                        final int lo = (int) rawMin;
                        final int hi = (int) rawMax;
                        if (lo < Short.MIN_VALUE || hi > Short.MAX_VALUE || lo > hi) {
                            return false;
                        }
                        if (!colHasVal) {
                            colMin = lo;
                            colMax = hi;
                            colHasVal = true;
                        } else {
                            if (lo < colMin) {
                                colMin = lo;
                            }
                            if (hi > colMax) {
                                colMax = hi;
                            }
                        }
                    }
                    case ColumnType.CHAR -> {
                        if (minSize != 4 || maxSize != 4) {
                            return false;
                        }
                        final int lo = (int) rawMin;
                        final int hi = (int) rawMax;
                        if (lo <= 0 || hi > 65_535 || lo > hi) {
                            return false;
                        }
                        if (!colHasVal) {
                            colMin = lo;
                            colMax = hi;
                            colHasVal = true;
                        } else {
                            if (lo < colMin) {
                                colMin = lo;
                            }
                            if (hi > colMax) {
                                colMax = hi;
                            }
                        }
                    }
                    case ColumnType.INT -> {
                        if (minSize != 4 || maxSize != 4) {
                            return false;
                        }
                        final int lo = (int) rawMin;
                        final int hi = (int) rawMax;
                        if (lo == Numbers.INT_NULL || lo > hi) {
                            return false;
                        }
                        if (!colHasVal) {
                            colMin = lo;
                            colMax = hi;
                            colHasVal = true;
                        } else {
                            if (lo < colMin) {
                                colMin = lo;
                            }
                            if (hi > colMax) {
                                colMax = hi;
                            }
                        }
                    }
                    case ColumnType.IPv4 -> {
                        if (minSize != 4 || maxSize != 4) {
                            return false;
                        }
                        final long lo = rawMin & 0xFFFF_FFFFL;
                        final long hi = rawMax & 0xFFFF_FFFFL;
                        if (lo == 0L || lo > hi) {
                            return false;
                        }
                        if (!colHasVal) {
                            colMin = lo;
                            colMax = hi;
                            colHasVal = true;
                        } else {
                            if (lo < colMin) {
                                colMin = lo;
                            }
                            if (hi > colMax) {
                                colMax = hi;
                            }
                        }
                    }
                    case ColumnType.LONG, ColumnType.TIMESTAMP -> {
                        if (minSize != 8 || maxSize != 8) {
                            return false;
                        }
                        if (rawMin == Numbers.LONG_NULL || rawMin > rawMax) {
                            return false;
                        }
                        if (!colHasVal) {
                            colMin = rawMin;
                            colMax = rawMax;
                            colHasVal = true;
                        } else {
                            if (rawMin < colMin) {
                                colMin = rawMin;
                            }
                            if (rawMax > colMax) {
                                colMax = rawMax;
                            }
                        }
                    }
                    case ColumnType.DATE -> {
                        final long lo;
                        final long hi;
                        if (physType == ParquetMetaFileReader.PHYSICAL_TYPE_INT64) {
                            if (minSize != 8 || maxSize != 8 || rawMin == Numbers.LONG_NULL || rawMin > rawMax) {
                                return false;
                            }
                            lo = rawMin;
                            hi = rawMax;
                        } else {
                            if (minSize != 4 || maxSize != 4) {
                                return false;
                            }
                            final int loDays = (int) rawMin;
                            final int hiDays = (int) rawMax;
                            if (loDays > hiDays) {
                                return false;
                            }
                            lo = (long) loDays * MILLIS_PER_DAY;
                            hi = (long) hiDays * MILLIS_PER_DAY;
                        }
                        if (!colHasVal) {
                            colMin = lo;
                            colMax = hi;
                            colHasVal = true;
                        } else {
                            if (lo < colMin) {
                                colMin = lo;
                            }
                            if (hi > colMax) {
                                colMax = hi;
                            }
                        }
                    }
                    case ColumnType.FLOAT -> {
                        if (minSize != 4 || maxSize != 4) {
                            return false;
                        }
                        final int loRaw = (int) rawMin;
                        final int hiRaw = (int) rawMax;
                        final float lo = Float.intBitsToFloat(loRaw);
                        final float hi = Float.intBitsToFloat(hiRaw);
                        if (!Float.isFinite(lo) || !Float.isFinite(hi) || lo > hi) {
                            return false;
                        }
                        if (needExtrema && (lo == 0.0f || hi == 0.0f)) {
                            return false;
                        }
                        if (!colHasVal) {
                            colMin = loRaw & 0xFFFF_FFFFL;
                            colMax = hiRaw & 0xFFFF_FFFFL;
                            colHasVal = true;
                        } else {
                            if (lo < Float.intBitsToFloat((int) colMin)) {
                                colMin = loRaw & 0xFFFF_FFFFL;
                            }
                            if (hi > Float.intBitsToFloat((int) colMax)) {
                                colMax = hiRaw & 0xFFFF_FFFFL;
                            }
                        }
                    }
                    case ColumnType.DOUBLE -> {
                        if (minSize != 8 || maxSize != 8) {
                            return false;
                        }
                        final double lo = Double.longBitsToDouble(rawMin);
                        final double hi = Double.longBitsToDouble(rawMax);
                        if (!Double.isFinite(lo) || !Double.isFinite(hi) || lo > hi) {
                            return false;
                        }
                        if (needExtrema && (lo == 0.0d || hi == 0.0d)) {
                            return false;
                        }
                        if (!colHasVal) {
                            colMin = rawMin;
                            colMax = rawMax;
                            colHasVal = true;
                        } else {
                            if (lo < Double.longBitsToDouble(colMin)) {
                                colMin = rawMin;
                            }
                            if (hi > Double.longBitsToDouble(colMax)) {
                                colMax = rawMax;
                            }
                        }
                    }
                    case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64 -> {
                        final long lo;
                        final long hi;
                        if (physType == ParquetMetaFileReader.PHYSICAL_TYPE_INT32) {
                            if (minSize != 4 || maxSize != 4) {
                                return false;
                            }
                            lo = (int) rawMin;
                            hi = (int) rawMax;
                        } else if (physType == ParquetMetaFileReader.PHYSICAL_TYPE_INT64) {
                            if (minSize != 8 || maxSize != 8) {
                                return false;
                            }
                            lo = rawMin;
                            hi = rawMax;
                        } else {
                            if (minSize <= 0 || minSize > 8 || minSize != maxSize) {
                                return false;
                            }
                            lo = decodeBeSignedFromLeWord(rawMin, minSize);
                            hi = decodeBeSignedFromLeWord(rawMax, maxSize);
                        }
                        if (lo <= -decimalLimit || hi >= decimalLimit || lo > hi) {
                            return false;
                        }
                        if (!colHasVal) {
                            colMin = lo;
                            colMax = hi;
                            colHasVal = true;
                        } else {
                            if (lo < colMin) {
                                colMin = lo;
                            }
                            if (hi > colMax) {
                                colMax = hi;
                            }
                        }
                    }
                    default -> {
                        return false;
                    }
                }
            }

            final long rgNonNull = rgRows - nc;
            final long next = colNonNull + rgNonNull;
            if (next < colNonNull) {
                return false;
            }
            colNonNull = next;
        }

        nonNullCounts[slot] = colNonNull;
        hasValue[slot] = colHasVal;
        minBits[slot] = colMin;
        maxBits[slot] = colMax;
        return true;
    }

    private void releaseNativeScratch() {
        if (nativeRequests != null) {
            nativeRequests.close();
            nativeRequests.setMemoryTracker(null);
        }
        if (nativeResults != null) {
            nativeResults.close();
            nativeResults.setMemoryTracker(null);
        }
    }
}
