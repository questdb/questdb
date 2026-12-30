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

import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.griffin.batch.join.ScanRuntimeFilter;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.batch.kernel.NativeRuntimeFilters;
import io.questdb.griffin.engine.functions.VarcharFunction;
import io.questdb.griffin.engine.functions.constants.ByteConstant;
import io.questdb.griffin.engine.functions.constants.CharConstant;
import io.questdb.griffin.engine.functions.constants.ConstantFunction;
import io.questdb.griffin.engine.functions.constants.DateConstant;
import io.questdb.griffin.engine.functions.constants.Decimal128Constant;
import io.questdb.griffin.engine.functions.constants.Decimal16Constant;
import io.questdb.griffin.engine.functions.constants.Decimal256Constant;
import io.questdb.griffin.engine.functions.constants.Decimal32Constant;
import io.questdb.griffin.engine.functions.constants.Decimal64Constant;
import io.questdb.griffin.engine.functions.constants.Decimal8Constant;
import io.questdb.griffin.engine.functions.constants.DoubleConstant;
import io.questdb.griffin.engine.functions.constants.FloatConstant;
import io.questdb.griffin.engine.functions.constants.IPv4Constant;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.griffin.engine.functions.constants.Long128Constant;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.griffin.engine.functions.constants.ShortConstant;
import io.questdb.griffin.engine.functions.constants.TimestampConstant;
import io.questdb.griffin.engine.functions.constants.UuidConstant;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import org.jetbrains.annotations.Nullable;

/**
 * Translates published {@link RuntimeFilter} metadata (exact value sets, typed min/max bounds, and null flags) into
 * Level 1 partition timestamp intervals and Level 2 Parquet {@link PushdownFilterCondition}s.
 * <p>
 * Every conversion preserves zero false negatives: cross-precision timestamps clamp without overflow, widened casts
 * intersect with the probe column's representable range, truncated UTF-8 max prefixes step outward or drop the upper
 * bound, and floating-point ranges respect infinity flags and {@link io.questdb.griffin.engine.table.ParquetRowGroupFilter}
 * tolerance certification.
 */
final class RuntimeFilterPushdown {
    private static final long MAX_MICRO_FOR_NANO = Long.MAX_VALUE / 1_000L;
    private static final long MIN_MICRO_FOR_NANO = Long.MIN_VALUE / 1_000L;
    private static final long MAX_MILLI_FOR_MICRO = Long.MAX_VALUE / 1_000L;
    private static final long MIN_MILLI_FOR_MICRO = Long.MIN_VALUE / 1_000L;
    private static final long MAX_MILLI_FOR_NANO = Long.MAX_VALUE / 1_000_000L;
    private static final long MIN_MILLI_FOR_NANO = Long.MIN_VALUE / 1_000_000L;

    // Sentinel returned by readExactFixedValue when a column/build type combination is unsupported
    // (as opposed to null, which means a supported value is genuinely out of the target column's range).
    private static final Function UNSUPPORTED_EXACT = new IntConstant(0);

    // Result codes for narrow-range and pushdown construction.
    static final int RANGE_NONE = 0;
    static final int RANGE_OK = 1;
    static final int RANGE_EMPTY = 2;

    private RuntimeFilterPushdown() {
    }

    /**
     * Builds Level 2 Parquet {@link PushdownFilterCondition}s for every active runtime filter binding attached to a
     * scan, appending each generated condition to {@code outConditions} and its owning {@link RuntimeFilter.ConsumerStats}
     * to {@code outStats}.
     *
     * @return {@code false} if a binding proves no row in the table can match (e.g., all build values fall outside a
     * narrowed integer or timestamp range and NULLs do not match); {@code true} otherwise.
     */
    static boolean buildPushdownConditions(
            ObjList<ScanRuntimeFilter.Binding> bindings,
            RecordMetadata tableMeta,
            ObjList<PushdownFilterCondition> outConditions,
            ObjList<RuntimeFilter.ConsumerStats> outStats,
            LongList tmpPair
    ) {
        outConditions.clear();
        outStats.clear();
        for (int i = 0, n = bindings.size(); i < n; i++) {
            final ScanRuntimeFilter.Binding binding = bindings.getQuick(i);
            final ScanRuntimeFilter desc = binding.descriptor;
            final RuntimeFilter rf = binding.filter;
            if (!desc.canPruneRowGroups() || !rf.isActive()) {
                continue;
            }
            final int tableColIdx = desc.getTableColumnIndex();
            if (tableColIdx < 0 || tableColIdx >= tableMeta.getColumnCount()) {
                continue;
            }
            final int colType = tableMeta.getColumnType(tableColIdx);
            final int writerIndex = tableMeta instanceof TableReaderMetadata trm
                    ? trm.getWriterIndex(tableColIdx)
                    : tableColIdx;
            final CharSequence colName = tableMeta.getColumnName(tableColIdx);
            final int buildType = rf.getActualBuildKeyType0();
            final boolean isNullMatching = rf.hasNull() && desc.getSpec().isNullEqual(0);

            // Null-only build (no non-null values observed on the build side).
            if (!rf.hasNonNull()) {
                if (!isNullMatching) {
                    return false;
                }
                if (isNullOpPushable(colType, PushdownFilterCondition.OP_IS_NULL)) {
                    outConditions.add(new PushdownFilterCondition(colName, writerIndex, colType, PushdownFilterCondition.OP_IS_NULL));
                    outStats.add(binding.stats);
                }
                continue;
            }

            // 1. Exact values path (<= 64 distinct non-null values -> OP_EQ hits Parquet _pm inline & footer Bloom!).
            if (rf.getExactValueCount() > 0 && canEmitExactEq(colType, buildType)) {
                final int exactResult = appendExactEqCondition(
                        rf,
                        desc,
                        colName,
                        writerIndex,
                        colType,
                        buildType,
                        isNullMatching,
                        binding.stats,
                        outConditions,
                        outStats
                );
                if (exactResult == RANGE_EMPTY) {
                    return false;
                }
                if (exactResult == RANGE_OK) {
                    continue;
                }
            }

            // 2. Min/Max range path (OP_BETWEEN, or OP_GE / OP_LE / OP_LT for floats and truncated UTF-8).
            if (rf.hasMinMax()) {
                final int rangeResult = appendMinMaxConditions(
                        rf,
                        desc,
                        colName,
                        writerIndex,
                        colType,
                        buildType,
                        isNullMatching,
                        binding.stats,
                        outConditions,
                        outStats,
                        tmpPair
                );
                if (rangeResult == RANGE_EMPTY) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * Computes the inclusive designated-timestamp {@code [lo, hi]} range in {@code targetTimestampType} precision for
     * Level 1 partition pruning, appending {@code (lo, hi)} to {@code outPair} on {@link #RANGE_OK}.
     *
     * @return {@link #RANGE_OK} when a usable interval was appended, {@link #RANGE_EMPTY} when conversion/clamping
     * proves 0 non-null rows can match, or {@link #RANGE_NONE} when this binding cannot prune partitions.
     */
    static int computeTimestampRange(
            RuntimeFilter rf,
            ScanRuntimeFilter desc,
            int targetTimestampType,
            LongList outPair
    ) {
        if (!desc.canPrunePartitions() || !rf.isActive()) {
            return RANGE_NONE;
        }
        if (rf.hasNull() && desc.getSpec().isNullEqual(0)) {
            // NULL rows can live in any partition or column top; do not prune partitions when NULLs match.
            return RANGE_NONE;
        }
        if (!rf.hasMinMax() || rf.getMinMaxKind() != NativeRuntimeFilters.MINMAX_KIND_SIGNED64) {
            return RANGE_NONE;
        }
        final int buildType = rf.getActualBuildKeyType0();
        final long rawLo = rf.getMinWord0();
        final long rawHi = rf.getMaxWord0();
        if (rawLo == Numbers.LONG_NULL || rawHi == Numbers.LONG_NULL || rawLo > rawHi) {
            return RANGE_NONE;
        }
        return convertSignedBounds(rawLo, rawHi, buildType, targetTimestampType, desc, outPair);
    }

    /**
     * Releases any temporary {@link PushdownFilterCondition}s created by {@link #buildPushdownConditions}.
     */
    static void clearConditions(ObjList<PushdownFilterCondition> conditions, ObjList<RuntimeFilter.ConsumerStats> stats) {
        for (int i = 0, n = conditions.size(); i < n; i++) {
            conditions.getQuick(i).close();
        }
        conditions.clear();
        stats.clear();
    }

    /**
     * Records one evaluated Parquet row group against the owning {@link RuntimeFilter.ConsumerStats} list without
     * double-counting a filter that emitted multiple conditions (e.g. {@code OP_GE + OP_LE}).
     */
    static void recordDynamicRowGroup(ObjList<RuntimeFilter.ConsumerStats> statsList, int prunedConditionIndex) {
        final int n = statsList.size();
        if (n == 0) {
            return;
        }
        if (prunedConditionIndex < 0) {
            for (int i = 0; i < n; i++) {
                final RuntimeFilter.ConsumerStats stats = statsList.getQuick(i);
                if (!containsBefore(statsList, i, stats)) {
                    stats.addRowGroupStats(0, 1);
                }
            }
            return;
        }
        final int idx = Math.min(prunedConditionIndex, n - 1);
        final RuntimeFilter.ConsumerStats prunedStats = statsList.getQuick(idx);
        prunedStats.addRowGroupStats(1, 1);
        for (int i = 0; i < idx; i++) {
            final RuntimeFilter.ConsumerStats earlier = statsList.getQuick(i);
            if (earlier != prunedStats && !containsBefore(statsList, i, earlier)) {
                earlier.addRowGroupStats(0, 1);
            }
        }
    }

    private static boolean containsBefore(ObjList<RuntimeFilter.ConsumerStats> list, int endExclusive, RuntimeFilter.ConsumerStats target) {
        for (int i = 0; i < endExclusive; i++) {
            if (list.getQuick(i) == target) {
                return true;
            }
        }
        return false;
    }

    private static int appendExactEqCondition(
            RuntimeFilter rf,
            ScanRuntimeFilter desc,
            CharSequence colName,
            int writerIndex,
            int colType,
            int buildType,
            boolean isNullMatching,
            RuntimeFilter.ConsumerStats stats,
            ObjList<PushdownFilterCondition> outConditions,
            ObjList<RuntimeFilter.ConsumerStats> outStats
    ) {
        final int count = rf.getExactValueCount();
        final long dataAddr = rf.getExactDataAddr();
        if (count <= 0 || dataAddr == 0) {
            return RANGE_NONE;
        }
        final int colTag = ColumnType.tagOf(colType);
        final int buildTag = ColumnType.tagOf(buildType);

        // Text columns: canonical UTF-8 stored with offsets (value_width == 0).
        if (ColumnType.isSymbolOrStringOrVarchar(colType)) {
            if (rf.getExactValueWidth() != 0) {
                return RANGE_NONE;
            }
            final long offsetsAddr = rf.getExactOffsetsAddr();
            if (offsetsAddr == 0) {
                return RANGE_NONE;
            }
            final PushdownFilterCondition cond = new PushdownFilterCondition(colName, writerIndex, colType, PushdownFilterCondition.OP_EQ);
            if (isNullMatching) {
                cond.setNullMatching();
            }
            for (int i = 0; i < count; i++) {
                final int start = Unsafe.getInt(offsetsAddr + (long) i * Integer.BYTES);
                final int end = Unsafe.getInt(offsetsAddr + (long) (i + 1) * Integer.BYTES);
                final int len = end - start;
                if (len < 0) {
                    cond.close();
                    return RANGE_NONE;
                }
                final byte[] bytes = new byte[len];
                for (int b = 0; b < len; b++) {
                    bytes[b] = Unsafe.getByte(dataAddr + start + b);
                }
                cond.addValueFunction(new RawUtf8Constant(bytes));
            }
            outConditions.add(cond);
            outStats.add(stats);
            return RANGE_OK;
        }

        final int width = rf.getExactValueWidth();
        if (width <= 0) {
            return RANGE_NONE;
        }

        // Fixed-width columns.
        final PushdownFilterCondition cond = new PushdownFilterCondition(colName, writerIndex, colType, PushdownFilterCondition.OP_EQ);
        if (isNullMatching) {
            cond.setNullMatching();
        }
        int added = 0;
        for (int i = 0; i < count; i++) {
            final long ptr = dataAddr + (long) i * width;
            final Function fn = readExactFixedValue(ptr, width, buildType, buildTag, colType, colTag, desc);
            if (fn == UNSUPPORTED_EXACT) {
                cond.close();
                return RANGE_NONE;
            }
            if (fn != null) {
                cond.addValueFunction(fn);
                added++;
            }
        }
        if (added == 0) {
            cond.close();
            if (!isNullMatching || !isNullableType(colType)) {
                return RANGE_EMPTY;
            }
            if (isNullOpPushable(colType, PushdownFilterCondition.OP_IS_NULL)) {
                outConditions.add(new PushdownFilterCondition(colName, writerIndex, colType, PushdownFilterCondition.OP_IS_NULL));
                outStats.add(stats);
                return RANGE_OK;
            }
            return RANGE_NONE;
        }
        outConditions.add(cond);
        outStats.add(stats);
        return RANGE_OK;
    }

    private static int appendMinMaxConditions(
            RuntimeFilter rf,
            ScanRuntimeFilter desc,
            CharSequence colName,
            int writerIndex,
            int colType,
            int buildType,
            boolean isNullMatching,
            RuntimeFilter.ConsumerStats stats,
            ObjList<PushdownFilterCondition> outConditions,
            ObjList<RuntimeFilter.ConsumerStats> outStats,
            LongList tmpPair
    ) {
        final int colTag = ColumnType.tagOf(colType);
        switch (rf.getMinMaxKind()) {
            case NativeRuntimeFilters.MINMAX_KIND_SIGNED64 -> {
                if (colTag == ColumnType.BOOLEAN || colTag == ColumnType.LONG256 || ColumnType.isGeoHash(colType)) {
                    return RANGE_NONE;
                }
                if (ColumnType.isDecimal(colType) && !PushdownFilterCondition.isSameDecimalStorage(colType, buildType)) {
                    return RANGE_NONE;
                }
                tmpPair.clear();
                final int conv = convertSignedBounds(rf.getMinWord0(), rf.getMaxWord0(), buildType, colType, desc, tmpPair);
                if (conv == RANGE_EMPTY) {
                    if (!isNullMatching || !isNullableType(colType)) {
                        return RANGE_EMPTY;
                    }
                    if (isNullOpPushable(colType, PushdownFilterCondition.OP_IS_NULL)) {
                        outConditions.add(new PushdownFilterCondition(colName, writerIndex, colType, PushdownFilterCondition.OP_IS_NULL));
                        outStats.add(stats);
                        return RANGE_OK;
                    }
                    return RANGE_NONE;
                }
                if (conv != RANGE_OK) {
                    return RANGE_NONE;
                }
                final long lo = tmpPair.getQuick(0);
                final long hi = tmpPair.getQuick(1);
                final Function loFn = signed64Constant(colType, colTag, lo);
                final Function hiFn = signed64Constant(colType, colTag, hi);
                if (loFn == null || hiFn == null) {
                    return RANGE_NONE;
                }
                final PushdownFilterCondition cond = new PushdownFilterCondition(colName, writerIndex, colType, PushdownFilterCondition.OP_BETWEEN);
                if (isNullMatching) {
                    cond.setNullMatching();
                }
                cond.addValueFunction(loFn);
                cond.addValueFunction(hiFn);
                outConditions.add(cond);
                outStats.add(stats);
                return RANGE_OK;
            }
            case NativeRuntimeFilters.MINMAX_KIND_UNSIGNED32 -> {
                if (colTag != ColumnType.IPv4 && colTag != ColumnType.CHAR) {
                    return RANGE_NONE;
                }
                final int lo = (int) rf.getMinWord0();
                final int hi = (int) rf.getMaxWord0();
                final PushdownFilterCondition cond = new PushdownFilterCondition(colName, writerIndex, colType, PushdownFilterCondition.OP_BETWEEN);
                if (isNullMatching) {
                    cond.setNullMatching();
                }
                if (colTag == ColumnType.IPv4) {
                    cond.addValueFunction(new IPv4Constant(lo));
                    cond.addValueFunction(new IPv4Constant(hi));
                } else {
                    cond.addValueFunction(new CharConstant((char) lo));
                    cond.addValueFunction(new CharConstant((char) hi));
                }
                outConditions.add(cond);
                outStats.add(stats);
                return RANGE_OK;
            }
            case NativeRuntimeFilters.MINMAX_KIND_FLOAT64 -> {
                if (colTag != ColumnType.FLOAT && colTag != ColumnType.DOUBLE) {
                    return RANGE_NONE;
                }
                final int flags = rf.getMinMaxFlags();
                if ((flags & NativeRuntimeFilters.FLOAT_FLAG_HAS_FINITE) == 0
                        || (flags & (NativeRuntimeFilters.FLOAT_FLAG_HAS_NEG_INF | NativeRuntimeFilters.FLOAT_FLAG_HAS_POS_INF)) != 0) {
                    return RANGE_NONE;
                }
                final double lo = Double.longBitsToDouble(rf.getMinWord0());
                final double hi = Double.longBitsToDouble(rf.getMaxWord0());
                if (!Double.isFinite(lo) || !Double.isFinite(hi) || lo > hi) {
                    return RANGE_NONE;
                }
                // ParquetRowGroupFilter declines OP_BETWEEN for FLOAT/DOUBLE; emit certified OP_GE + OP_LE instead.
                final PushdownFilterCondition ge = new PushdownFilterCondition(colName, writerIndex, colType, PushdownFilterCondition.OP_GE);
                final PushdownFilterCondition le = new PushdownFilterCondition(colName, writerIndex, colType, PushdownFilterCondition.OP_LE);
                if (isNullMatching) {
                    ge.setNullMatching();
                    le.setNullMatching();
                }
                if (colTag == ColumnType.FLOAT) {
                    final float flo = (float) lo;
                    final float fhi = (float) hi;
                    if (!Float.isFinite(flo) || !Float.isFinite(fhi)) {
                        ge.close();
                        le.close();
                        return RANGE_NONE;
                    }
                    ge.addValueFunction(new FloatConstant(flo));
                    le.addValueFunction(new FloatConstant(fhi));
                } else {
                    ge.addValueFunction(new DoubleConstant(lo));
                    le.addValueFunction(new DoubleConstant(hi));
                }
                outConditions.add(ge);
                outStats.add(stats);
                outConditions.add(le);
                outStats.add(stats);
                return RANGE_OK;
            }
            case NativeRuntimeFilters.MINMAX_KIND_SIGNED128 -> {
                if (colTag != ColumnType.DECIMAL128 || !PushdownFilterCondition.isSameDecimalStorage(colType, buildType)) {
                    return RANGE_NONE;
                }
                final PushdownFilterCondition cond = new PushdownFilterCondition(colName, writerIndex, colType, PushdownFilterCondition.OP_BETWEEN);
                if (isNullMatching) {
                    cond.setNullMatching();
                }
                cond.addValueFunction(new Decimal128Constant(rf.getMinWord0(), rf.getMinWord1(), colType));
                cond.addValueFunction(new Decimal128Constant(rf.getMaxWord0(), rf.getMaxWord1(), colType));
                outConditions.add(cond);
                outStats.add(stats);
                return RANGE_OK;
            }
            case NativeRuntimeFilters.MINMAX_KIND_UNSIGNED128 -> {
                if (colTag != ColumnType.UUID) {
                    return RANGE_NONE;
                }
                final PushdownFilterCondition cond = new PushdownFilterCondition(colName, writerIndex, colType, PushdownFilterCondition.OP_BETWEEN);
                if (isNullMatching) {
                    cond.setNullMatching();
                }
                cond.addValueFunction(new UuidConstant(rf.getMinWord0(), rf.getMinWord1()));
                cond.addValueFunction(new UuidConstant(rf.getMaxWord0(), rf.getMaxWord1()));
                outConditions.add(cond);
                outStats.add(stats);
                return RANGE_OK;
            }
            case NativeRuntimeFilters.MINMAX_KIND_SIGNED256 -> {
                if (colTag != ColumnType.DECIMAL256 || !PushdownFilterCondition.isSameDecimalStorage(colType, buildType)) {
                    return RANGE_NONE;
                }
                final PushdownFilterCondition cond = new PushdownFilterCondition(colName, writerIndex, colType, PushdownFilterCondition.OP_BETWEEN);
                if (isNullMatching) {
                    cond.setNullMatching();
                }
                cond.addValueFunction(new Decimal256Constant(rf.getMinWord0(), rf.getMinWord1(), rf.getMinWord2(), rf.getMinWord3(), colType));
                cond.addValueFunction(new Decimal256Constant(rf.getMaxWord0(), rf.getMaxWord1(), rf.getMaxWord2(), rf.getMaxWord3(), colType));
                outConditions.add(cond);
                outStats.add(stats);
                return RANGE_OK;
            }
            case NativeRuntimeFilters.MINMAX_KIND_TEXT_PREFIX -> {
                if (!ColumnType.isSymbolOrStringOrVarchar(colType)) {
                    return RANGE_NONE;
                }
                final int minLen = rf.getMinPrefixLen();
                final int maxLen = rf.getMaxPrefixLen();
                final byte[] minCopy = new byte[minLen];
                System.arraycopy(rf.getMinPrefix(), 0, minCopy, 0, minLen);
                final boolean isMaxTruncated = (rf.getMinMaxFlags() & NativeRuntimeFilters.TEXT_FLAG_MAX_TRUNCATED) != 0;
                if (!isMaxTruncated) {
                    final byte[] maxCopy = new byte[maxLen];
                    System.arraycopy(rf.getMaxPrefix(), 0, maxCopy, 0, maxLen);
                    final PushdownFilterCondition cond = new PushdownFilterCondition(colName, writerIndex, colType, PushdownFilterCondition.OP_BETWEEN);
                    if (isNullMatching) {
                        cond.setNullMatching();
                    }
                    cond.addValueFunction(new RawUtf8Constant(minCopy));
                    cond.addValueFunction(new RawUtf8Constant(maxCopy));
                    outConditions.add(cond);
                    outStats.add(stats);
                    return RANGE_OK;
                }
                // Truncated 64-byte max prefix: lower bound minPrefix is always sound (prefix <= full string).
                // For upper bound, increment the last byte < 0xFF and emit strict OP_LT, or drop upper bound.
                final PushdownFilterCondition ge = new PushdownFilterCondition(colName, writerIndex, colType, PushdownFilterCondition.OP_GE);
                if (isNullMatching) {
                    ge.setNullMatching();
                }
                ge.addValueFunction(new RawUtf8Constant(minCopy));
                outConditions.add(ge);
                outStats.add(stats);

                final byte[] upper = nextPrefixUpperBound(rf.getMaxPrefix(), maxLen);
                if (upper != null) {
                    final PushdownFilterCondition lt = new PushdownFilterCondition(colName, writerIndex, colType, PushdownFilterCondition.OP_LT);
                    if (isNullMatching) {
                        lt.setNullMatching();
                    }
                    lt.addValueFunction(new RawUtf8Constant(upper));
                    outConditions.add(lt);
                    outStats.add(stats);
                }
                return RANGE_OK;
            }
            default -> {
                return RANGE_NONE;
            }
        }
    }

    private static boolean canEmitExactEq(int colType, int buildType) {
        final int colTag = ColumnType.tagOf(colType);
        return switch (colTag) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR,
                 ColumnType.INT, ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP,
                 ColumnType.IPv4, ColumnType.UUID, ColumnType.LONG128,
                 ColumnType.SYMBOL, ColumnType.STRING, ColumnType.VARCHAR, ColumnType.VARCHAR_SLICE -> true;
            case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32,
                 ColumnType.DECIMAL64, ColumnType.DECIMAL128, ColumnType.DECIMAL256 ->
                    PushdownFilterCondition.isSameDecimalStorage(colType, buildType);
            default -> false;
        };
    }

    private static int convertSignedBounds(
            long rawLo,
            long rawHi,
            int buildType,
            int targetType,
            ScanRuntimeFilter desc,
            LongList outPair
    ) {
        long lo = rawLo;
        long hi = rawHi;
        if (buildType != targetType) {
            if (buildType == ColumnType.TIMESTAMP_MICRO && targetType == ColumnType.TIMESTAMP_NANO) {
                if (hi < MIN_MICRO_FOR_NANO || lo > MAX_MICRO_FOR_NANO) {
                    return RANGE_EMPTY;
                }
                lo = Math.max(lo, MIN_MICRO_FOR_NANO) * 1_000L;
                hi = Math.min(hi, MAX_MICRO_FOR_NANO) * 1_000L;
            } else if (buildType == ColumnType.TIMESTAMP_NANO && targetType == ColumnType.TIMESTAMP_MICRO) {
                lo = Math.ceilDiv(lo, 1_000L);
                hi = Math.floorDiv(hi, 1_000L);
                if (lo > hi) {
                    return RANGE_EMPTY;
                }
            } else if (buildType == ColumnType.DATE && targetType == ColumnType.TIMESTAMP_MICRO) {
                if (hi < MIN_MILLI_FOR_MICRO || lo > MAX_MILLI_FOR_MICRO) {
                    return RANGE_EMPTY;
                }
                lo = Math.max(lo, MIN_MILLI_FOR_MICRO) * 1_000L;
                hi = Math.min(hi, MAX_MILLI_FOR_MICRO) * 1_000L;
            } else if (buildType == ColumnType.DATE && targetType == ColumnType.TIMESTAMP_NANO) {
                if (hi < MIN_MILLI_FOR_NANO || lo > MAX_MILLI_FOR_NANO) {
                    return RANGE_EMPTY;
                }
                lo = Math.max(lo, MIN_MILLI_FOR_NANO) * 1_000_000L;
                hi = Math.min(hi, MAX_MILLI_FOR_NANO) * 1_000_000L;
            } else if (buildType == ColumnType.TIMESTAMP_MICRO && targetType == ColumnType.DATE) {
                lo = Math.ceilDiv(lo, 1_000L);
                hi = Math.floorDiv(hi, 1_000L);
                if (lo > hi) {
                    return RANGE_EMPTY;
                }
            } else if (buildType == ColumnType.TIMESTAMP_NANO && targetType == ColumnType.DATE) {
                lo = Math.ceilDiv(lo, 1_000_000L);
                hi = Math.floorDiv(hi, 1_000_000L);
                if (lo > hi) {
                    return RANGE_EMPTY;
                }
            }
        }
        if (desc.isWidenedCast()) {
            lo = Math.max(lo, desc.getNarrowedMinBound());
            hi = Math.min(hi, desc.getNarrowedMaxBound());
            if (lo > hi) {
                return RANGE_EMPTY;
            }
        }
        // Clamp against target signed type bounds so narrowing never wraps onto a NULL sentinel.
        final int targetTag = ColumnType.tagOf(targetType);
        switch (targetTag) {
            case ColumnType.BYTE -> {
                lo = Math.max(lo, Byte.MIN_VALUE);
                hi = Math.min(hi, Byte.MAX_VALUE);
            }
            case ColumnType.SHORT -> {
                lo = Math.max(lo, Short.MIN_VALUE);
                hi = Math.min(hi, Short.MAX_VALUE);
            }
            case ColumnType.INT -> {
                lo = Math.max(lo, Integer.MIN_VALUE + 1L);
                hi = Math.min(hi, Integer.MAX_VALUE);
            }
            case ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP -> {
                if (lo == Numbers.LONG_NULL) {
                    lo = Long.MIN_VALUE + 1L;
                }
            }
            default -> {
            }
        }
        if (lo > hi) {
            return RANGE_EMPTY;
        }
        outPair.add(lo);
        outPair.add(hi);
        return RANGE_OK;
    }

    private static boolean isNullOpPushable(int columnType, int opType) {
        return switch (ColumnType.tagOf(columnType)) {
            case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT -> false;
            case ColumnType.CHAR, ColumnType.FLOAT, ColumnType.DOUBLE ->
                    opType == PushdownFilterCondition.OP_IS_NOT_NULL;
            default -> true;
        };
    }

    private static boolean isNullableType(int columnType) {
        return switch (ColumnType.tagOf(columnType)) {
            case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT -> false;
            default -> true;
        };
    }

    private static byte @Nullable [] nextPrefixUpperBound(byte[] prefix, int len) {
        for (int i = len - 1; i >= 0; i--) {
            final int b = prefix[i] & 0xFF;
            if (b < 0xFF) {
                final byte[] out = new byte[i + 1];
                System.arraycopy(prefix, 0, out, 0, i);
                out[i] = (byte) (b + 1);
                return out;
            }
        }
        return null;
    }

    private static @Nullable Function readExactFixedValue(
            long ptr,
            int width,
            int buildType,
            int buildTag,
            int colType,
            int colTag,
            ScanRuntimeFilter desc
    ) {
        // Unsigned 32-bit / 16-bit types.
        if (colTag == ColumnType.IPv4) {
            return width == 4 ? new IPv4Constant(Unsafe.getInt(ptr)) : UNSUPPORTED_EXACT;
        }
        if (colTag == ColumnType.CHAR) {
            return width == 2 ? new CharConstant(Unsafe.getChar(ptr)) : UNSUPPORTED_EXACT;
        }
        // 128-bit and 256-bit types.
        if (colTag == ColumnType.UUID) {
            return width == 16 ? new UuidConstant(Unsafe.getLong(ptr), Unsafe.getLong(ptr + Long.BYTES)) : UNSUPPORTED_EXACT;
        }
        if (colTag == ColumnType.LONG128) {
            return width == 16 ? new Long128Constant(Unsafe.getLong(ptr), Unsafe.getLong(ptr + Long.BYTES)) : UNSUPPORTED_EXACT;
        }
        if (colTag == ColumnType.DECIMAL128) {
            return width == 16 ? new Decimal128Constant(Unsafe.getLong(ptr), Unsafe.getLong(ptr + Long.BYTES), colType) : UNSUPPORTED_EXACT;
        }
        if (colTag == ColumnType.DECIMAL256) {
            return width == 32 ? new Decimal256Constant(
                    Unsafe.getLong(ptr),
                    Unsafe.getLong(ptr + Long.BYTES),
                    Unsafe.getLong(ptr + 2L * Long.BYTES),
                    Unsafe.getLong(ptr + 3L * Long.BYTES),
                    colType
            ) : UNSUPPORTED_EXACT;
        }

        // Signed integral, temporal, and small decimal types (up to 64 bits).
        final long raw;
        switch (buildTag) {
            case ColumnType.BYTE, ColumnType.DECIMAL8 -> raw = Unsafe.getByte(ptr);
            case ColumnType.SHORT, ColumnType.DECIMAL16 -> raw = Unsafe.getShort(ptr);
            case ColumnType.INT, ColumnType.DECIMAL32 -> raw = Unsafe.getInt(ptr);
            case ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP, ColumnType.DECIMAL64 ->
                    raw = Unsafe.getLong(ptr);
            default -> {
                return UNSUPPORTED_EXACT;
            }
        }
        long val = raw;
        if (buildType != colType) {
            if (buildType == ColumnType.TIMESTAMP_MICRO && colType == ColumnType.TIMESTAMP_NANO) {
                if (val < MIN_MICRO_FOR_NANO || val > MAX_MICRO_FOR_NANO) {
                    return null;
                }
                val *= 1_000L;
            } else if (buildType == ColumnType.TIMESTAMP_NANO && colType == ColumnType.TIMESTAMP_MICRO) {
                if (Math.floorMod(val, 1_000L) != 0) {
                    return null;
                }
                val = Math.floorDiv(val, 1_000L);
            } else if (buildType == ColumnType.DATE && colType == ColumnType.TIMESTAMP_MICRO) {
                if (val < MIN_MILLI_FOR_MICRO || val > MAX_MILLI_FOR_MICRO) {
                    return null;
                }
                val *= 1_000L;
            } else if (buildType == ColumnType.DATE && colType == ColumnType.TIMESTAMP_NANO) {
                if (val < MIN_MILLI_FOR_NANO || val > MAX_MILLI_FOR_NANO) {
                    return null;
                }
                val *= 1_000_000L;
            } else if (buildType == ColumnType.TIMESTAMP_MICRO && colType == ColumnType.DATE) {
                if (Math.floorMod(val, 1_000L) != 0) {
                    return null;
                }
                val = Math.floorDiv(val, 1_000L);
            } else if (buildType == ColumnType.TIMESTAMP_NANO && colType == ColumnType.DATE) {
                if (Math.floorMod(val, 1_000_000L) != 0) {
                    return null;
                }
                val = Math.floorDiv(val, 1_000_000L);
            }
        }
        if (desc.isWidenedCast() && (val < desc.getNarrowedMinBound() || val > desc.getNarrowedMaxBound())) {
            return null;
        }
        return signed64ConstantChecked(colType, colTag, val);
    }

    private static @Nullable Function signed64Constant(int colType, int colTag, long val) {
        return switch (colTag) {
            case ColumnType.BYTE -> new ByteConstant((byte) val);
            case ColumnType.SHORT -> new ShortConstant((short) val);
            case ColumnType.INT -> new IntConstant((int) val);
            case ColumnType.LONG -> new LongConstant(val);
            case ColumnType.DATE -> new DateConstant(val);
            case ColumnType.TIMESTAMP -> new TimestampConstant(val, colType);
            case ColumnType.DECIMAL8 -> new Decimal8Constant((byte) val, colType);
            case ColumnType.DECIMAL16 -> new Decimal16Constant((short) val, colType);
            case ColumnType.DECIMAL32 -> new Decimal32Constant((int) val, colType);
            case ColumnType.DECIMAL64 -> new Decimal64Constant(val, colType);
            default -> null;
        };
    }

    private static @Nullable Function signed64ConstantChecked(int colType, int colTag, long val) {
        switch (colTag) {
            case ColumnType.BYTE -> {
                if (val < Byte.MIN_VALUE || val > Byte.MAX_VALUE) {
                    return null;
                }
            }
            case ColumnType.SHORT -> {
                if (val < Short.MIN_VALUE || val > Short.MAX_VALUE) {
                    return null;
                }
            }
            case ColumnType.INT -> {
                if (val <= Integer.MIN_VALUE || val > Integer.MAX_VALUE) {
                    return null;
                }
            }
            case ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP -> {
                if (val == Numbers.LONG_NULL) {
                    return null;
                }
            }
            case ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32, ColumnType.DECIMAL64 -> {
            }
            default -> {
                return UNSUPPORTED_EXACT;
            }
        }
        return signed64Constant(colType, colTag, val);
    }

    /**
     * Constant {@link VarcharFunction} backed directly by raw canonical UTF-8 bytes without SQL-literal quote
     * stripping or UTF-16 round-trip conversion.
     */
    private static final class RawUtf8Constant extends VarcharFunction implements ConstantFunction {
        private final Utf8String value;

        RawUtf8Constant(byte[] bytes) {
            boolean ascii = true;
            for (int i = 0, n = bytes.length; i < n; i++) {
                if (bytes[i] < 0) {
                    ascii = false;
                    break;
                }
            }
            this.value = new Utf8String(bytes, ascii);
        }

        @Override
        public Utf8Sequence getVarcharA(Record rec) {
            return value;
        }

        @Override
        public Utf8Sequence getVarcharB(Record rec) {
            return value;
        }

        @Override
        public int getVarcharSize(Record rec) {
            return value.size();
        }
    }
}
