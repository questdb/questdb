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

package io.questdb.griffin.batch.agg;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptBlock;
import io.questdb.griffin.batch.scan.ParquetStatsRequest;
import io.questdb.griffin.batch.scan.ScanAccess;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Decimals;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * Direct-from-metadata evaluator for eligible single-group Parquet aggregates
 * ({@code COUNT(*)}, {@code COUNT(col)}, {@code MIN(col)}, {@code MAX(col)}) embedded inside
 * {@link HashGroupBy}. When {@link #tryRead(ScanAccess, SqlExecutionContext)} succeeds, emits
 * the single aggregate row without launching scan drivers or reading column data chunks; when it
 * returns {@code false}, {@link HashGroupBy} runs its normal parallel batch aggregation unchanged.
 */
final class ParquetMetadataAgg implements QuietCloseable {
    private static final byte KIND_COUNT = 1;
    private static final byte KIND_COUNT_STAR = 0;
    private static final byte KIND_MAX = 3;
    private static final byte KIND_MIN = 2;

    private final int[] argTypes;
    private final byte[] callKinds;
    private final int[] callReqSlots;
    private final int columnCount;
    private final ParquetStatsRequest request;
    private final KeptBlock result;
    private final int[] resultTypes;

    ParquetMetadataAgg(GroupSpec spec, @Nullable ExecutionMemory memory) {
        assert spec.isParquetMetadataAgg();
        final ObjList<FunctionExpression> calls = spec.getCalls();
        final OutputSchema inputSchema = spec.getSchema();
        final RecordMetadata inputMeta = spec.getInput();
        final RecordMetadata outMeta = spec.getMetadata();

        this.columnCount = calls.size();
        this.callKinds = new byte[columnCount];
        this.callReqSlots = new int[columnCount];
        this.resultTypes = new int[columnCount];
        this.argTypes = new int[columnCount];

        final int[] tmpCols = new int[columnCount];
        final int[] tmpTypes = new int[columnCount];
        final int[] tmpFlags = new int[columnCount];
        int reqCount = 0;

        for (int i = 0; i < columnCount; i++) {
            final FunctionExpression call = calls.getQuick(i);
            final AggregateLowering.Family family = call.getOverload().getAggregateLowering();
            assert family != null;
            this.resultTypes[i] = ColumnType.setDesignatedTimestampBit(outMeta.getColumnType(i), false);
            if (family == AggregateLowering.Family.COUNT_STAR) {
                this.callKinds[i] = KIND_COUNT_STAR;
                this.callReqSlots[i] = -1;
                this.argTypes[i] = ColumnType.UNDEFINED;
                continue;
            }
            final ColumnExpression col = (ColumnExpression) call.argumentAt(0);
            final int inputCol = inputSchema.getColumnIndexById(col.getColumnId());
            assert inputCol >= 0 && inputCol < inputMeta.getColumnCount();
            final int colType = ColumnType.setDesignatedTimestampBit(inputMeta.getColumnType(inputCol), false);
            final int flag;
            final byte kind;
            switch (family) {
                case COUNT -> {
                    kind = KIND_COUNT;
                    flag = ParquetStatsRequest.NEED_COUNT;
                }
                case MIN -> {
                    kind = KIND_MIN;
                    flag = ParquetStatsRequest.NEED_MIN;
                }
                case MAX -> {
                    kind = KIND_MAX;
                    flag = ParquetStatsRequest.NEED_MAX;
                }
                default -> throw new AssertionError("unexpected parquet metadata agg family: " + family);
            }
            this.callKinds[i] = kind;
            this.argTypes[i] = colType;

            int slot = -1;
            for (int k = 0; k < reqCount; k++) {
                if (tmpCols[k] == inputCol) {
                    slot = k;
                    break;
                }
            }
            if (slot < 0) {
                slot = reqCount++;
                tmpCols[slot] = inputCol;
                tmpTypes[slot] = colType;
                tmpFlags[slot] = flag;
            } else {
                tmpFlags[slot] |= flag;
            }
            this.callReqSlots[i] = slot;
        }

        final int[] reqCols = new int[reqCount];
        final int[] reqTypes = new int[reqCount];
        final int[] reqFlags = new int[reqCount];
        System.arraycopy(tmpCols, 0, reqCols, 0, reqCount);
        System.arraycopy(tmpTypes, 0, reqTypes, 0, reqCount);
        System.arraycopy(tmpFlags, 0, reqFlags, 0, reqCount);
        this.request = new ParquetStatsRequest(reqCols, reqTypes, reqFlags);
        this.result = new KeptBlock(memory);
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        result.destroy();
        failure = Misc.freeBestEffort(failure, request);
        CairoException.rethrowCleanupFailure(failure);
    }

    void emit(BatchView output, @Nullable MemoryTracker tracker) {
        final long address = result.get((long) columnCount * Long.BYTES, tracker);
        for (int i = 0; i < columnCount; i++) {
            final long colAddr = address + (long) i * Long.BYTES;
            final int resType = resultTypes[i];
            final int width = ColumnType.sizeOf(resType);
            assert width > 0 && width <= Long.BYTES;
            switch (callKinds[i]) {
                case KIND_COUNT_STAR -> Unsafe.putLong(colAddr, request.getTotalRows());
                case KIND_COUNT -> Unsafe.putLong(colAddr, request.getNonNullCount(callReqSlots[i]));
                case KIND_MIN, KIND_MAX -> {
                    final int slot = callReqSlots[i];
                    final boolean hasVal = request.hasValue(slot);
                    final long bits = callKinds[i] == KIND_MIN ? request.getMinBits(slot) : request.getMaxBits(slot);
                    writeExtremumValue(colAddr, argTypes[i], resType, hasVal, bits);
                }
                default -> throw new AssertionError();
            }
            final ColumnView column = output.getColumn(i);
            column.of(ColumnView.LAYOUT_FIXED, colAddr, width, 0, 0, null);
            column.markLasting();
            column.mapIdentity(0);
        }
        output.setRowCount(1);
        output.clearRowIds();
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        result.release();
        try {
            request.release();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        return failure;
    }

    boolean tryRead(ScanAccess access, SqlExecutionContext context) {
        request.reset();
        return access.tryReadParquetColumnStats(request, context.getCircuitBreaker(), context.getMemoryTracker());
    }

    private static void writeExtremumValue(long colAddr, int argType, int resType, boolean hasVal, long bits) {
        final int argTag = ColumnType.tagOf(argType);
        final int resTag = ColumnType.tagOf(resType);
        switch (resTag) {
            case ColumnType.DOUBLE -> {
                if (!hasVal) {
                    Unsafe.putDouble(colAddr, Double.NaN);
                } else if (argTag == ColumnType.BOOLEAN) {
                    Unsafe.putDouble(colAddr, bits != 0L ? 1.0d : 0.0d);
                } else {
                    Unsafe.putLong(colAddr, bits);
                }
            }
            case ColumnType.FLOAT -> {
                if (!hasVal) {
                    Unsafe.putFloat(colAddr, Float.NaN);
                } else {
                    Unsafe.putInt(colAddr, (int) bits);
                }
            }
            case ColumnType.INT -> Unsafe.putInt(colAddr, hasVal ? (int) bits : Numbers.INT_NULL);
            case ColumnType.CHAR -> Unsafe.putChar(colAddr, hasVal ? (char) bits : (char) 0);
            case ColumnType.IPv4 -> Unsafe.putInt(colAddr, hasVal ? (int) bits : Numbers.IPv4_NULL);
            case ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP ->
                    Unsafe.putLong(colAddr, hasVal ? bits : Numbers.LONG_NULL);
            case ColumnType.DECIMAL8 -> Unsafe.putByte(colAddr, hasVal ? (byte) bits : Decimals.DECIMAL8_NULL);
            case ColumnType.DECIMAL16 -> Unsafe.putShort(colAddr, hasVal ? (short) bits : Decimals.DECIMAL16_NULL);
            case ColumnType.DECIMAL32 -> Unsafe.putInt(colAddr, hasVal ? (int) bits : Decimals.DECIMAL32_NULL);
            case ColumnType.DECIMAL64 -> Unsafe.putLong(colAddr, hasVal ? bits : Decimals.DECIMAL64_NULL);
            default ->
                    throw new AssertionError("unexpected parquet metadata agg result type: " + ColumnType.nameOf(resType));
        }
    }
}
