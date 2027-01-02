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


package io.questdb.griffin.codegen;

import io.questdb.ParanoiaState;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.DecimalUtil;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.griffin.engine.functions.constants.TimestampConstant;
import io.questdb.griffin.engine.functions.constants.VarcharConstant;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ParquetPushdown;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimals;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Builds the Parquet row-group pushdown conditions operator planning records in a {@link ParquetPushdown}: instantiates
 * their values and names their columns in the source the conditions prune.
 */
public final class PushdownFilterConditionBuilder {
    private PushdownFilterConditionBuilder() {
    }

    /**
     * Returns the conditions the caller owns, or null when none survives instantiation: a DECIMAL constant that does not
     * fit the scale or the storage of its column drops its condition.
     *
     * @param sourceIndexes maps input positions to {@code source} positions; null when they coincide
     */
    public static @Nullable ObjList<PushdownFilterCondition> build(
            ParquetPushdown pushdown,
            OutputSchema input,
            RecordMetadata metadata,
            @Nullable IntList sourceIndexes,
            RecordMetadata source,
            FunctionInstantiator instantiator,
            SqlExecutionContext executionContext
    ) throws SqlException {
        ObjList<PushdownFilterCondition> result = null;
        PushdownFilterCondition condition = null;
        try {
            for (int i = 0, v = 0, r = 0, u = 0, n = pushdown.getConditionCount(); i < n; i++) {
                final int inputIndex = input.getColumnIndexById(pushdown.getColumnId(i));
                final int index = sourceIndexes == null ? inputIndex : sourceIndexes.getQuick(inputIndex);
                final int columnType = source.getColumnType(index);
                if (ParanoiaState.PLAN_PARANOIA_MODE && columnType != input.getColumnType(inputIndex)) {
                    throw new AssertionError("planned pushdown column type differs from its source");
                }
                final int op = pushdown.getOperation(i);
                condition = new PushdownFilterCondition(source.getColumnName(index), source.getWriterIndex(index), columnType,
                        op, pushdown.getReading(i));
                if (pushdown.isNullMatching(i)) {
                    condition.setNullMatching();
                }
                final int count = pushdown.getValueCount(i);
                boolean isPushable = true;
                if (count == ParquetPushdown.RANGE) {
                    final long lo = pushdown.getRangeLo(r);
                    final long hi = pushdown.getRangeHi(r);
                    r++;
                    if (op == PushdownFilterCondition.OP_BETWEEN) {
                        condition.addValueFunction(newRangeBoundConstant(lo, columnType));
                        condition.addValueFunction(newRangeBoundConstant(hi, columnType));
                    } else if (op == PushdownFilterCondition.OP_GE || op == PushdownFilterCondition.OP_GT) {
                        condition.addValueFunction(newRangeBoundConstant(lo, columnType));
                    } else {
                        condition.addValueFunction(newRangeBoundConstant(hi, columnType));
                    }
                } else if (count == ParquetPushdown.UTF8_VALUE) {
                    condition.addValueFunction(VarcharConstant.fromValue(pushdown.getUtf8Value(u++)));
                } else {
                    for (int k = 0; k < count && isPushable; k++) {
                        isPushable = addValue(condition, pushdown.getValue(v + k), input, metadata, instantiator, executionContext);
                    }
                    v += count;
                }
                if (isPushable) {
                    if (result == null) {
                        result = new ObjList<>();
                    }
                    result.add(condition);
                } else {
                    Misc.free(condition);
                }
                condition = null;
            }
            return result;
        } catch (Throwable th) {
            Misc.free(condition, th);
            Misc.freeObjList(result, th);
            throw th;
        }
    }

    /**
     * Instantiates the value and adds it to the condition, rescaled to the scale and storage of a DECIMAL column;
     * returns false when the constant does not fit them.
     */
    private static boolean addValue(
            PushdownFilterCondition condition,
            BoundExpression value,
            OutputSchema input,
            RecordMetadata metadata,
            FunctionInstantiator instantiator,
            SqlExecutionContext executionContext
    ) throws SqlException {
        Function function = instantiator.instantiate(value, input, metadata, executionContext);
        if (!function.isConstantOrRuntimeConstant()) {
            condition.addValueFunction(function);
            if (ParanoiaState.PLAN_PARANOIA_MODE) {
                throw new AssertionError("planned pushdown value is neither a constant nor a runtime constant");
            }
            return false;
        }
        final int columnType = condition.getColumnType();
        final int type = function.getType();
        if (ColumnType.isDecimal(columnType) && ColumnType.isDecimal(type) && !PushdownFilterCondition.isSameDecimalStorage(columnType, type)) {
            if (!function.isConstant()) {
                condition.addValueFunction(function);
                if (ParanoiaState.PLAN_PARANOIA_MODE) {
                    throw new AssertionError("planned pushdown DECIMAL value of another storage is not a constant");
                }
                return false;
            }
            final Function rescaled;
            try {
                rescaled = rescaleDecimalForPushdown(function, columnType, executionContext);
            } catch (Throwable th) {
                Misc.free(function, th);
                throw th;
            }
            if (rescaled == null) {
                condition.addValueFunction(function);
                return false;
            }
            function = rescaled;
        }
        condition.addValueFunction(function);
        return true;
    }

    private static Function newRangeBoundConstant(long value, int columnType) {
        if (ColumnType.isTimestamp(columnType) || columnType == ColumnType.DATE) {
            return TimestampConstant.newInstance(value, ColumnType.getTimestampType(columnType));
        }
        return switch (ColumnType.tagOf(columnType)) {
            case ColumnType.LONG -> LongConstant.newInstance(value);
            case ColumnType.INT, ColumnType.SHORT, ColumnType.BYTE -> IntConstant.newInstance((int) value);
            default ->
                    throw new IllegalStateException("unexpected range pushdown column type: " + ColumnType.nameOf(columnType));
        };
    }

    /**
     * Rebuilds the constant DECIMAL function, of another storage tag or scale than the DECIMAL column of
     * {@code columnType}, at the column's, which {@link io.questdb.griffin.engine.table.ParquetRowGroupFilter#prepareFilterList}
     * relies on when it dispatches {@code getDecimal<N>} based on the column tag and pushes the raw bytes against
     * Parquet row group statistics. Returns {@code null} when the constant cannot be expressed at the column's scale
     * (lossy scale-down) or does not fit in the column's storage size, which drops the condition. On a successful
     * rebuild it closes the function, and the new constant takes its place.
     */
    private static @Nullable Function rescaleDecimalForPushdown(Function function, int columnType, SqlExecutionContext executionContext) {
        final int columnScale = ColumnType.getDecimalScale(columnType);
        final int columnPrecision = ColumnType.getDecimalPrecision(columnType);
        final Decimal256 d256 = executionContext.getDecimal256();
        DecimalUtil.load(d256, executionContext.getDecimal128(), function, null);
        if (d256.isNull()) {
            function.close();
            return DecimalUtil.createNullDecimalConstant(columnPrecision, columnScale);
        }
        try {
            d256.rescale(columnScale);
        } catch (NumericException e) {
            return null;
        }
        if (!d256.fitsInStorageSizePow2(Decimals.getStorageSizePow2(columnPrecision))) {
            return null;
        }
        function.close();
        return DecimalUtil.createDecimalConstant(d256, columnPrecision, columnScale);
    }
}
