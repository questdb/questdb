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
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.constants.TimestampConstant;
import io.questdb.griffin.engine.table.PushdownFilterExtractor.PushdownFilterCondition;
import io.questdb.griffin.engine.table.PushdownFilterExtractor;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ParquetPushdown;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Builds the Parquet row-group pushdown conditions operator planning records in a {@link ParquetPushdown}: instantiates
 * their values and names their columns in the source the conditions prune.
 */
final class PushdownFilterConditionBuilder {
    private PushdownFilterConditionBuilder() {
    }

    /**
     * Returns the conditions the caller owns, or null when none survives instantiation: a DECIMAL constant that does not
     * fit the scale or the storage of its column drops its condition.
     *
     * @param sourceIndexes maps input positions to {@code source} positions; null when they coincide
     */
    static @Nullable ObjList<PushdownFilterCondition> build(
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
            for (int i = 0, v = 0, r = 0, n = pushdown.getConditionCount(); i < n; i++) {
                final int inputIndex = input.getColumnIndexById(pushdown.getColumnId(i));
                final int index = sourceIndexes == null ? inputIndex : sourceIndexes.getQuick(inputIndex);
                final int columnType = source.getColumnType(index);
                if (ParanoiaState.PLAN_PARANOIA_MODE && columnType != input.getColumnType(inputIndex)) {
                    throw new AssertionError("planned pushdown column type differs from its source");
                }
                condition = new PushdownFilterCondition(source.getColumnName(index), source.getWriterIndex(index), columnType,
                        pushdown.getOperation(i), pushdown.getReading(i));
                if (pushdown.isNullMatching(i)) {
                    condition.setNullMatching();
                }
                final int count = pushdown.getValueCount(i);
                boolean isPushable = true;
                if (count == ParquetPushdown.RANGE) {
                    final int timestampType = ColumnType.getTimestampType(columnType);
                    condition.addValueFunction(TimestampConstant.newInstance(pushdown.getRangeLo(r), timestampType));
                    condition.addValueFunction(TimestampConstant.newInstance(pushdown.getRangeHi(r), timestampType));
                    r++;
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
        if (ColumnType.isDecimal(columnType) && ColumnType.isDecimal(type) && !PushdownFilterExtractor.isSameDecimalStorage(columnType, type)) {
            if (!function.isConstant()) {
                condition.addValueFunction(function);
                if (ParanoiaState.PLAN_PARANOIA_MODE) {
                    throw new AssertionError("planned pushdown DECIMAL value of another storage is not a constant");
                }
                return false;
            }
            final Function rescaled;
            try {
                rescaled = PushdownFilterExtractor.rescaleDecimalForPushdown(function, columnType, executionContext);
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
}
