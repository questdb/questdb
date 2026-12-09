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

package io.questdb.griffin;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.engine.functions.constants.TimestampConstant;
import io.questdb.griffin.engine.table.PushdownFilterExtractor.PushdownFilterCondition;
import io.questdb.griffin.engine.table.PushdownFilterExtractor;
import io.questdb.griffin.model.IntervalSearch;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;

/**
 * Derives Parquet row-group pushdown conditions from a bound residual predicate.
 */
public final class ParquetPushdownExtractor {
    private final ObjList<BoundExpression> conditionValues;
    private final ObjList<PushdownFilterCondition> conditions = new ObjList<>();
    private final IntList valueCounts;

    public ParquetPushdownExtractor(ObjList<BoundExpression> conditionValues, IntList valueCounts) {
        this.conditionValues = conditionValues;
        this.valueCounts = valueCounts;
    }

    /**
     * Returns the conditions the caller owns, or null when none survive compilation.
     *
     * @param sourceIndexes maps input positions to {@code source} positions; null when they coincide
     */
    public ObjList<PushdownFilterCondition> extract(
            BoundExpression predicate,
            OutputSchema input,
            RecordMetadata metadata,
            IntList sourceIndexes,
            RecordMetadata source,
            FunctionInstantiator instantiator,
            SqlExecutionContext executionContext
    ) throws SqlException {
        conditions.clear();
        conditionValues.clear();
        valueCounts.clear();
        ObjList<PushdownFilterCondition> result = null;
        try {
            collect(predicate, input, sourceIndexes, source);
            for (int i = 0, v = 0, n = conditions.size(); i < n; i++) {
                final PushdownFilterCondition condition = conditions.getQuick(i);
                final int count = valueCounts.getQuick(i);
                boolean isConstant = true;
                for (int k = 0; k < count && isConstant; k++) {
                    isConstant = addValue(condition, conditionValues.getQuick(v + k), input, metadata, instantiator, executionContext);
                }
                v += count;
                if (isConstant) {
                    if (result == null) {
                        result = new ObjList<>();
                    }
                    result.add(condition);
                    conditions.setQuick(i, null);
                } else {
                    conditions.setQuick(i, null);
                    Misc.free(condition);
                }
            }
            return result;
        } catch (Throwable th) {
            Misc.freeObjList(conditions, th);
            Misc.freeObjList(result, th);
            throw th;
        } finally {
            conditions.clear();
            conditionValues.clear();
            valueCounts.clear();
        }
    }

    private static boolean addValue(
            PushdownFilterCondition condition,
            BoundExpression value,
            OutputSchema input,
            RecordMetadata metadata,
            FunctionInstantiator instantiator,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (LogicalPlans.hasSubquery(value)) {
            return false;
        }
        Function function = instantiator.instantiate(value, input, metadata, executionContext);
        if (!function.isConstantOrRuntimeConstant()) {
            condition.addValueFunction(function);
            return false;
        }
        final int columnType = condition.getColumnType();
        if (ColumnType.isDecimal(columnType) && ColumnType.isDecimal(function.getType())) {
            final int type = function.getType();
            final boolean isSameStorage = ColumnType.tagOf(columnType) == ColumnType.tagOf(type)
                    && ColumnType.getDecimalScale(columnType) == ColumnType.getDecimalScale(type);
            final Function rescaled;
            if (isSameStorage) {
                rescaled = function;
            } else if (function.isConstant()) {
                try {
                    rescaled = PushdownFilterExtractor.rescaleDecimalForPushdown(function, columnType, executionContext);
                } catch (Throwable th) {
                    Misc.free(function, th);
                    throw th;
                }
            } else {
                rescaled = null;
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

    private static int complement(int operation) {
        return switch (operation) {
            case PushdownFilterExtractor.OP_LT -> PushdownFilterExtractor.OP_GE;
            case PushdownFilterExtractor.OP_LE -> PushdownFilterExtractor.OP_GT;
            case PushdownFilterExtractor.OP_GT -> PushdownFilterExtractor.OP_LE;
            case PushdownFilterExtractor.OP_GE -> PushdownFilterExtractor.OP_LT;
            default -> PushdownFilterExtractor.OP_UNSUPPORTED;
        };
    }

    private static int flip(int operation) {
        return switch (operation) {
            case PushdownFilterExtractor.OP_LT -> PushdownFilterExtractor.OP_GT;
            case PushdownFilterExtractor.OP_LE -> PushdownFilterExtractor.OP_GE;
            case PushdownFilterExtractor.OP_GT -> PushdownFilterExtractor.OP_LT;
            case PushdownFilterExtractor.OP_GE -> PushdownFilterExtractor.OP_LE;
            default -> operation;
        };
    }

    private static boolean isNull(BoundExpression expression) {
        return expression instanceof ConstantExpression && expression.getDataType() == ColumnType.NULL;
    }

    private static int operation(String name) {
        return switch (name) {
            case "=" -> PushdownFilterExtractor.OP_EQ;
            case "<" -> PushdownFilterExtractor.OP_LT;
            case "<=" -> PushdownFilterExtractor.OP_LE;
            case ">" -> PushdownFilterExtractor.OP_GT;
            case ">=" -> PushdownFilterExtractor.OP_GE;
            case "!=", "<>" -> PushdownFilterExtractor.OP_IS_NOT_NULL;
            default -> PushdownFilterExtractor.OP_UNSUPPORTED;
        };
    }

    private static int sourceIndex(BoundExpression expression, OutputSchema input, IntList sourceIndexes) {
        if (!(expression instanceof ColumnExpression column) || !column.isDirectReference()) {
            return -1;
        }
        final int index = input.getColumnIndexById(column.getColumnId());
        return index < 0 || sourceIndexes == null ? index : sourceIndexes.getQuick(index);
    }

    private PushdownFilterCondition add(RecordMetadata source, int index, int operation, BoundExpression value, TemporalReading reading) {
        final PushdownFilterCondition condition = new PushdownFilterCondition(source.getColumnName(index), source.getWriterIndex(index),
                source.getColumnType(index), operation, reading);
        conditions.add(condition);
        valueCounts.add(value == null ? 0 : 1);
        if (value != null) {
            conditionValues.add(value);
        }
        return condition;
    }

    private void collect(BoundExpression expression, OutputSchema input, IntList sourceIndexes, RecordMetadata source) {
        if (!(expression instanceof FunctionExpression call)) {
            return;
        }
        final String name = call.getName();
        if (call.isAnd()) {
            collect(call.argumentAt(0), input, sourceIndexes, source);
            collect(call.argumentAt(1), input, sourceIndexes, source);
        } else if (call.isOr()) {
            collectOr(call, input, sourceIndexes, source);
        } else if (call.isMembershipTest() && call.getArgumentCount() >= 2) {
            final int index = sourceIndex(call.argumentAt(0), input, sourceIndexes);
            if (index >= 0) {
                collectIn(call, source, index);
            }
        } else if ("between".equals(name) && call.getArgumentCount() == 3) {
            final int index = sourceIndex(call.argumentAt(0), input, sourceIndexes);
            if (index >= 0) {
                conditions.add(new PushdownFilterCondition(source.getColumnName(index), source.getWriterIndex(index),
                        source.getColumnType(index), PushdownFilterExtractor.OP_BETWEEN, call.getOverload().getFactory().getTemporalReading(1)));
                valueCounts.add(2);
                conditionValues.add(call.argumentAt(1));
                conditionValues.add(call.argumentAt(2));
            }
        } else if (call.getArgumentCount() == 2) {
            collectComparison(call, false, input, sourceIndexes, source);
        } else if (call.getArgumentCount() == 1 && "not".equals(name) && call.argumentAt(0) instanceof FunctionExpression comparison
                && comparison.getArgumentCount() == 2) {
            collectComparison(comparison, true, input, sourceIndexes, source);
        }
    }

    /**
     * Collects an IN over the column at {@code index} of {@code source}. An IN that searches intervals, see
     * {@link io.questdb.griffin.FunctionFactory#isIntervalSearch()}, reads text by its own rule: the binder parsed
     * constant text that spells intervals into them, see {@link ConstantExpression#getIntervalSearch}, and the IN reads
     * runtime text when it runs. The condition reads those intervals and never the text, so an IN that searches
     * intervals prunes by them, see {@link #collectIntervalIn}, and an IN over runtime text is not pushed.
     */
    private void collectIn(FunctionExpression call, RecordMetadata source, int index) {
        final int type = source.getColumnType(index);
        final int count = call.getArgumentCount();
        if (call.getOverload().getFactory().isIntervalSearch() && (ColumnType.isTimestamp(type) || type == ColumnType.DATE)) {
            boolean hasIntervals = false;
            for (int i = 1; i < count; i++) {
                final BoundExpression element = call.argumentAt(i);
                if (element instanceof ConstantExpression constant && constant.getIntervalSearch() != null) {
                    hasIntervals = true;
                } else if (ColumnType.isSymbolOrStringOrVarchar(element.getDataType())) {
                    return;
                }
            }
            if (hasIntervals) {
                collectIntervalIn(call, source, index);
                return;
            }
        }
        conditions.add(new PushdownFilterCondition(source.getColumnName(index), source.getWriterIndex(index), type));
        valueCounts.add(count - 1);
        for (int i = 1; i < count; i++) {
            conditionValues.add(call.argumentAt(i));
        }
    }

    /**
     * Collects an IN over a TIMESTAMP or DATE column that searches the intervals the binder parsed from text: a
     * BETWEEN over the hull of those intervals and of the instants of the other elements, at the precision of the
     * intervals, which the pruner reads at the column's, see {@link TemporalReading#SYMMETRIC}, or IS NULL when the IN
     * searches NULL alone. The hull keeps every row group with a row the IN keeps. The IN is not pushed when an element
     * is no constant, spells a date variable, whose intervals depend on when the query runs, or is neither intervals
     * nor an instant, or when the IN searches NULL beside an instant.
     */
    private void collectIntervalIn(FunctionExpression call, RecordMetadata source, int index) {
        final int type = source.getColumnType(index);
        final int timestampType = ColumnType.getTimestampType(type);
        final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
        long lo = Long.MAX_VALUE;
        long hi = Long.MIN_VALUE;
        boolean isNullSearched = false;
        for (int i = 1, n = call.getArgumentCount(); i < n; i++) {
            if (!(call.argumentAt(i) instanceof ConstantExpression element)) {
                return;
            }
            final IntervalSearch search = element.getIntervalSearch();
            if (search != null) {
                final LongList intervals = search.getIntervals();
                if (intervals == null) {
                    return;
                }
                assert search.getTimestampType() == timestampType : "intervals parsed at another precision";
                for (int k = 0, m = intervals.size(); k < m; k += 2) {
                    final long intervalLo = intervals.getQuick(k);
                    if (intervalLo == Numbers.LONG_NULL) {
                        isNullSearched = true;
                    } else {
                        lo = Math.min(lo, intervalLo);
                        hi = Math.max(hi, intervals.getQuick(k + 1));
                    }
                }
            } else if (element.isNull()) {
                isNullSearched = true;
            } else {
                final int elementType = element.getDataType();
                if (!ColumnType.isTimestamp(elementType) && elementType != ColumnType.DATE) {
                    return;
                }
                lo = Math.min(lo, driver.floorFrom(element.getLongValue(), elementType));
                hi = Math.max(hi, driver.ceilFrom(element.getLongValue(), elementType));
            }
        }
        if (isNullSearched) {
            if (lo > hi) {
                assert PushdownFilterExtractor.isNullOpPushable(type, PushdownFilterExtractor.OP_IS_NULL) : "temporal NULL not pushable";
                add(source, index, PushdownFilterExtractor.OP_IS_NULL, null, TemporalReading.EXACT);
            }
            return;
        }
        if (lo > hi) {
            return;
        }
        final PushdownFilterCondition condition = add(source, index, PushdownFilterExtractor.OP_BETWEEN, null, TemporalReading.SYMMETRIC);
        condition.addValueFunction(TimestampConstant.newInstance(lo, timestampType));
        condition.addValueFunction(TimestampConstant.newInstance(hi, timestampType));
    }

    /**
     * Collects a comparison of a column with a value. A negated range comparison keeps the rows its complement keeps
     * and every NULL row, so its condition carries the complementary operation and prunes only row groups without NULLs.
     */
    private void collectComparison(FunctionExpression call, boolean negated, OutputSchema input, IntList sourceIndexes, RecordMetadata source) {
        final int operation = operation(call.getName());
        if (operation == PushdownFilterExtractor.OP_UNSUPPORTED || negated && complement(operation) == PushdownFilterExtractor.OP_UNSUPPORTED) {
            return;
        }
        int index = sourceIndex(call.argumentAt(0), input, sourceIndexes);
        int valueIndex = 1;
        int effective = operation;
        if (index < 0 || call.argumentAt(1) instanceof ColumnExpression) {
            if (call.argumentAt(0) instanceof ColumnExpression) {
                return;
            }
            index = sourceIndex(call.argumentAt(1), input, sourceIndexes);
            valueIndex = 0;
            effective = flip(operation);
        }
        if (index < 0) {
            return;
        }
        final BoundExpression value = call.argumentAt(valueIndex);
        // a negated comparison reads its value as the comparison does: NOT (ts < x) is ts >= x
        final TemporalReading reading = call.getOverload().getFactory().getTemporalReading(valueIndex);
        final int type = source.getColumnType(index);
        if (negated) {
            if (!isNull(value)) {
                add(source, index, complement(effective), value, reading).setNullMatching();
            }
        } else if (operation == PushdownFilterExtractor.OP_IS_NOT_NULL) {
            if (isNull(value) && PushdownFilterExtractor.isNullOpPushable(type, PushdownFilterExtractor.OP_IS_NOT_NULL)) {
                add(source, index, PushdownFilterExtractor.OP_IS_NOT_NULL, null, reading);
            }
        } else if (operation == PushdownFilterExtractor.OP_EQ && isNull(value)) {
            if (PushdownFilterExtractor.isNullOpPushable(type, PushdownFilterExtractor.OP_IS_NULL)) {
                add(source, index, PushdownFilterExtractor.OP_IS_NULL, null, reading);
            }
        } else {
            add(source, index, effective, value, reading);
        }
    }

    private void collectOr(FunctionExpression call, OutputSchema input, IntList sourceIndexes, RecordMetadata source) {
        final int valueStart = conditionValues.size();
        final int index = collectOrValues(call, input, sourceIndexes, -1);
        if (index < 0) {
            conditionValues.setPos(valueStart);
            return;
        }
        conditions.add(new PushdownFilterCondition(source.getColumnName(index), source.getWriterIndex(index), source.getColumnType(index)));
        valueCounts.add(conditionValues.size() - valueStart);
    }

    /**
     * Returns the common source column of an OR chain of equalities, or -1.
     */
    private int collectOrValues(BoundExpression expression, OutputSchema input, IntList sourceIndexes, int index) {
        if (!(expression instanceof FunctionExpression call) || call.getArgumentCount() != 2) {
            return -1;
        }
        if (call.isOr()) {
            final int left = collectOrValues(call.argumentAt(0), input, sourceIndexes, index);
            return left < 0 ? -1 : collectOrValues(call.argumentAt(1), input, sourceIndexes, left);
        }
        if (!"=".equals(call.getName())) {
            return -1;
        }
        int column = sourceIndex(call.argumentAt(0), input, sourceIndexes);
        BoundExpression value = call.argumentAt(1);
        if (column < 0 || value instanceof ColumnExpression) {
            if (call.argumentAt(0) instanceof ColumnExpression) {
                return -1;
            }
            column = sourceIndex(call.argumentAt(1), input, sourceIndexes);
            value = call.argumentAt(0);
        }
        if (column < 0 || index >= 0 && column != index) {
            return -1;
        }
        conditionValues.add(value);
        return column;
    }
}
