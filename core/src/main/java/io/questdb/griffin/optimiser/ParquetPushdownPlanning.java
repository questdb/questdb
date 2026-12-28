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

package io.questdb.griffin.optimiser;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.griffin.TemporalReading;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.griffin.model.IntervalSearch;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ParquetPushdown;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import org.jetbrains.annotations.Nullable;

/**
 * Derives the Parquet row-group pushdown conditions of a predicate, see {@link ParquetPushdown}: the comparisons, IN
 * lists, BETWEENs and OR chains of equalities of the conjuncts that compare a column the node reads directly with
 * values that are constants or runtime constants and read no sub-query. The generator instantiates the values and
 * builds the conditions the pruner reads.
 */
final class ParquetPushdownPlanning {
    private ParquetPushdownPlanning() {
    }

    /**
     * Reports whether a null predicate over this column type may drive row group pruning.
     * <p>
     * Pruning is exact only where the parquet null bit and the SQL NULL denote the same rows.
     * The parquet writer marks column-top rows - rows that predate the ADD COLUMN - with
     * definition level 0, and decides every other row's null bit through its {@code Nullable}
     * impl in {@code core/rust/qdbr/src/parquet_write/mod.rs}. Two type groups break the
     * correspondence, in opposite directions:
     * <ul>
     * <li>BOOLEAN, BYTE and SHORT carry no null sentinel, so {@code EqBooleanFunctionFactory},
     * {@code EqByteFunctionFactory} and {@code EqShortFunctionFactory} fold a null constant to
     * {@code BooleanConstant.FALSE} and every stored row is non-null - a column-top row reads
     * back as 0/false, a legitimate value. A row group built entirely from column-top rows
     * reports {@code null_count == num_values}, which
     * {@link io.questdb.griffin.engine.table.ParquetRowGroupFilter ParquetRowGroupFilter} would
     * discard for IS NOT NULL even though every one of its rows matches. Neither direction may
     * consult the file's null bit.</li>
     * <li>CHAR, FLOAT and DOUBLE call more values NULL than the writer marks null, so parquet
     * nulls are a strict subset of SQL NULLs. IS NOT NULL still prunes exactly - a row group
     * with {@code null_count == num_values} holds only NULLs, so no row matches - but IS NULL
     * does not: {@code null_count == 0} no longer implies the group holds no NULL. CHAR's null
     * is {@code Numbers.CHAR_NULL} while the writer's {@code Nullable} impl for {@code u16}
     * reports every stored value non-null; {@code Numbers.isNull(double)} masks
     * {@code EXP_BIT_MASK} and {@code isNull(float)} tests {@code isInfinite}, so both count
     * +/-Infinity as NULL, while the writer's impls for {@code f32}/{@code f64} test only
     * {@code is_nan()} and {@code simd.rs} compares strictly greater than the infinity bits.
     * A stored CHAR_NULL or infinity therefore reaches the file as a non-null value, and a row
     * group of them reports {@code null_count == 0} while every row matches IS NULL.</li>
     * </ul>
     * Every other type's null detection - a {@code Nullable} impl for the fixed-size types, a
     * length or key check for the variable-size ones, which do not implement that trait -
     * recognises the same values SQL does, so both directions stay exact. That includes IPv4,
     * whose in-band 0 the writer does map to a parquet null.
     * <p>
     * This gates on the column's <em>metadata</em> type; soundness also needs the file's stored
     * type to agree, which {@code ParquetRowGroupFilter} enforces separately by dropping any
     * condition whose parquet column type differs, before it reaches the null-op branch.
     * <p>
     * Relaxing either arm would recover no pruning, so the two {@code false} answers cost nothing.
     * The native side declines the same skips independently: {@code writer_undercounts_nulls}
     * refuses the {@code null_count == 0} skip for CHAR, FLOAT and DOUBLE, and
     * {@code is_null_free_type} refuses the {@code null_count == num_values} skip for BOOLEAN, BYTE
     * and SHORT, both in {@code parquet_read::row_groups} and its {@code parquet_metadata::skip}
     * twin. A newly pushed condition would therefore prune nothing and merely mark pushdown active,
     * which costs the page frame cursor its up-front {@code size()}. For BOOLEAN, BYTE and SHORT it
     * would also reopen the {@code filter == null} alongside active pushdown state that
     * {@code ParquetRowGroupPruningTest.testLimitOverConstantFoldedByteNullFilter} pins closed,
     * because {@code b IS NOT NULL} folds to a constant TRUE the code generator drops. The
     * remaining pair - IS NULL over those three - folds to a constant FALSE that
     * {@code SqlCodeGenerator} replaces with an empty factory, so no scan runs there to prune.
     */
    static boolean isNullOpPushable(int columnType, int opType) {
        return switch (ColumnType.tagOf(columnType)) {
            case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT -> false;
            case ColumnType.CHAR, ColumnType.FLOAT, ColumnType.DOUBLE ->
                    opType == PushdownFilterCondition.OP_IS_NOT_NULL;
            default -> true;
        };
    }

    /**
     * Records in the source's pushdown the conditions of the predicate the generator filters the rows of the function
     * source by, when {@code isPruningEnabled}.
     */
    static void plan(FunctionSourcePlan source, BoundExpression predicate, boolean isPruningEnabled) {
        plan(predicate, source.getOutput(), source.getSourceColumnIndexes(), isPruningEnabled, source.getPushdown());
    }

    /**
     * Records in the scan's pushdown the conditions of its predicate, see {@link PlanToFactoryRules#pushdownPredicate},
     * when {@code isPruningEnabled}.
     */
    static void plan(ScanPlan scan, boolean isPruningEnabled) {
        plan(PlanToFactoryRules.pushdownPredicate(scan), scan.getOutput(), null, isPruningEnabled, scan.getPushdown());
    }

    /**
     * Records in {@code target} the conditions of the predicate over a node with output {@code input}, whose source
     * holds its columns at {@code sourceIndexes}, if given, when {@code isPruningEnabled} and there is a predicate.
     */
    static void plan(@Nullable BoundExpression predicate, OutputSchema input, @Nullable IntList sourceIndexes, boolean isPruningEnabled,
                     ParquetPushdown target) {
        target.clear();
        if (isPruningEnabled && predicate != null) {
            target.setPushed(true);
            collect(predicate, input, sourceIndexes, target);
        }
    }

    private static void collect(BoundExpression expression, OutputSchema input, @Nullable IntList sourceIndexes, ParquetPushdown target) {
        if (!(expression instanceof FunctionExpression call)) {
            return;
        }
        final String name = call.getIntrinsicName();
        if (call.isAnd()) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                collect(call.argumentAt(i), input, sourceIndexes, target);
            }
        } else if (call.isOr()) {
            final int valueMark = target.valueMark();
            final int columnId = collectOrValues(call, input, sourceIndexes, -1, target);
            commit(target, columnId, PushdownFilterCondition.OP_EQ, TemporalReading.EXACT, false, valueMark, input);
        } else if (call.isMembershipTest() && call.getOverload().isIntrinsic() && call.getArgumentCount() >= 2) {
            final int columnId = columnId(call.argumentAt(0), input, sourceIndexes);
            if (columnId >= 0) {
                collectIn(call, columnId, input, target);
            }
        } else if ("between".equals(name) && call.getArgumentCount() == 3) {
            final int columnId = columnId(call.argumentAt(0), input, sourceIndexes);
            if (columnId >= 0) {
                final int valueMark = target.valueMark();
                target.addValue(call.argumentAt(1));
                target.addValue(call.argumentAt(2));
                commit(target, columnId, PushdownFilterCondition.OP_BETWEEN, call.getOverload().getFactory().getTemporalReading(1),
                        false, valueMark, input);
            }
        } else if (call.getArgumentCount() == 2) {
            collectComparison(call, false, input, sourceIndexes, target);
        } else if (call.getArgumentCount() == 1 && "not".equals(name) && call.argumentAt(0) instanceof FunctionExpression comparison
                && comparison.getArgumentCount() == 2) {
            collectComparison(comparison, true, input, sourceIndexes, target);
        }
    }

    /**
     * Collects a comparison of a column with a value. A negated range comparison keeps the rows its complement keeps
     * and every NULL row, so its condition carries the complementary operation and prunes only row groups without NULLs.
     */
    private static void collectComparison(FunctionExpression call, boolean isNegated, OutputSchema input, @Nullable IntList sourceIndexes,
                                          ParquetPushdown target) {
        final int operation = operation(call.getIntrinsicName());
        if (operation == PushdownFilterCondition.OP_UNSUPPORTED || isNegated && complement(operation) == PushdownFilterCondition.OP_UNSUPPORTED) {
            return;
        }
        int columnId = columnId(call.argumentAt(0), input, sourceIndexes);
        int valueIndex = 1;
        int effective = operation;
        if (columnId < 0 || call.argumentAt(1) instanceof ColumnExpression) {
            if (call.argumentAt(0) instanceof ColumnExpression) {
                return;
            }
            columnId = columnId(call.argumentAt(1), input, sourceIndexes);
            valueIndex = 0;
            effective = flip(operation);
        }
        if (columnId < 0) {
            return;
        }
        final BoundExpression value = call.argumentAt(valueIndex);
        // a negated comparison reads its value as the comparison does: NOT (ts < x) is ts >= x
        final TemporalReading reading = call.getOverload().getFactory().getTemporalReading(valueIndex);
        final int type = input.getColumnType(input.getColumnIndexById(columnId));
        final int valueMark = target.valueMark();
        if (isNegated) {
            if (!isNull(value)) {
                target.addValue(value);
                commit(target, columnId, complement(effective), reading, true, valueMark, input);
            }
        } else if (operation == PushdownFilterCondition.OP_IS_NOT_NULL) {
            if (isNull(value) && isNullOpPushable(type, PushdownFilterCondition.OP_IS_NOT_NULL)) {
                commit(target, columnId, PushdownFilterCondition.OP_IS_NOT_NULL, reading, false, valueMark, input);
            }
        } else if (operation == PushdownFilterCondition.OP_EQ && isNull(value)) {
            if (isNullOpPushable(type, PushdownFilterCondition.OP_IS_NULL)) {
                commit(target, columnId, PushdownFilterCondition.OP_IS_NULL, reading, false, valueMark, input);
            }
        } else {
            target.addValue(value);
            commit(target, columnId, effective, reading, false, valueMark, input);
        }
    }

    /**
     * Collects an IN over the column {@code columnId}. An IN that searches intervals, see
     * {@link io.questdb.griffin.FunctionFactory#isIntervalSearch()}, reads text by its own rule: the binder parsed
     * constant text that spells intervals into them, see {@link ConstantExpression#getIntervalSearch}, and the IN reads
     * runtime text when it runs. The condition reads those intervals and never the text, so an IN that searches
     * intervals prunes by them, see {@link #collectIntervalIn}, and an IN over runtime text is not pushed.
     */
    private static void collectIn(FunctionExpression call, int columnId, OutputSchema input, ParquetPushdown target) {
        final int type = input.getColumnType(input.getColumnIndexById(columnId));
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
                collectIntervalIn(call, columnId, type, target);
                return;
            }
        }
        final int valueMark = target.valueMark();
        for (int i = 1; i < count; i++) {
            target.addValue(call.argumentAt(i));
        }
        commit(target, columnId, PushdownFilterCondition.OP_EQ, TemporalReading.EXACT, false, valueMark, input);
    }

    /**
     * Collects an IN over a TIMESTAMP or DATE column that searches the intervals the binder parsed from text: a
     * BETWEEN over the hull of those intervals and of the instants of the other elements, at the precision of the
     * intervals, which the pruner reads at the column's, see {@link TemporalReading#SYMMETRIC}, or IS NULL when the IN
     * searches NULL alone. The hull keeps every row group with a row the IN keeps. The IN is not pushed when an element
     * is no constant, spells a date variable, whose intervals depend on when the query runs, or is neither intervals
     * nor an instant, or when the IN searches NULL beside an instant.
     */
    private static void collectIntervalIn(FunctionExpression call, int columnId, int type, ParquetPushdown target) {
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
                assert isNullOpPushable(type, PushdownFilterCondition.OP_IS_NULL) : "temporal NULL not pushable";
                target.addCondition(columnId, PushdownFilterCondition.OP_IS_NULL, TemporalReading.EXACT, false, target.valueMark());
            }
            return;
        }
        if (lo > hi) {
            return;
        }
        target.addRangeCondition(columnId, PushdownFilterCondition.OP_BETWEEN, TemporalReading.SYMMETRIC, lo, hi);
    }

    /**
     * Adds the values of an OR chain of equalities of a common column to {@code target} and returns the id of that
     * column, or -1.
     */
    private static int collectOrValues(BoundExpression expression, OutputSchema input, @Nullable IntList sourceIndexes, int columnId,
                                       ParquetPushdown target) {
        if (!(expression instanceof FunctionExpression call) || call.getArgumentCount() != 2) {
            return -1;
        }
        if (call.isOr()) {
            final int left = collectOrValues(call.argumentAt(0), input, sourceIndexes, columnId, target);
            return left < 0 ? -1 : collectOrValues(call.argumentAt(1), input, sourceIndexes, left, target);
        }
        if (!"=".equals(call.getIntrinsicName())) {
            return -1;
        }
        int column = columnId(call.argumentAt(0), input, sourceIndexes);
        BoundExpression value = call.argumentAt(1);
        if (column < 0 || value instanceof ColumnExpression) {
            if (call.argumentAt(0) instanceof ColumnExpression) {
                return -1;
            }
            column = columnId(call.argumentAt(1), input, sourceIndexes);
            value = call.argumentAt(0);
        }
        if (column < 0 || columnId >= 0 && column != columnId) {
            return -1;
        }
        target.addValue(value);
        return column;
    }

    /**
     * The id of the column of {@code input} the expression reads directly, which the source of the node holds at
     * {@code sourceIndexes}, if given; -1 when the expression reads none.
     */
    private static int columnId(BoundExpression expression, OutputSchema input, @Nullable IntList sourceIndexes) {
        if (!(expression instanceof ColumnExpression column) || !column.isDirectReference()) {
            return -1;
        }
        final int index = input.getColumnIndexById(column.getColumnId());
        return index < 0 || sourceIndexes != null && sourceIndexes.getQuick(index) < 0 ? -1 : column.getColumnId();
    }

    /**
     * Records the condition over the values added since {@code valueMark} when the column was found and every value
     * reads no sub-query and is a constant or a runtime constant, of which the pruner reads a DECIMAL at the scale and
     * storage of the column or, a constant, rescaled to them; drops the values otherwise.
     */
    private static void commit(ParquetPushdown target, int columnId, int operation, TemporalReading reading, boolean isNullMatching,
                               int valueMark, OutputSchema input) {
        if (columnId < 0) {
            target.truncateValues(valueMark);
            return;
        }
        final int columnType = input.getColumnType(input.getColumnIndexById(columnId));
        final int valueEnd = target.valueMark();
        // ParquetRowGroupFilter cannot encode LONG256 values. IS [NOT] NULL needs no value.
        boolean isPushable = columnType != ColumnType.LONG256 || valueEnd == valueMark;
        for (int i = valueMark; i < valueEnd && isPushable; i++) {
            final BoundExpression value = target.getValue(i);
            isPushable = !LogicalPlans.hasSubquery(value) && value.isConstantOrRuntimeConstant() && !isUnrescalableDecimal(columnType, value);
        }
        if (isPushable) {
            target.addCondition(columnId, operation, reading, isNullMatching, valueMark);
        } else {
            target.truncateValues(valueMark);
        }
    }

    private static int complement(int operation) {
        return switch (operation) {
            case PushdownFilterCondition.OP_LT -> PushdownFilterCondition.OP_GE;
            case PushdownFilterCondition.OP_LE -> PushdownFilterCondition.OP_GT;
            case PushdownFilterCondition.OP_GT -> PushdownFilterCondition.OP_LE;
            case PushdownFilterCondition.OP_GE -> PushdownFilterCondition.OP_LT;
            default -> PushdownFilterCondition.OP_UNSUPPORTED;
        };
    }

    private static int flip(int operation) {
        return switch (operation) {
            case PushdownFilterCondition.OP_LT -> PushdownFilterCondition.OP_GT;
            case PushdownFilterCondition.OP_LE -> PushdownFilterCondition.OP_GE;
            case PushdownFilterCondition.OP_GT -> PushdownFilterCondition.OP_LT;
            case PushdownFilterCondition.OP_GE -> PushdownFilterCondition.OP_LE;
            default -> operation;
        };
    }

    private static boolean isNull(BoundExpression expression) {
        return expression instanceof ConstantExpression && expression.getDataType() == ColumnType.NULL;
    }

    /**
     * Whether the value is a DECIMAL of another storage or scale than the DECIMAL column that is no constant, which the
     * generator cannot rescale to the column's.
     */
    private static boolean isUnrescalableDecimal(int columnType, BoundExpression value) {
        final int valueType = value.getDataType();
        return ColumnType.isDecimal(columnType) && ColumnType.isDecimal(valueType)
                && !PushdownFilterCondition.isSameDecimalStorage(columnType, valueType) && !value.isConstant();
    }

    private static int operation(String name) {
        return switch (name) {
            case "=" -> PushdownFilterCondition.OP_EQ;
            case "<" -> PushdownFilterCondition.OP_LT;
            case "<=" -> PushdownFilterCondition.OP_LE;
            case ">" -> PushdownFilterCondition.OP_GT;
            case ">=" -> PushdownFilterCondition.OP_GE;
            case "!=", "<>" -> PushdownFilterCondition.OP_IS_NOT_NULL;
            default -> PushdownFilterCondition.OP_UNSUPPORTED;
        };
    }
}
