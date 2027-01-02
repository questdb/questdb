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
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.TimestampDriver;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.TemporalReading;
import io.questdb.griffin.engine.functions.regex.LikeStrFunctionFactory;
import io.questdb.griffin.engine.functions.regex.LikeSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.regex.LikeVarcharFunctionFactory;
import io.questdb.griffin.engine.functions.str.StartsWithStrFunctionFactory;
import io.questdb.griffin.engine.functions.str.StartsWithVarcharFunctionFactory;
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
import io.questdb.std.FiberLocal;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.Nullable;

/**
 * Derives the Parquet row-group pushdown conditions of a predicate, see {@link ParquetPushdown}: the comparisons, IN
 * lists, BETWEENs and OR chains of equalities of the conjuncts that compare a column the node reads directly with
 * values that are constants or runtime constants and read no sub-query. The generator instantiates the values and
 * builds the conditions the pruner reads.
 */
final class ParquetPushdownPlanning {
    private static final long MAX_MICROS_DATE = Long.MAX_VALUE / Micros.MILLI_MICROS;
    private static final long MIN_MICROS_DATE = (Long.MIN_VALUE + 1) / Micros.MILLI_MICROS;
    private static final FiberLocal<ObjList<RangeHull>> TL_HULLS = new FiberLocal<>(ObjList::new);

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
            collectOr(call, input, sourceIndexes, target);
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
            if (!collectComparison(call, false, input, sourceIndexes, target)) {
                collectPrefix(call, input, sourceIndexes, target);
            }
        } else if (call.getArgumentCount() == 1 && "not".equals(name) && call.argumentAt(0) instanceof FunctionExpression comparison
                && comparison.getArgumentCount() == 2) {
            collectComparison(comparison, true, input, sourceIndexes, target);
        }
    }

    /**
     * Collects a comparison of a column with a value. A negated range comparison keeps the rows its complement keeps
     * and every NULL row, so its condition carries the complementary operation and prunes only row groups without NULLs.
     *
     * @return true when {@code call} is a comparison operator (whether or not a condition was committed)
     */
    private static boolean collectComparison(FunctionExpression call, boolean isNegated, OutputSchema input, @Nullable IntList sourceIndexes,
                                             ParquetPushdown target) {
        final int operation = operation(call.getIntrinsicName());
        if (operation == PushdownFilterCondition.OP_UNSUPPORTED || isNegated && complement(operation) == PushdownFilterCondition.OP_UNSUPPORTED) {
            return false;
        }
        int columnId = columnId(call.argumentAt(0), input, sourceIndexes);
        int valueIndex = 1;
        int effective = operation;
        if (columnId < 0 || call.argumentAt(1) instanceof ColumnExpression) {
            if (call.argumentAt(0) instanceof ColumnExpression) {
                return true;
            }
            columnId = columnId(call.argumentAt(1), input, sourceIndexes);
            valueIndex = 0;
            effective = flip(operation);
        }
        if (columnId < 0) {
            return true;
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
        return true;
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
                final long elemLo = checkedTemporalBound(driver, element.getLongValue(), elementType, false);
                final long elemHi = checkedTemporalBound(driver, element.getLongValue(), elementType, true);
                if (elemLo == Numbers.LONG_NULL || elemHi == Numbers.LONG_NULL) {
                    return;
                }
                lo = Math.min(lo, elemLo);
                hi = Math.max(hi, elemHi);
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
     * Collects an OR tree over a common column: first tries exact OP_EQ over equalities and non-interval IN lists
     * (tightest pruning for sparse values), then falls back to a sound range hull over temporal (TIMESTAMP, DATE) or
     * exact integral (BYTE, SHORT, INT, LONG) branches combining equalities, IN lists, BETWEENs, comparisons, and ANDs.
     */
    private static void collectOr(FunctionExpression call, OutputSchema input, @Nullable IntList sourceIndexes, ParquetPushdown target) {
        final int valueMark = target.valueMark();
        final int condMark = target.getConditionCount();
        final int columnId = collectOrValues(call, input, sourceIndexes, -1, target);
        commit(target, columnId, PushdownFilterCondition.OP_EQ, TemporalReading.EXACT, false, valueMark, input);
        if (target.getConditionCount() > condMark) {
            return;
        }
        collectOrHull(call, input, sourceIndexes, target);
    }

    /**
     * Computes a bounding range hull across all branches of an OR tree for one common temporal or exact integral column.
     */
    private static void collectOrHull(FunctionExpression call, OutputSchema input, @Nullable IntList sourceIndexes, ParquetPushdown target) {
        final BoundExpression firstBranch = leftmostOrBranch(call);
        if (firstBranch instanceof FunctionExpression andCall && andCall.isAnd()) {
            tryAndBranchCandidates(call, andCall, input, sourceIndexes, target);
            return;
        }
        final int candidate = leafColumnId(firstBranch, input, sourceIndexes);
        if (candidate >= 0) {
            tryOrHullForColumn(call, candidate, input, sourceIndexes, target);
        }
    }

    /**
     * Adds the values of an OR chain of equalities and non-interval IN lists of a common column to {@code target}
     * and returns the id of that column, or -1.
     */
    private static int collectOrValues(BoundExpression expression, OutputSchema input, @Nullable IntList sourceIndexes, int columnId,
                                       ParquetPushdown target) {
        if (!(expression instanceof FunctionExpression call)) {
            return -1;
        }
        if (call.isOr() && call.getArgumentCount() == 2) {
            final int left = collectOrValues(call.argumentAt(0), input, sourceIndexes, columnId, target);
            return left < 0 ? -1 : collectOrValues(call.argumentAt(1), input, sourceIndexes, left, target);
        }
        if (call.isMembershipTest() && call.getOverload().isIntrinsic() && call.getArgumentCount() >= 2) {
            final int column = columnId(call.argumentAt(0), input, sourceIndexes);
            if (column < 0 || columnId >= 0 && column != columnId) {
                return -1;
            }
            final int type = input.getColumnType(input.getColumnIndexById(column));
            final int count = call.getArgumentCount();
            if (call.getOverload().getFactory().isIntervalSearch() && (ColumnType.isTimestamp(type) || type == ColumnType.DATE)) {
                for (int i = 1; i < count; i++) {
                    final BoundExpression element = call.argumentAt(i);
                    if (element instanceof ConstantExpression constant && constant.getIntervalSearch() != null
                            || ColumnType.isSymbolOrStringOrVarchar(element.getDataType())) {
                        return -1;
                    }
                }
            }
            for (int i = 1; i < count; i++) {
                target.addValue(call.argumentAt(i));
            }
            return column;
        }
        if (call.getArgumentCount() != 2 || !"=".equals(call.getIntrinsicName())) {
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
     * Collects anchored prefix bounds from {@code starts_with(col, const)} and case-sensitive {@code col LIKE const}
     * over STRING, VARCHAR or SYMBOL columns: emits UTF-8 {@code [prefix, nextPrefix)} ({@code OP_GE} + {@code OP_LT}),
     * {@code OP_EQ} for pure-literal LIKE patterns, or {@code OP_IS_NOT_NULL} for empty-prefix wildcards.
     */
    private static void collectPrefix(FunctionExpression call, OutputSchema input, @Nullable IntList sourceIndexes, ParquetPushdown target) {
        final FunctionFactory factory = call.getOverload().getFactory();
        final boolean isStartsWith = factory instanceof StartsWithStrFunctionFactory
                || factory instanceof StartsWithVarcharFunctionFactory;
        final boolean isLike = factory instanceof LikeStrFunctionFactory
                || factory instanceof LikeVarcharFunctionFactory
                || factory instanceof LikeSymbolFunctionFactory;
        if (!isStartsWith && !isLike) {
            return;
        }
        final int columnId = columnId(call.argumentAt(0), input, sourceIndexes);
        if (columnId < 0) {
            return;
        }
        final int columnType = input.getColumnType(input.getColumnIndexById(columnId));
        if (!ColumnType.isSymbolOrStringOrVarchar(columnType)) {
            return;
        }
        if (!(call.argumentAt(1) instanceof ConstantExpression pattern) || pattern.isNull()) {
            return;
        }
        if (isStartsWith) {
            if (ColumnType.tagOf(pattern.getDataType()) == ColumnType.VARCHAR) {
                final Utf8Sequence utf8 = pattern.getVarcharValue();
                if (utf8 == null) {
                    return;
                }
                if (utf8.size() == 0) {
                    target.addCondition(columnId, PushdownFilterCondition.OP_IS_NOT_NULL, TemporalReading.EXACT, false, target.valueMark());
                    return;
                }
                final StringSink sink = Misc.getThreadLocalSink();
                if (!Utf8s.utf8ToUtf16(utf8, sink)) {
                    return;
                }
                emitUtf8PrefixRange(target, columnId, sink);
                return;
            }
            final CharSequence text = pattern.getChars();
            if (text == null) {
                return;
            }
            if (text.isEmpty()) {
                target.addCondition(columnId, PushdownFilterCondition.OP_IS_NOT_NULL, TemporalReading.EXACT, false, target.valueMark());
                return;
            }
            if (hasUnpairedSurrogate(text)) {
                return;
            }
            final StringSink sink = Misc.getThreadLocalSink();
            sink.put(text);
            emitUtf8PrefixRange(target, columnId, sink);
            return;
        }
        // Case-sensitive LIKE: reject invalid UTF-8 VARCHAR patterns before UTF-16 unescaping.
        if (ColumnType.tagOf(pattern.getDataType()) == ColumnType.VARCHAR) {
            final Utf8Sequence utf8 = pattern.getVarcharValue();
            if (utf8 == null || !utf8.isAscii() && !Utf8s.utf8ToUtf16(utf8, Misc.getThreadLocalSink())) {
                return;
            }
        }
        final CharSequence text = pattern.getChars();
        if (text == null || text.isEmpty() || hasUnpairedSurrogate(text)) {
            return;
        }
        final StringSink sink = Misc.getThreadLocalSink();
        boolean hasWildcard = false;
        for (int i = 0, n = text.length(); i < n; i++) {
            final char c = text.charAt(i);
            if (c == '%' || c == '_') {
                hasWildcard = true;
                break;
            }
            if (c == '\\') {
                if (++i >= n) {
                    return;
                }
                sink.put(text.charAt(i));
            } else {
                sink.put(c);
            }
        }
        if (sink.isEmpty()) {
            if (hasWildcard) {
                target.addCondition(columnId, PushdownFilterCondition.OP_IS_NOT_NULL, TemporalReading.EXACT, false, target.valueMark());
            }
            return;
        }
        if (!hasWildcard) {
            target.addUtf8Condition(columnId, PushdownFilterCondition.OP_EQ, new Utf8String(sink));
        } else {
            emitUtf8PrefixRange(target, columnId, sink);
        }
    }

    /**
     * The id of the column of {@code input} the expression reads directly (unwrapping lossless order- and
     * null-preserving widening casts), which the source of the node holds at {@code sourceIndexes}, if given;
     * -1 when the expression reads none.
     */
    private static int columnId(BoundExpression expression, OutputSchema input, @Nullable IntList sourceIndexes) {
        while (expression instanceof FunctionExpression call && call.isCast() && call.getArgumentCount() == 2
                && isLosslessWideningCast(call.argumentAt(0).getDataType(), call.getDataType())) {
            expression = call.argumentAt(0);
        }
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

    private static RangeHull acquireHull(ObjList<RangeHull> pool, int depth) {
        if (depth < pool.size()) {
            final RangeHull hull = pool.getQuick(depth);
            hull.clear();
            return hull;
        }
        final RangeHull hull = new RangeHull();
        pool.add(hull);
        return hull;
    }

    /**
     * Converts a non-null temporal value of {@code valueType} to {@code driver}'s timestamp precision,
     * returning {@link Numbers#LONG_NULL} when scaling would overflow or exceed the target precision.
     */
    private static long checkedTemporalBound(TimestampDriver driver, long val, int valueType, boolean isCeil) {
        if (val == Numbers.LONG_NULL) {
            return Numbers.LONG_NULL;
        }
        if (valueType == ColumnType.DATE
                && driver.getTimestampType() == ColumnType.TIMESTAMP_MICRO
                && (val > MAX_MICROS_DATE || val < MIN_MICROS_DATE)) {
            return Numbers.LONG_NULL;
        }
        try {
            return isCeil ? driver.ceilFrom(val, valueType) : driver.floorFrom(val, valueType);
        } catch (ArithmeticException | ImplicitCastException e) {
            return Numbers.LONG_NULL;
        }
    }

    private static boolean collectBranchIntoHull(
            BoundExpression expr,
            int columnId,
            int columnType,
            boolean isTemporal,
            OutputSchema input,
            @Nullable IntList sourceIndexes,
            RangeHull out,
            ObjList<RangeHull> pool,
            int depth
    ) {
        if (!(expr instanceof FunctionExpression call)) {
            return false;
        }
        if (call.isOr() && call.getArgumentCount() == 2) {
            return collectBranchIntoHull(call.argumentAt(0), columnId, columnType, isTemporal, input, sourceIndexes, out, pool, depth)
                    && collectBranchIntoHull(call.argumentAt(1), columnId, columnType, isTemporal, input, sourceIndexes, out, pool, depth);
        }
        if (call.isAnd()) {
            final RangeHull branch = acquireHull(pool, depth);
            if (!intersectAndBranch(call, columnId, columnType, isTemporal, input, sourceIndexes, branch, pool, depth + 1)) {
                return false;
            }
            out.unionWith(branch);
            return true;
        }
        final RangeHull leaf = acquireHull(pool, depth);
        if (!extractLeafRange(call, columnId, columnType, isTemporal, input, sourceIndexes, leaf)) {
            return false;
        }
        out.unionWith(leaf);
        return true;
    }

    /**
     * Emits {@code >= prefix} and, when a valid Unicode scalar-value successor exists, {@code < nextPrefix}.
     * Incrementing at the Unicode scalar-value level (skipping the surrogate range U+D800..U+DFFF and
     * trimming trailing U+10FFFF) guarantees both bounds are valid UTF-8 and valid UTF-16 while preserving
     * strict unsigned UTF-8 byte order because UTF-8 is prefix-free and order-preserving.
     */
    private static void emitUtf8PrefixRange(ParquetPushdown target, int columnId, StringSink prefixSink) {
        target.addUtf8Condition(columnId, PushdownFilterCondition.OP_GE, new Utf8String(prefixSink));
        int end = prefixSink.length();
        while (end > 0) {
            final int cp = Character.codePointBefore(prefixSink, end);
            end -= Character.charCount(cp);
            if (cp < Character.MAX_CODE_POINT) {
                final int nextCp = cp == 0xD7FF ? 0xE000 : cp + 1;
                prefixSink.clear(end);
                if (Character.isBmpCodePoint(nextCp)) {
                    prefixSink.put((char) nextCp);
                } else {
                    prefixSink.put(Character.highSurrogate(nextCp));
                    prefixSink.put(Character.lowSurrogate(nextCp));
                }
                target.addUtf8Condition(columnId, PushdownFilterCondition.OP_LT, new Utf8String(prefixSink));
                return;
            }
        }
    }

    private static long exactIntegralValue(ConstantExpression constant) {
        return switch (ColumnType.tagOf(constant.getDataType())) {
            case ColumnType.BYTE -> constant.getByteValue();
            case ColumnType.SHORT -> constant.getShortValue();
            case ColumnType.INT -> constant.getIntValue();
            case ColumnType.LONG -> constant.getLongValue();
            default -> throw new IllegalStateException("not an exact integral constant");
        };
    }

    private static boolean extractLeafRange(
            FunctionExpression call,
            int columnId,
            int columnType,
            boolean isTemporal,
            OutputSchema input,
            @Nullable IntList sourceIndexes,
            RangeHull out
    ) {
        final String name = call.getIntrinsicName();
        if (call.isMembershipTest() && call.getOverload().isIntrinsic() && call.getArgumentCount() >= 2) {
            if (columnId(call.argumentAt(0), input, sourceIndexes) != columnId) {
                return false;
            }
            return isTemporal
                    ? extractTemporalIn(call, columnType, out)
                    : extractIntegralIn(call, columnType, out);
        }
        if ("between".equals(name) && call.getArgumentCount() == 3) {
            if (columnId(call.argumentAt(0), input, sourceIndexes) != columnId) {
                return false;
            }
            if (!(call.argumentAt(1) instanceof ConstantExpression a) || !(call.argumentAt(2) instanceof ConstantExpression b)) {
                return false;
            }
            if (a.isNull() || b.isNull()) {
                // BETWEEN with a NULL bound matches no row.
                return true;
            }
            if (isTemporal) {
                return extractTemporalBetween(a, b, columnType, out);
            }
            if (!OptimiserPlanChecks.isExactIntegralType(a.getDataType()) || !OptimiserPlanChecks.isExactIntegralType(b.getDataType())) {
                return false;
            }
            final long va = exactIntegralValue(a);
            final long vb = exactIntegralValue(b);
            out.addIntegralInterval(Math.min(va, vb), Math.max(va, vb), columnType);
            return true;
        }
        if (call.getArgumentCount() != 2) {
            return false;
        }
        final int operation = operation(name);
        if (operation == PushdownFilterCondition.OP_UNSUPPORTED) {
            return false;
        }
        int col = columnId(call.argumentAt(0), input, sourceIndexes);
        int valueIndex = 1;
        int effective = operation;
        if (col < 0 || call.argumentAt(1) instanceof ColumnExpression) {
            if (call.argumentAt(0) instanceof ColumnExpression) {
                return false;
            }
            col = columnId(call.argumentAt(1), input, sourceIndexes);
            valueIndex = 0;
            effective = flip(operation);
        }
        if (col != columnId) {
            return false;
        }
        final BoundExpression valueExpr = call.argumentAt(valueIndex);
        if (!(valueExpr instanceof ConstantExpression constant)) {
            return false;
        }
        if (operation == PushdownFilterCondition.OP_IS_NOT_NULL) {
            if (!isNull(constant)) {
                return false;
            }
            out.setAllNonNull(columnType, isTemporal);
            return true;
        }
        if (constant.isNull()) {
            // In QuestDB SQL, col = NULL, col >= NULL, and col <= NULL all evaluate to TRUE on NULL rows.
            if ((effective == PushdownFilterCondition.OP_EQ
                    || effective == PushdownFilterCondition.OP_GE
                    || effective == PushdownFilterCondition.OP_LE)
                    && isNullOpPushable(columnType, PushdownFilterCondition.OP_IS_NULL)) {
                out.isNullSearched = true;
            }
            return true;
        }
        if (isTemporal) {
            return extractTemporalComparison(effective, constant, columnType, out);
        }
        if (!OptimiserPlanChecks.isExactIntegralType(constant.getDataType())) {
            return false;
        }
        final long v = exactIntegralValue(constant);
        final long colMin = integralMin(columnType);
        final long colMax = integralMax(columnType);
        switch (effective) {
            case PushdownFilterCondition.OP_EQ -> out.addIntegralInterval(v, v, columnType);
            case PushdownFilterCondition.OP_GE -> out.addIntegralInterval(v, colMax, columnType);
            case PushdownFilterCondition.OP_GT -> {
                if (v < colMax) {
                    out.addIntegralInterval(v + 1, colMax, columnType);
                }
            }
            case PushdownFilterCondition.OP_LE -> out.addIntegralInterval(colMin, v, columnType);
            case PushdownFilterCondition.OP_LT -> {
                if (v > colMin) {
                    out.addIntegralInterval(colMin, v - 1, columnType);
                }
            }
            default -> {
                return false;
            }
        }
        return true;
    }

    private static boolean extractIntegralIn(FunctionExpression call, int columnType, RangeHull out) {
        final boolean hasNull = isNullOpPushable(columnType, PushdownFilterCondition.OP_IS_NULL);
        for (int i = 1, n = call.getArgumentCount(); i < n; i++) {
            if (!(call.argumentAt(i) instanceof ConstantExpression element)) {
                return false;
            }
            if (element.isNull()) {
                if (hasNull) {
                    out.isNullSearched = true;
                }
            } else if (OptimiserPlanChecks.isExactIntegralType(element.getDataType())) {
                final long v = exactIntegralValue(element);
                out.addIntegralInterval(v, v, columnType);
            } else {
                return false;
            }
        }
        return true;
    }

    private static boolean extractTemporalBetween(ConstantExpression a, ConstantExpression b, int columnType, RangeHull out) {
        final int aType = a.getDataType();
        final int bType = b.getDataType();
        if (!isTemporalType(aType) || !isTemporalType(bType)) {
            return false;
        }
        final TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.getTimestampType(columnType));
        final long aLo = checkedTemporalBound(driver, a.getLongValue(), aType, false);
        final long aHi = checkedTemporalBound(driver, a.getLongValue(), aType, true);
        final long bLo = checkedTemporalBound(driver, b.getLongValue(), bType, false);
        final long bHi = checkedTemporalBound(driver, b.getLongValue(), bType, true);
        if (aLo == Numbers.LONG_NULL || aHi == Numbers.LONG_NULL || bLo == Numbers.LONG_NULL || bHi == Numbers.LONG_NULL) {
            return false;
        }
        out.addTemporalBounded(Math.min(aLo, bLo), Math.max(aHi, bHi));
        return true;
    }

    private static boolean extractTemporalComparison(int op, ConstantExpression constant, int columnType, RangeHull out) {
        final int valueType = constant.getDataType();
        if (!isTemporalType(valueType)) {
            return false;
        }
        final TimestampDriver driver = ColumnType.getTimestampDriver(ColumnType.getTimestampType(columnType));
        final long val = constant.getLongValue();
        switch (op) {
            case PushdownFilterCondition.OP_EQ -> {
                final long lo = checkedTemporalBound(driver, val, valueType, false);
                final long hi = checkedTemporalBound(driver, val, valueType, true);
                if (lo == Numbers.LONG_NULL || hi == Numbers.LONG_NULL) {
                    return false;
                }
                out.addTemporalBounded(lo, hi);
            }
            case PushdownFilterCondition.OP_GE -> {
                final long ceil = checkedTemporalBound(driver, val, valueType, true);
                if (ceil == Numbers.LONG_NULL) {
                    return false;
                }
                out.addTemporalLower(ceil);
            }
            case PushdownFilterCondition.OP_GT -> {
                final long floor = checkedTemporalBound(driver, val, valueType, false);
                if (floor == Numbers.LONG_NULL) {
                    return false;
                }
                if (floor < Long.MAX_VALUE) {
                    out.addTemporalLower(floor + 1);
                }
            }
            case PushdownFilterCondition.OP_LE -> {
                final long floor = checkedTemporalBound(driver, val, valueType, false);
                if (floor == Numbers.LONG_NULL) {
                    return false;
                }
                out.addTemporalUpper(floor);
            }
            case PushdownFilterCondition.OP_LT -> {
                final long ceil = checkedTemporalBound(driver, val, valueType, true);
                if (ceil == Numbers.LONG_NULL) {
                    return false;
                }
                if (ceil > Long.MIN_VALUE + 1) {
                    out.addTemporalUpper(ceil - 1);
                }
            }
            default -> {
                return false;
            }
        }
        return true;
    }

    private static boolean extractTemporalIn(FunctionExpression call, int columnType, RangeHull out) {
        final int timestampType = ColumnType.getTimestampType(columnType);
        final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
        for (int i = 1, n = call.getArgumentCount(); i < n; i++) {
            if (!(call.argumentAt(i) instanceof ConstantExpression element)) {
                return false;
            }
            final IntervalSearch search = element.getIntervalSearch();
            if (search != null) {
                final LongList intervals = search.getIntervals();
                if (intervals == null) {
                    return false;
                }
                assert search.getTimestampType() == timestampType : "intervals parsed at another precision";
                for (int k = 0, m = intervals.size(); k < m; k += 2) {
                    final long intervalLo = intervals.getQuick(k);
                    if (intervalLo == Numbers.LONG_NULL) {
                        out.isNullSearched = true;
                    } else {
                        out.addTemporalBounded(intervalLo, intervals.getQuick(k + 1));
                    }
                }
            } else if (element.isNull()) {
                out.isNullSearched = true;
            } else {
                final int elementType = element.getDataType();
                if (!isTemporalType(elementType)) {
                    return false;
                }
                final long elemLo = checkedTemporalBound(driver, element.getLongValue(), elementType, false);
                final long elemHi = checkedTemporalBound(driver, element.getLongValue(), elementType, true);
                if (elemLo == Numbers.LONG_NULL || elemHi == Numbers.LONG_NULL) {
                    return false;
                }
                out.addTemporalBounded(elemLo, elemHi);
            }
        }
        return true;
    }

    private static boolean hasUnpairedSurrogate(CharSequence text) {
        for (int i = 0, n = text.length(); i < n; i++) {
            final char c = text.charAt(i);
            if (Character.isHighSurrogate(c)) {
                if (++i >= n || !Character.isLowSurrogate(text.charAt(i))) {
                    return true;
                }
            } else if (Character.isLowSurrogate(c)) {
                return true;
            }
        }
        return false;
    }

    private static long integralMax(int columnType) {
        return switch (ColumnType.tagOf(columnType)) {
            case ColumnType.BYTE -> Byte.MAX_VALUE;
            case ColumnType.SHORT -> Short.MAX_VALUE;
            case ColumnType.INT -> Integer.MAX_VALUE;
            case ColumnType.LONG -> Long.MAX_VALUE;
            default -> throw new IllegalStateException("not an exact integral type");
        };
    }

    private static long integralMin(int columnType) {
        return switch (ColumnType.tagOf(columnType)) {
            case ColumnType.BYTE -> Byte.MIN_VALUE;
            case ColumnType.SHORT -> Short.MIN_VALUE;
            case ColumnType.INT -> Integer.MIN_VALUE + 1;
            case ColumnType.LONG -> Long.MIN_VALUE + 1;
            default -> throw new IllegalStateException("not an exact integral type");
        };
    }

    /**
     * Intersects all conjuncts of an AND branch that constrain {@code columnId}. Conjuncts that do not constrain
     * {@code columnId} are skipped (widening the branch, which stays sound for an OR hull). Returns true when at least
     * one conjunct constrained {@code columnId}.
     */
    private static boolean intersectAndBranch(
            FunctionExpression andCall,
            int columnId,
            int columnType,
            boolean isTemporal,
            OutputSchema input,
            @Nullable IntList sourceIndexes,
            RangeHull out,
            ObjList<RangeHull> pool,
            int depth
    ) {
        boolean hasConstraint = false;
        final RangeHull part = acquireHull(pool, depth);
        for (int i = 0, n = andCall.getArgumentCount(); i < n; i++) {
            final BoundExpression arg = andCall.argumentAt(i);
            part.clear();
            final boolean isMatched;
            if (arg instanceof FunctionExpression nested && nested.isAnd()) {
                isMatched = intersectAndBranch(nested, columnId, columnType, isTemporal, input, sourceIndexes, part, pool, depth + 1);
            } else {
                isMatched = collectBranchIntoHull(arg, columnId, columnType, isTemporal, input, sourceIndexes, part, pool, depth + 1);
            }
            if (isMatched) {
                if (!hasConstraint) {
                    out.copyFrom(part);
                    hasConstraint = true;
                } else {
                    out.intersectWith(part);
                }
            }
        }
        return hasConstraint;
    }

    private static boolean isLosslessWideningCast(int fromType, int toType) {
        return switch (ColumnType.tagOf(fromType)) {
            case ColumnType.BYTE -> toType == ColumnType.SHORT || toType == ColumnType.INT || toType == ColumnType.LONG;
            case ColumnType.SHORT -> toType == ColumnType.INT || toType == ColumnType.LONG;
            case ColumnType.INT -> toType == ColumnType.LONG;
            case ColumnType.SYMBOL, ColumnType.STRING -> toType == ColumnType.VARCHAR;
            default -> false;
        };
    }

    private static boolean isTemporalType(int type) {
        return ColumnType.isTimestamp(type) || type == ColumnType.DATE;
    }

    private static int leafColumnId(BoundExpression expr, OutputSchema input, @Nullable IntList sourceIndexes) {
        if (!(expr instanceof FunctionExpression call)) {
            return -1;
        }
        if (call.isMembershipTest() && call.getOverload().isIntrinsic() && call.getArgumentCount() >= 2) {
            return columnId(call.argumentAt(0), input, sourceIndexes);
        }
        if ("between".equals(call.getIntrinsicName()) && call.getArgumentCount() == 3) {
            return columnId(call.argumentAt(0), input, sourceIndexes);
        }
        if (call.getArgumentCount() == 2 && operation(call.getIntrinsicName()) != PushdownFilterCondition.OP_UNSUPPORTED) {
            int col = columnId(call.argumentAt(0), input, sourceIndexes);
            if (col < 0 || call.argumentAt(1) instanceof ColumnExpression) {
                if (call.argumentAt(0) instanceof ColumnExpression) {
                    return -1;
                }
                col = columnId(call.argumentAt(1), input, sourceIndexes);
            }
            return col;
        }
        return -1;
    }

    private static BoundExpression leftmostOrBranch(FunctionExpression call) {
        BoundExpression current = call;
        while (current instanceof FunctionExpression fn && fn.isOr() && fn.getArgumentCount() == 2) {
            current = fn.argumentAt(0);
        }
        return current;
    }

    private static boolean tryAndBranchCandidates(
            FunctionExpression orCall,
            FunctionExpression andBranch,
            OutputSchema input,
            @Nullable IntList sourceIndexes,
            ParquetPushdown target
    ) {
        for (int i = 0, n = andBranch.getArgumentCount(); i < n; i++) {
            final BoundExpression arg = andBranch.argumentAt(i);
            if (arg instanceof FunctionExpression nested && nested.isAnd()) {
                if (tryAndBranchCandidates(orCall, nested, input, sourceIndexes, target)) {
                    return true;
                }
            } else {
                final int candidate = leafColumnId(arg, input, sourceIndexes);
                if (candidate >= 0 && tryOrHullForColumn(orCall, candidate, input, sourceIndexes, target)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean tryOrHullForColumn(
            FunctionExpression call,
            int columnId,
            OutputSchema input,
            @Nullable IntList sourceIndexes,
            ParquetPushdown target
    ) {
        final int columnType = input.getColumnType(input.getColumnIndexById(columnId));
        final boolean isTemporal = isTemporalType(columnType);
        if (!isTemporal && !OptimiserPlanChecks.isExactIntegralType(columnType)) {
            return false;
        }
        final ObjList<RangeHull> pool = TL_HULLS.get();
        final RangeHull hull = acquireHull(pool, 0);
        if (!collectBranchIntoHull(call, columnId, columnType, isTemporal, input, sourceIndexes, hull, pool, 1)) {
            return false;
        }
        if (hull.isNullSearched) {
            if (!hull.hasRange && isNullOpPushable(columnType, PushdownFilterCondition.OP_IS_NULL)) {
                target.addCondition(columnId, PushdownFilterCondition.OP_IS_NULL, TemporalReading.EXACT, false, target.valueMark());
                return true;
            }
            return false;
        }
        if (!hull.hasRange) {
            if (!isTemporal) {
                final long colMin = integralMin(columnType);
                target.addRangeCondition(columnId, PushdownFilterCondition.OP_LT, TemporalReading.EXACT, colMin, colMin);
                return true;
            }
            return false;
        }
        if (hull.isUnboundedLo && hull.isUnboundedHi) {
            if (isNullOpPushable(columnType, PushdownFilterCondition.OP_IS_NOT_NULL)) {
                target.addCondition(columnId, PushdownFilterCondition.OP_IS_NOT_NULL, TemporalReading.EXACT, false, target.valueMark());
                return true;
            }
            return false;
        }
        if (hull.isUnboundedLo) {
            target.addRangeCondition(
                    columnId,
                    PushdownFilterCondition.OP_LE,
                    isTemporal ? TemporalReading.FLOOR : TemporalReading.EXACT,
                    hull.hi,
                    hull.hi
            );
            return true;
        }
        if (hull.isUnboundedHi) {
            target.addRangeCondition(
                    columnId,
                    PushdownFilterCondition.OP_GE,
                    isTemporal ? TemporalReading.CEIL : TemporalReading.EXACT,
                    hull.lo,
                    hull.lo
            );
            return true;
        }
        target.addRangeCondition(
                columnId,
                PushdownFilterCondition.OP_BETWEEN,
                isTemporal ? TemporalReading.SYMMETRIC : TemporalReading.EXACT,
                hull.lo,
                hull.hi
        );
        return true;
    }

    private static final class RangeHull {
        private boolean hasRange;
        private long hi;
        private boolean isNullSearched;
        private boolean isUnboundedHi;
        private boolean isUnboundedLo;
        private long lo;

        void addIntegralInterval(long intervalLo, long intervalHi, int columnType) {
            final long colMin = integralMin(columnType);
            final long colMax = integralMax(columnType);
            if (intervalLo > colMax || intervalHi < colMin || intervalLo > intervalHi) {
                return;
            }
            final boolean isIntervalUnboundedLo = intervalLo <= colMin;
            final boolean isIntervalUnboundedHi = intervalHi >= colMax;
            final long clampedLo = isIntervalUnboundedLo ? colMin : intervalLo;
            final long clampedHi = isIntervalUnboundedHi ? colMax : intervalHi;
            unionInterval(clampedLo, clampedHi, isIntervalUnboundedLo, isIntervalUnboundedHi);
        }

        void addTemporalBounded(long intervalLo, long intervalHi) {
            if (intervalLo > intervalHi) {
                return;
            }
            unionInterval(intervalLo, intervalHi, false, false);
        }

        void addTemporalLower(long intervalLo) {
            unionInterval(intervalLo, Long.MAX_VALUE, false, true);
        }

        void addTemporalUpper(long intervalHi) {
            unionInterval(Long.MIN_VALUE, intervalHi, true, false);
        }

        void clear() {
            hasRange = false;
            isNullSearched = false;
            isUnboundedLo = false;
            isUnboundedHi = false;
            lo = 0;
            hi = 0;
        }

        void copyFrom(RangeHull other) {
            this.hasRange = other.hasRange;
            this.isNullSearched = other.isNullSearched;
            this.isUnboundedLo = other.isUnboundedLo;
            this.isUnboundedHi = other.isUnboundedHi;
            this.lo = other.lo;
            this.hi = other.hi;
        }

        void intersectWith(RangeHull other) {
            isNullSearched &= other.isNullSearched;
            if (!hasRange || !other.hasRange) {
                hasRange = false;
                isUnboundedLo = false;
                isUnboundedHi = false;
                return;
            }
            final boolean isNewUnboundedLo = isUnboundedLo && other.isUnboundedLo;
            final boolean isNewUnboundedHi = isUnboundedHi && other.isUnboundedHi;
            final long newLo;
            if (isUnboundedLo) {
                newLo = other.lo;
            } else if (other.isUnboundedLo) {
                newLo = lo;
            } else {
                newLo = Math.max(lo, other.lo);
            }
            final long newHi;
            if (isUnboundedHi) {
                newHi = other.hi;
            } else if (other.isUnboundedHi) {
                newHi = hi;
            } else {
                newHi = Math.min(hi, other.hi);
            }
            if (!isNewUnboundedLo && !isNewUnboundedHi && newLo > newHi) {
                hasRange = false;
                isUnboundedLo = false;
                isUnboundedHi = false;
                return;
            }
            lo = newLo;
            hi = newHi;
            isUnboundedLo = isNewUnboundedLo;
            isUnboundedHi = isNewUnboundedHi;
        }

        void setAllNonNull(int columnType, boolean isTemporal) {
            hasRange = true;
            isUnboundedLo = true;
            isUnboundedHi = true;
            lo = isTemporal ? Long.MIN_VALUE : integralMin(columnType);
            hi = isTemporal ? Long.MAX_VALUE : integralMax(columnType);
        }

        void unionWith(RangeHull other) {
            isNullSearched |= other.isNullSearched;
            if (other.hasRange) {
                unionInterval(other.lo, other.hi, other.isUnboundedLo, other.isUnboundedHi);
            }
        }

        private void unionInterval(long intervalLo, long intervalHi, boolean isIntervalUnboundedLo, boolean isIntervalUnboundedHi) {
            if (!hasRange) {
                hasRange = true;
                lo = intervalLo;
                hi = intervalHi;
                isUnboundedLo = isIntervalUnboundedLo;
                isUnboundedHi = isIntervalUnboundedHi;
                return;
            }
            isUnboundedLo |= isIntervalUnboundedLo;
            isUnboundedHi |= isIntervalUnboundedHi;
            if (!isUnboundedLo) {
                lo = Math.min(lo, intervalLo);
            }
            if (!isUnboundedHi) {
                hi = Math.max(hi, intervalHi);
            }
        }
    }
}
