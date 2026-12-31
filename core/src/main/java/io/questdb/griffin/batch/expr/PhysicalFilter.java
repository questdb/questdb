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

package io.questdb.griffin.batch.expr;

import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.griffin.batch.scan.DictionaryConjuncts;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.SymbolKeyExtractor;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Chars;
import io.questdb.std.IntHashSet;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * The physical operator for a {@link BatchFilter}: its predicate over the input it reads, the program that evaluates it,
 * which the planner creates as it constructs the operator, see {@link ExecutionScope#planProgram}. The filters of the drivers of
 * a segment share what one of them computes, see {@link DriverReads}.
 */
public final class PhysicalFilter extends PhysicalOperator<BatchOperator> {
    private final boolean canFailMergeOrder;
    private final int columnCount;
    // the conjuncts that the dictionaries of the Parquet files the filter reads can decide, in the order of the query
    private final ObjList<BoundExpression> dictionaryConjuncts;
    private final DriverReads driverReads;
    private final OutputSchema input;
    private final boolean isDirectBackwardSymbolEq;
    private final RecordMetadata metadata;
    // immutable top-level AND positive symbol equality / IN checks over static symbol columns for scan open early-exit, or null
    private final @Nullable ObjList<BatchFilter.MissingSymbolCheck> missingSymbolChecks;
    private final BoundExpression predicate;

    private PhysicalFilter(ExpressionPlanData planData, BatchTraits traits, boolean canFailMergeOrder, BoundExpression predicate, OutputSchema input,
                           RecordMetadata metadata, int columnCount, DriverReads driverReads, ObjList<BoundExpression> dictionaryConjuncts,
                           @Nullable ObjList<BatchFilter.MissingSymbolCheck> missingSymbolChecks, boolean isDirectBackwardSymbolEq) {
        super(planData, traits);
        this.canFailMergeOrder = canFailMergeOrder;
        this.predicate = predicate;
        this.input = input;
        this.metadata = metadata;
        this.columnCount = columnCount;
        this.driverReads = driverReads;
        this.dictionaryConjuncts = dictionaryConjuncts;
        this.missingSymbolChecks = missingSymbolChecks;
        this.isDirectBackwardSymbolEq = isDirectBackwardSymbolEq;
    }

    public static boolean isByRow(BoundExpression predicate) {
        return BatchPredicate.isByRow(predicate);
    }

    /**
     * A filter of rows of {@code rowMetadata}, whose leading columns {@code metadata} describes the predicate over, which
     * the planner lowers in {@code scope}.
     */
    public static PhysicalFilter of(BoundExpression predicate, OutputSchema input, RecordMetadata metadata, RecordMetadata rowMetadata,
                                    DriverReads driverReads, ExecutionScope scope) throws SqlException {
        final ExpressionPlanData planData = new ExpressionPlanData();
        try {
            if (BatchPredicate.isByRow(predicate)) {
                NativeExpressionLowering.checkBatchRoutes(predicate);
                return new PhysicalFilter(planData, BatchFilter.traits(BatchTraits.Evaluation.IN_ORDER, false), true, predicate, input, metadata,
                        rowMetadata.getColumnCount(), driverReads, new ObjList<>(), null, false);
            }
            final NativeExpression program = scope.planProgram(planData, NativePredicate.expressions(predicate), null, input);
            final ObjList<BoundExpression> dictionaryConjuncts = driverReads.isParquetRead ? DictionaryConjuncts.testable(predicate, program) : new ObjList<>();
            final ObjList<BatchFilter.MissingSymbolCheck> missingSymbolChecks = !program.canFailRows() && !SqlExecutionRequirements.isObserved(predicate)
                    ? extractMissingSymbolChecks(predicate, input) : null;
            final boolean isDirectBackwardSymbolEq = driverReads.isBackwardScan
                    && !driverReads.isParquetRead
                    && missingSymbolChecks != null
                    && missingSymbolChecks.size() == 1
                    && isSingleSymbolEqualsPredicate(predicate);
            return new PhysicalFilter(planData, BatchFilter.traits(program.evaluation(), program.canReplay()), program.canFailRows(), predicate, input, metadata,
                    rowMetadata.getColumnCount(), driverReads, dictionaryConjuncts, missingSymbolChecks, isDirectBackwardSymbolEq);
        } catch (Throwable th) {
            Misc.free(planData, th);
            throw th;
        }
    }

    @Override
    public boolean canFailMergeOrder() {
        return canFailMergeOrder;
    }

    @TestOnly
    public OutputSchema getInput() {
        return input;
    }

    @TestOnly
    public BoundExpression getPredicate() {
        return predicate;
    }

    /**
     * The conjuncts that the dictionaries of the Parquet files the filter reads can decide, see
     * {@link DictionaryConjuncts}, in the order of the query.
     */
    public ObjList<BoundExpression> getDictionaryConjuncts() {
        return dictionaryConjuncts;
    }

    /**
     * The input columns the filter reads to choose its rows, which its input may read before its other columns, or null.
     */
    public @Nullable IntHashSet getLateColumns() {
        return driverReads.lateColumns;
    }

    @Override
    protected BatchFilter build(ExecutionScope scope, int driver) throws SqlException {
        final BatchPredicate evaluated = BatchPredicate.of(predicate, input, metadata, scope);
        try {
            final ObjList<BatchFilter.MissingSymbolCheck> missingChecks = !evaluated.isWaiting() ? missingSymbolChecks : null;
            final DictionaryConjuncts dictionaries = dictionaryConjuncts.size() > 0
                    ? new DictionaryConjuncts((NativePredicate) evaluated, driverReads.consumedColumns, driverReads.stage0Columns, driverReads.isLateSplit)
                    : null;
            return new BatchFilter(columnCount, traits(), evaluated, driverReads.lateColumns, driverReads.lateAuxOnlyColumns,
                    driverReads.consumedColumns, dictionaries, driverReads.isSecondaryParquet, missingChecks,
                    isDirectBackwardSymbolEq && missingChecks != null);
        } catch (Throwable th) {
            Misc.free(evaluated, th);
            throw th;
        }
    }

    private static BatchFilter.MissingSymbolValue toMissingSymbolValue(BoundExpression expr) throws SqlException {
        if (expr instanceof ConstantExpression constant) {
            final CharSequence text = ColumnType.tagOf(constant.getDataType()) == ColumnType.CHAR
                    ? (constant.getLongValue() == 0 ? null : String.valueOf((char) constant.getLongValue()))
                    : constant.getSymbolKeyText();
            return BatchFilter.MissingSymbolValue.constant(text);
        }
        final BindVariableExpression parameter = (BindVariableExpression) expr;
        final CharSequence name = parameter.getName();
        if (name.charAt(0) == ':') {
            return BatchFilter.MissingSymbolValue.namedBind(Chars.toString(name));
        }
        return BatchFilter.MissingSymbolValue.indexedBind(FunctionResolver.bindVariableIndex(parameter.getPosition(), name));
    }

    private static @Nullable ObjList<BatchFilter.MissingSymbolCheck> extractMissingSymbolChecks(BoundExpression predicate, OutputSchema input) throws SqlException {
        return collectMissingSymbolChecks(predicate, input, null);
    }

    private static @Nullable ObjList<BatchFilter.MissingSymbolCheck> collectMissingSymbolChecks(
            BoundExpression expr,
            OutputSchema input,
            @Nullable ObjList<BatchFilter.MissingSymbolCheck> out
    ) throws SqlException {
        if (!(expr instanceof FunctionExpression call)) {
            return out;
        }
        if (call.isAnd()) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                out = collectMissingSymbolChecks(call.argumentAt(i), input, out);
            }
            return out;
        }
        final CharSequence name = call.getIntrinsicName();
        final int argCount = call.getArgumentCount();
        if ("=".equals(name) && argCount == 2) {
            for (int i = 0; i < 2; i++) {
                if (call.argumentAt(i) instanceof ColumnExpression col
                        && !col.isCast()
                        && ColumnType.isSymbol(col.getDataType())) {
                    final int colIdx = input.getColumnIndexById(col.getColumnId());
                    final BoundExpression val = call.argumentAt(1 - i);
                    if (colIdx >= 0 && input.isSymbolTableStatic(colIdx) && SymbolKeyExtractor.isKeyValue(val)) {
                        final ObjList<BatchFilter.MissingSymbolValue> vals = new ObjList<>(1);
                        vals.add(toMissingSymbolValue(val));
                        if (out == null) {
                            out = new ObjList<>(2);
                        }
                        out.add(new BatchFilter.MissingSymbolCheck(colIdx, vals));
                    }
                    return out;
                }
            }
            return out;
        }
        if ("in".equals(name) && argCount >= 2
                && call.argumentAt(0) instanceof ColumnExpression col
                && !col.isCast()
                && ColumnType.isSymbol(col.getDataType())) {
            final int colIdx = input.getColumnIndexById(col.getColumnId());
            if (colIdx >= 0 && input.isSymbolTableStatic(colIdx)) {
                for (int i = 1; i < argCount; i++) {
                    if (!SymbolKeyExtractor.isKeyValue(call.argumentAt(i))) {
                        return out;
                    }
                }
                final ObjList<BatchFilter.MissingSymbolValue> vals = new ObjList<>(argCount - 1);
                for (int i = 1; i < argCount; i++) {
                    vals.add(toMissingSymbolValue(call.argumentAt(i)));
                }
                if (out == null) {
                    out = new ObjList<>(2);
                }
                out.add(new BatchFilter.MissingSymbolCheck(colIdx, vals));
            }
        }
        return out;
    }

    private static boolean isSingleSymbolEqualsPredicate(BoundExpression expr) {
        return expr instanceof FunctionExpression call
                && "=".equals(call.getIntrinsicName())
                && call.getArgumentCount() == 2;
    }

    /**
     * What a filter right over a scan asks of its input. {@code lateColumns} are the input columns the filter reads to
     * choose its rows, which its input may read before its other columns, see {@link io.questdb.griffin.batch.scan.LateFilterRows}, or null where it
     * defers nothing. With {@code isParquetRead} the input is a scan whose columns are those of Parquet files, which may
     * test their dictionaries before it reads the rows, see {@link DictionaryConjuncts}; {@code consumedColumns} are those
     * of its columns that a stage after the filter reads, or null for all.
     */
    public record DriverReads(
            @Nullable IntHashSet lateColumns,
            @Nullable IntHashSet lateAuxOnlyColumns,
            boolean isParquetRead,
            @Nullable IntHashSet consumedColumns,
            boolean isBackwardScan,
            boolean isSecondaryParquet,
            @Nullable IntHashSet stage0Columns,
            boolean isLateSplit
    ) {
        public static final DriverReads NONE = new DriverReads(null, null, false, null, false, false, null, false);

        public DriverReads(@Nullable IntHashSet lateColumns, @Nullable IntHashSet lateAuxOnlyColumns,
                           boolean isParquetRead, @Nullable IntHashSet consumedColumns, boolean isBackwardScan) {
            this(lateColumns, lateAuxOnlyColumns, isParquetRead, consumedColumns, isBackwardScan, false, null, false);
        }

        public DriverReads(@Nullable IntHashSet lateColumns, boolean isParquetRead, @Nullable IntHashSet consumedColumns, boolean isBackwardScan) {
            this(lateColumns, null, isParquetRead, consumedColumns, isBackwardScan, false, null, false);
        }

        public static DriverReads secondaryParquet(
                @Nullable IntHashSet consumedColumns,
                @Nullable IntHashSet stage0Columns,
                boolean isBackwardScan,
                boolean isLateSplit
        ) {
            return new DriverReads(null, null, true, consumedColumns, isBackwardScan, true, stage0Columns, isLateSplit);
        }
    }
}
