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

package io.questdb.griffin.batch.join;

import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.agg.AggregateArguments;
import io.questdb.griffin.batch.agg.AggregateFilters;
import io.questdb.griffin.batch.agg.BatchAggregateCompiler;
import io.questdb.griffin.batch.expr.InputProjection;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * What an ASOF or a WINDOW JOIN evaluates for pairs of a master row and a slave row: the filter, and for each aggregate
 * call its arguments and the condition of its FILTER. The pairs have the columns that these read, those of the master
 * first, and {@link InputProjection projections} compute what is no column of them.
 * <p>
 * The values of all pairs of a batch are computed at once, where one that fails is an error of its cell, which its reader
 * raises for a pair that passes. A value whose evaluation the query can see, as it changes with each call or waits, is
 * computed for the pairs that pass alone: a projection ahead of it computes the filter and the conditions.
 */
public final class PairLayout {
    // by call, the values that its kernel reads
    private final ObjList<IntList> arguments = new ObjList<>();
    private final InputProjection computed;
    private final PairColumns columns;
    // by call, the value with the condition of its FILTER, or -1
    private final IntList conditions = new IntList();
    private final InputProjection guards;
    private final IntList valueColumns = new IntList();
    private final GenericRecordMetadata values = new GenericRecordMetadata();

    /**
     * The expressions read columns of {@code scope}, of which the first {@code masterColumnCount} are those of the rows of
     * {@code master} and the others those of {@code slave}, at {@code places}, or in their order when that is null.
     * {@code filter}: that of the step, or null.
     */
    public PairLayout(OutputSchema scope, int masterColumnCount, @Nullable BoundExpression filter, ObjList<FunctionExpression> calls, RecordMetadata master,
                      RecordMetadata slave, @Nullable IntList places) throws SqlException {
        this.columns = new PairColumns(filter, calls, scope, masterColumnCount, master, slave, places);
        this.guards = new InputProjection(columns.getSchema(), columns.getMetadata());
        final int callCount = calls.size();
        final ObjList<BoundExpression> callConditions = new ObjList<>(callCount);
        final IntList guardColumns = new IntList(callCount);
        boolean isFilterGuard = false;
        for (int i = 0; i < callCount; i++) {
            final FunctionExpression call = calls.getQuick(i);
            final FunctionExpression base = BatchAggregateCompiler.withKernel(call);
            final BoundExpression condition = AggregateFilters.condition(call, base.getArgumentCount());
            final boolean isGuarded = hasGuardedArgument(base);
            isFilterGuard |= isGuarded && filter != null;
            callConditions.add(condition);
            guardColumns.add(isGuarded && condition != null ? guards.addDistinct(condition, ColumnType.BOOLEAN, "filter") : -1);
        }
        final int filterColumn = isFilterGuard ? guards.addDistinct(filter, ColumnType.BOOLEAN, "filter") : -1;
        final OutputSchema schema = guards.getSchema();
        this.computed = new InputProjection(schema, guards.getMetadata());
        final BoundExpression passes = guard(schema, filterColumn, filter);
        if (passes != null) {
            addValue(passes, ColumnType.BOOLEAN);
        }
        for (int i = 0; i < callCount; i++) {
            final FunctionExpression base = calls.getQuick(i).withoutAggregateFilters();
            final BoundExpression condition = guard(schema, guardColumns.getQuick(i), callConditions.getQuick(i));
            final IntList types = BatchAggregateCompiler.argumentTypes(base, null);
            final IntList own = new IntList(types.size());
            for (int j = 0, n = types.size(); j < n; j++) {
                BoundExpression argument = base.argumentAt(j);
                final int type = AggregateArguments.valueType(types.getQuick(j), argument);
                if (isGuarded(argument, type)) {
                    argument = condition != null ? AggregateFilters.where(condition, argument, argument.getPosition()) : argument;
                    argument = passes != null ? AggregateFilters.where(passes, argument, argument.getPosition()) : argument;
                }
                own.add(addValue(argument, type));
            }
            arguments.add(own);
            conditions.add(condition != null ? addValue(condition, ColumnType.BOOLEAN) : -1);
        }
    }

    /**
     * {@code expression}, or the read of the column {@code column} of {@code schema} that has its values, unless negative.
     */
    private static @Nullable BoundExpression guard(OutputSchema schema, int column, @Nullable BoundExpression expression) {
        return column >= 0 ? new ColumnExpression().of(schema.getColumnId(column), ColumnType.BOOLEAN, expression.getPosition()) : expression;
    }

    private static boolean hasGuardedArgument(FunctionExpression call) {
        final IntList types = BatchAggregateCompiler.argumentTypes(call, null);
        for (int i = 0, n = types.size(); i < n; i++) {
            if (isGuarded(call.argumentAt(i), types.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether nothing may compute {@code argument} for a pair that does not pass, unless it is a symbol, whose keys no CASE
     * has.
     */
    private static boolean isGuarded(BoundExpression argument, int type) {
        return !ColumnType.isSymbol(type) && (argument.isVolatile() || !SqlExecutionRequirements.isComputedAhead(argument));
    }

    /**
     * Adds the values of {@code expression} as {@code type}, and returns their place behind the filter.
     */
    private int addValue(BoundExpression expression, int type) {
        final int column = computed.columnOf(expression, type, "value");
        final int first = getFirstArgument();
        final int place = valueColumns.indexOf(column, Math.min(first, valueColumns.size()), valueColumns.size());
        if (place >= 0) {
            return place - first;
        }
        valueColumns.add(column);
        values.add(new TableColumnMetadata("value" + valueColumns.size(), type, IndexType.NONE, 0, false, null));
        return valueColumns.size() - 1 - first;
    }

    /**
     * Adds the projections that compute the values, if any, to {@code stages}.
     */
    void addTo(ObjList<PhysicalOperator<?>> stages, ExecutionScope scope) throws SqlException {
        guards.addTo(stages, scope);
        computed.addTo(stages, scope);
    }

    /**
     * By argument of call {@code call}, its place among the values behind the filter.
     */
    IntList getArguments(int call) {
        return arguments.getQuick(call);
    }

    /**
     * The place of the condition of call {@code call} among the values behind the filter, or -1 without one.
     */
    int getCondition(int call) {
        return conditions.getQuick(call);
    }

    /**
     * The number of the values ahead of the arguments: 1 with a filter, or 0.
     */
    int getFirstArgument() {
        return columns.getResidual() != null ? 1 : 0;
    }

    /**
     * The pairs, whose columns the expressions read.
     */
    public PairColumns getColumns() {
        return columns;
    }

    /**
     * By value, its column of the rows that the last projection puts out, or of the pairs without one.
     */
    IntList getValueColumns() {
        return valueColumns;
    }

    /**
     * What the kernels read of the pairs: the filter, if any, then the arguments and the conditions of the calls.
     */
    RecordMetadata getValues() {
        return values;
    }
}
