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
import io.questdb.griffin.CharacterStore;
import io.questdb.griffin.FilteredAggregateFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanRewriter;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.UniqueColumnNames;
import io.questdb.std.ObjList;

/**
 * Computes the SYMBOL that an aggregate such as first() returns, when no column of its input holds it, in a projection
 * under the GROUP BY, for the batch engine. The aggregate keeps the key of the SYMBOL in the state of its group. As a
 * column of the input holds the key, every operator that merges the states of a group, and every reader of the result,
 * finds the dictionary of the key where it finds that of a column of a table. A SYMBOL that must be computed at the row
 * the aggregate reads it for, see {@link SqlExecutionRequirements#isComputedAhead}, stays with the aggregate, which then
 * runs on one thread.
 */
final class SymbolArgumentProjection implements OptimiserPass {
    private static final String COLUMN_NAME = "symbol";
    private final ObjList<BoundExpression> arguments = new ObjList<>();
    private final CharacterStore characterStore;
    private final OptimiserContext context;
    private final PlanRewriter groupings = this::project;
    private final UniqueColumnNames takenNames;

    SymbolArgumentProjection(OptimiserContext context, CharacterStore characterStore, UniqueColumnNames takenNames) {
        this.context = context;
        this.characterStore = characterStore;
        this.takenNames = takenNames;
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        return context.isBatch() ? plan.rewriteBottomUp(groupings) : plan;
    }

    @Override
    public String getName() {
        return "symbol argument projection";
    }

    private static boolean isProjected(FunctionExpression aggregate) {
        if (!ColumnType.isSymbol(aggregate.getDataType()) || aggregate.getArgumentCount() == 0) {
            return false;
        }
        final BoundExpression argument = aggregate.argumentAt(0);
        return ColumnType.isSymbol(argument.getDataType()) && !(argument instanceof ColumnExpression column && !column.isCast())
                && SqlExecutionRequirements.isComputedAhead(argument) && !argument.isVolatile()
                && !(aggregate.getOverload().getImplementation() instanceof FilteredAggregateFactory
                && Fallibility.mayFailOnColumnValue(argument));
    }

    /**
     * The column of {@code projection}, past the first {@code inputCount} ones, that holds {@code argument}, which it
     * adds when no aggregate before has the same argument.
     */
    private int columnOf(ProjectPlan projection, int inputCount, BoundExpression argument) {
        final ObjList<BoundExpression> expressions = projection.getExpressions();
        for (int i = inputCount, n = expressions.size(); i < n; i++) {
            if (LogicalPlans.isSameExpression(expressions.getQuick(i), argument)) {
                return i;
            }
        }
        final OutputSchema input = projection.getChild().getOutput();
        final boolean isStatic = argument instanceof ColumnExpression column && input.isSymbolTableStatic(input.getColumnIndexById(column.getColumnId()));
        expressions.add(argument);
        final int index = expressions.size() - 1;
        projection.getOutput().add(context.newColumnId(), takenNames.take(COLUMN_NAME, characterStore), ColumnType.SYMBOL, false);
        projection.getOutput().setSymbolTableStatic(index, isStatic);
        return index;
    }

    private LogicalPlan project(LogicalPlan plan) {
        if (!(plan instanceof GroupingPlan grouping)) {
            return plan;
        }
        final ObjList<FunctionExpression> aggregates = grouping.getAggregates();
        final int inputCount = grouping.getChild().getOutput().getColumnCount();
        ProjectPlan projection = null;
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            final FunctionExpression aggregate = aggregates.getQuick(i);
            if (!isProjected(aggregate)) {
                continue;
            }
            if (projection == null) {
                projection = context.firstColumns(grouping.getChild(), inputCount);
                takenNames.of(projection.getOutput());
            }
            final BoundExpression argument = aggregate.argumentAt(0);
            aggregates.setQuick(i, overColumn(aggregate, projection, columnOf(projection, inputCount, argument)));
        }
        if (projection != null) {
            takenNames.clear();
            if (grouping.getChild() instanceof HorizonJoinPlan horizon) {
                horizon.setConsumer(HorizonJoinPlan.Consumer.PROJECTION);
            }
            grouping.replaceInput(0, projection);
        }
        return grouping;
    }

    /**
     * {@code aggregate} over column {@code index} of {@code projection} in place of its first argument.
     */
    private FunctionExpression overColumn(FunctionExpression aggregate, ProjectPlan projection, int index) {
        arguments.add(context.columnAt(projection.getOutput(), index, aggregate.argumentAt(0).getPosition()));
        for (int i = 1, n = aggregate.getArgumentCount(); i < n; i++) {
            arguments.add(aggregate.argumentAt(i));
        }
        try {
            return context.getRewriter().overArguments(aggregate, arguments);
        } finally {
            arguments.clear();
        }
    }
}
