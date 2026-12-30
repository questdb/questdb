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

package io.questdb.griffin.bind;

import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Binds a LATERAL body. A name the body does not define resolves against the preceding inputs of the
 * join, innermost lateral first, and binds as an outer column reference; decorrelation in
 * {@link io.questdb.griffin.optimiser.SqlOptimiser} rewrites the dependent step into ordinary joins.
 */
final class LateralBinder implements Mutable {
    private final SqlBinder binder;
    private final BindContext ctx;
    private final ObjectPool<OutputSchema> scopes;

    LateralBinder(BindContext ctx, SqlBinder binder, int minRetainedScopes) {
        this.ctx = ctx;
        this.binder = binder;
        this.scopes = new ObjectPool<>(OutputSchema::new, 2, minRetainedScopes);
    }

    @Override
    public void clear() {
        for (int i = 0, n = Math.min(scopes.getPeakPos(), scopes.getCapacity()); i < n; i++) {
            scopes.peekQuick(i).clearAndTrim();
        }
        scopes.clear();
    }

    /**
     * Clears the binder for another binding of the statement, without ending the statement's use of its scopes.
     */
    public void reset() {
        scopes.rewind(0);
    }

    /**
     * Binds the body of the dependent join step at {@code index}, whose outer scope is the output of
     * the inputs before it.
     */
    LogicalPlan bindLateral(QueryModel occurrence, JoinPlan join, int index, OutputSchema prefix, SqlExecutionContext executionContext) throws SqlException {
        final OutputSchema scope = scopes.next();
        if (prefix != null) {
            scope.addColumnsFrom(prefix);
        }
        for (int i = 0; i < index; i++) {
            final JoinInput input = join.getInputs().getQuick(i);
            scope.addColumnsFrom(input.getSourceOutput(), input.getBindingAlias());
        }
        final ObjList<OutputSchema> outerScopes = ctx.scope().outer().scopes;
        outerScopes.add(scope);
        try {
            return binder.bindSource(occurrence, executionContext);
        } finally {
            outerScopes.remove(outerScopes.size() - 1);
        }
    }

    /**
     * Binds the query of the sub-query predicate that joins as the filtering step at {@code index}, see
     * {@link io.questdb.griffin.plan.logical.JoinKind#isFiltering}. Its outer scope is the output of the inputs before
     * the step but the other filtering steps, whose columns the block does not read; it reads tables as an expression's
     * sub-query does, see {@link FunctionBinder#bindJoinedSubquery}.
     */
    LogicalPlan bindSubqueryPredicate(QueryModel query, JoinPlan join, int index, SqlExecutionContext executionContext) throws SqlException {
        final OutputSchema scope = scopes.next();
        for (int i = 0; i < index; i++) {
            final JoinInput input = join.getInputs().getQuick(i);
            if (!input.getJoinType().isFiltering()) {
                scope.addColumnsFrom(input.getSourceOutput(), input.getBindingAlias());
            }
        }
        return bindSubqueryPredicate(query, scope, executionContext);
    }

    /**
     * Binds the query of a joined sub-query predicate over {@code scope} as its outer correlation scope without
     * registering it in the statement's uncorrelated sub-query list.
     */
    LogicalPlan bindSubqueryPredicate(QueryModel query, OutputSchema scope, SqlExecutionContext executionContext) throws SqlException {
        final ObjList<OutputSchema> outerScopes = ctx.scope().outer().scopes;
        outerScopes.add(scope);
        try {
            return ctx.functionBinder.bindJoinedSubquery(query, binder, executionContext);
        } finally {
            outerScopes.remove(outerScopes.size() - 1);
        }
    }

    /**
     * The scope in which a sub-query that the block's WHERE reads as a value may read the columns of the block's
     * sources, the first {@code inputCount} inputs of the join, see {@link FunctionBinder#bindValueSubquery}.
     */
    OutputSchema correlationScope(JoinPlan join, int inputCount) {
        final OutputSchema scope = scopes.next();
        for (int i = 0; i < inputCount; i++) {
            final JoinInput input = join.getInputs().getQuick(i);
            scope.addColumnsFrom(input.getSourceOutput(), input.getBindingAlias());
        }
        return scope;
    }

    /**
     * The scope in which a sub-query that the block's WHERE reads as a value may read the columns of the block's single
     * source, {@code output}, which {@code alias} names.
     */
    OutputSchema correlationScope(OutputSchema output, CharSequence alias) {
        final OutputSchema scope = scopes.next();
        scope.addColumnsFrom(output, alias);
        return scope;
    }

    /**
     * The correlation scope for scalar sub-queries in the SELECT list of an aggregated block: exposes only the
     * input columns that appear as grouping keys, under their underlying input column names and qualifiers
     * (never SELECT output aliases or hidden aggregate/HAVING columns), mapped to the grouping's output column ids.
     */
    OutputSchema groupingCorrelationScope(GroupingPlan aggregate, @Nullable CharSequence sourceAlias) {
        final OutputSchema scope = scopes.next();
        final OutputSchema inputSchema = aggregate.getChild().getOutput();
        final OutputSchema aggOutput = aggregate.getOutput();
        final boolean hasQualifiers = inputSchema.hasColumnQualifiers();
        final ObjList<BoundExpression> keys = aggregate.getGroupingExpressions();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final BoundExpression key = keys.getQuick(i);
            if (key instanceof ColumnExpression col && !col.isCast()) {
                boolean isDuplicate = false;
                for (int j = 0; j < i; j++) {
                    if (keys.getQuick(j) instanceof ColumnExpression prev
                            && !prev.isCast()
                            && prev.getColumnId() == col.getColumnId()) {
                        isDuplicate = true;
                        break;
                    }
                }
                if (isDuplicate) {
                    continue;
                }
                final int inIdx = inputSchema.getColumnIndexById(col.getColumnId());
                if (inIdx >= 0) {
                    final CharSequence name = inputSchema.getColumnName(inIdx);
                    final CharSequence qualifier = hasQualifiers ? inputSchema.getColumnQualifier(inIdx) : sourceAlias;
                    scope.add(
                            aggOutput.getColumnId(i),
                            name,
                            aggOutput.getColumnType(i),
                            aggOutput.getMetadata(i),
                            true,
                            qualifier
                    );
                    scope.setSymbolTableStatic(scope.getColumnCount() - 1, aggOutput.isSymbolTableStatic(i));
                    if (hasQualifiers
                            && qualifier != null
                            && inputSchema.getColumnIndexQuiet(null, name, 0, name.length()) == OutputSchema.COLUMN_AMBIGUOUS) {
                        // Preserve unqualified ambiguity from FROM when another table also exposes this name.
                        scope.add(aggOutput.getColumnId(i), name, aggOutput.getColumnType(i), null, true, null);
                    }
                }
            }
        }
        return scope;
    }

    @TestOnly
    int getScopePoolCapacity() {
        return scopes.getCapacity();
    }
}
