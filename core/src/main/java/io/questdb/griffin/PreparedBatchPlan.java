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
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.batch.BatchExecution;
import io.questdb.griffin.batch.plan.PhysicalPlan;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.PlanExpressionVisitor;
import io.questdb.griffin.plan.logical.PlanTables;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.ReadPlan;
import io.questdb.griffin.plan.logical.Subquery;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.CharSequenceHashSet;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

public final class PreparedBatchPlan {
    private final @Nullable ObjList<Parameter> parameters;
    // the classes that the generation of the plan defined, which each execution reuses
    final BytecodeAssembler.DefinedClasses classes;
    final PlanTables tables;
    final @Nullable TableFunctionSources.Templates sources;
    final ObjList<Subquery> subqueries;
    final ObjList<QueryModel> subqueryModels = new ObjList<>();

    PreparedBatchPlan(PlanTables tables, TableFunctionSources functionSources, ObjList<QueryModel> models, ObjList<Subquery> subqueries,
                      LogicalPlan root, BindVariableService bindService, BytecodeAssembler.DefinedClasses classes) throws SqlException {
        this.classes = classes;
        this.tables = tables;
        this.subqueries = new ObjList<>(subqueries);
        for (int i = 0, n = models.size(); i < n; i++) {
            final QueryModel model = QueryModel.FACTORY.newInstance();
            model.getReferencedViews().addAll(models.getQuick(i).getReferencedViews());
            subqueryModels.add(model);
        }
        this.sources = functionSources.capture(models, subqueryModels);
        if (bindService == null || bindService.getIndexedVariableCount() == 0 && bindService.getNamedVariables().size() == 0) {
            parameters = null;
        } else {
            final CharSequenceHashSet names = new CharSequenceHashSet();
            final CharSequenceHashSet strictNames = new CharSequenceHashSet();
            final ParameterCollector collector = new ParameterCollector(names, strictNames, functionSources);
            collector.collect(root);
            parameters = new ObjList<>(names.size());
            for (int i = 0, n = names.size(); i < n; i++) {
                final String name = names.get(i).toString();
                final int index = name.charAt(0) == ':' ? -1 : FunctionResolver.bindVariableIndex(0, name);
                final Function value = index < 0 ? bindService.getFunction(name) : bindService.getFunction(index);
                if (value != null) {
                    final boolean isVarcharAcceptedForString = value.getType() == ColumnType.STRING && !strictNames.contains(name);
                    parameters.add(new Parameter(name, index, value.getType(), isVarcharAcceptedForString));
                }
            }
        }
    }

    /**
     * Builds another execution of {@code physicalPlan} in a compiler of its own: it instantiates
     * the physical plan concurrently with other executions, see {@link PhysicalPlan#instantiate}.
     * {@code analysis}: what the execution measures as EXPLAIN ANALYZE runs it, or null.
     */
    public BatchExecution newExecution(PhysicalPlan physicalPlan, SqlExecutionContext context, @Nullable PlanAnalysis analysis) throws SqlException {
        try (SqlCompiler compiler = context.getCairoEngine().getSqlCompiler()) {
            return compiler.newBatchExecution(this, physicalPlan, context, analysis);
        }
    }

    public void validateParameters(SqlExecutionContext context) {
        final BindVariableService service = context.getBindVariableService();
        if (parameters != null && service != null) {
            for (int i = 0, n = parameters.size(); i < n; i++) {
                final Parameter parameter = parameters.getQuick(i);
                final Function value = parameter.index < 0 ? service.getFunction(parameter.name) : service.getFunction(parameter.index);
                if (value != null && !parameter.accepts(value.getType())) {
                    throw TableReferenceOutOfDateException.ofBindVariable(parameter.name);
                }
            }
        }
    }

    private record Parameter(String name, int index, int type, boolean isVarcharAcceptedForString) {
        boolean accepts(int actual) {
            if (actual == type) {
                return true;
            }
            if (isVarcharAcceptedForString && actual == ColumnType.VARCHAR) {
                return true;
            }
            if (!ColumnType.isUndefinedArray(type) || !ColumnType.isArray(actual)) {
                return false;
            }
            final int element = ColumnType.decodeArrayElementType(type);
            final int actualElement = ColumnType.decodeArrayElementType(actual);
            if (ColumnType.isArrayWithWeakDims(type)) {
                // the text of an array bind of an element type other than VARCHAR parses into a DOUBLE[] value, see
                // ArrayBindVariable#parseArray; no function takes an array of an element type other than DOUBLE or
                // VARCHAR, so the plan only passes such a value on
                return element == actualElement || element == ColumnType.UNDEFINED
                        || element != ColumnType.VARCHAR && actualElement == ColumnType.DOUBLE;
            }
            return (element == ColumnType.UNDEFINED || element == actualElement)
                    && ColumnType.decodeWeakArrayDimensionality(type) == ColumnType.decodeWeakArrayDimensionality(actual);
        }
    }

    private static final class ParameterCollector implements PlanVisitor, PlanExpressionVisitor {
        private final TableFunctionSources functionSources;
        private final CharSequenceHashSet names;
        private final CharSequenceHashSet strictNames;
        private final ObjHashSet<LogicalPlan> visitedPlans = new ObjHashSet<>();

        private ParameterCollector(CharSequenceHashSet names, CharSequenceHashSet strictNames, TableFunctionSources functionSources) {
            this.names = names;
            this.strictNames = strictNames;
            this.functionSources = functionSources;
        }

        void collect(@Nullable LogicalPlan plan) {
            if (plan != null) {
                plan.walkTopDown(this);
            }
        }

        @Override
        public TreeWalk visit(LogicalPlan plan) {
            if (!visitedPlans.add(plan)) {
                return TreeWalk.SKIP_CHILDREN;
            }
            plan.visitReads(this);
            for (int i = 0, n = plan.getOutput().getColumnCount(); i < n; i++) {
                plan.visitOutputReads(i, this);
            }
            if (plan instanceof ReadPlan read) {
                collect(read.getTarget());
            } else if (plan instanceof FunctionSourcePlan source) {
                collectExpression(functionSources.getCall(source));
            }
            return TreeWalk.CONTINUE;
        }

        @Override
        public int visitColumnId(int columnId, int position) {
            return columnId;
        }

        @Override
        public BoundExpression visitExpression(BoundExpression expression) {
            collectExpression(expression);
            return expression;
        }

        private void collectExpression(@Nullable BoundExpression expression) {
            if (expression == null) {
                return;
            }
            if (expression instanceof BindVariableExpression bind) {
                if (!bind.isDynamicType()) {
                    final CharSequence name = bind.getName();
                    names.add(name);
                    if (bind.isPredefined() || bind.getDataType() != ColumnType.STRING) {
                        strictNames.add(name);
                    }
                }
                return;
            }
            if (expression instanceof CursorExpression cursor) {
                final Subquery subquery = cursor.getSubquery();
                if (subquery != null) {
                    collect(subquery.getRoot());
                }
                return;
            }
            if (expression instanceof FunctionExpression call) {
                for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                    collectExpression(call.argumentAt(i));
                }
            }
        }
    }
}
