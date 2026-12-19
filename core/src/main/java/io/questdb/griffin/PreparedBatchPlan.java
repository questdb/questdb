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
import io.questdb.griffin.batch.BatchArtifactCache;
import io.questdb.griffin.batch.BatchExecution;
import io.questdb.griffin.batch.BatchPlan;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.PlanTables;
import io.questdb.griffin.plan.logical.Subquery;
import io.questdb.std.CharSequenceHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

public final class PreparedBatchPlan implements QuietCloseable {
    private final @Nullable ObjList<Parameter> parameters;
    // the code the plan's generations compile, which each execution generated after the first reuses
    final BatchArtifactCache artifacts;
    // the consumer of the plan reads the page frames of its scan, see SqlExecutionContext#isPageFrameRead
    final boolean isPageFrameRead;
    // the result feeds a table writer, see BatchPlanGenerator#generate
    final boolean isTableWriterResult;
    final LogicalPlan root;
    final PlanTables tables;
    final @Nullable TableFunctionSources.Templates sources;
    final ObjList<Subquery> subqueries;
    final ObjList<QueryModel> subqueryModels = new ObjList<>();

    PreparedBatchPlan(LogicalPlan root, boolean isTableWriterResult, boolean isPageFrameRead, PlanTables tables, TableFunctionSources functionSources,
                      ObjList<QueryModel> models, ObjList<Subquery> subqueries,
                      ObjectPool<BindVariableExpression> bindings, BindVariableService bindService,
                      BatchArtifactCache artifacts) throws SqlException {
        this.artifacts = artifacts;
        this.root = root;
        this.isTableWriterResult = isTableWriterResult;
        this.isPageFrameRead = isPageFrameRead;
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
            for (int i = 0, n = bindings.getPos(); i < n; i++) {
                names.add(bindings.peekQuick(i).getName());
            }
            if (sources != null) {
                for (int i = 0, n = sources.expressions.size(); i < n; i++) {
                    collectParameters(sources.expressions.getQuick(i), names);
                }
            }
            parameters = new ObjList<>(names.size());
            for (int i = 0, n = names.size(); i < n; i++) {
                final String name = names.get(i).toString();
                final int index = name.charAt(0) == ':' ? -1 : FunctionResolver.bindVariableIndex(0, name);
                final Function value = index < 0 ? bindService.getFunction(name) : bindService.getFunction(index);
                if (value != null) {
                    parameters.add(new Parameter(name, index, value.getType()));
                }
            }
        }
    }

    /**
     * Releases the plan's references on its compiled code; executions still open keep theirs.
     */
    @Override
    public void close() {
        artifacts.close();
    }

    /**
     * Builds another execution of the plan, whose descriptors {@code descriptors} are, in a compiler of its own: it
     * instantiates the descriptors when they are reusable, concurrently with other executions, and generates the plan
     * again otherwise, one generation at a time, see {@link BatchPlan#isReusable()}.
     */
    public BatchExecution newExecution(BatchPlan descriptors, SqlExecutionContext context) throws SqlException {
        if (descriptors.isReusable()) {
            return newExecution0(descriptors, context);
        }
        // a generation reads the plan's tables and logical plan as it describes them again
        synchronized (this) {
            return newExecution0(descriptors, context);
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

    private static void collectParameters(ExpressionNode expression, CharSequenceHashSet names) {
        if (expression == null) {
            return;
        }
        if (expression.type == ExpressionNode.BIND_VARIABLE) {
            names.add(expression.token);
        }
        collectParameters(expression.lhs, names);
        collectParameters(expression.rhs, names);
        for (int i = 0, n = expression.args.size(); i < n; i++) {
            collectParameters(expression.args.getQuick(i), names);
        }
    }

    private BatchExecution newExecution0(BatchPlan descriptors, SqlExecutionContext context) throws SqlException {
        try (SqlCompiler compiler = context.getCairoEngine().getSqlCompiler()) {
            return compiler.newBatchExecution(this, descriptors, context);
        }
    }

    private record Parameter(String name, int index, int type) {
        boolean accepts(int actual) {
            if (actual == type) {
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
}
