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

package io.questdb.griffin.batch.plan;

import io.questdb.griffin.batch.BatchExecution;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.expr.NativeExpressionLowering;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.std.Chars;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;

/**
 * The description of the assignments of an UPDATE: the values its SET computes from the rows the UPDATE writes, and
 * their metadata, which the planner lays out from the SET. Each execution builds the functions of the values again,
 * which its result delivers to the table writer with the row ids of the rows, see {@link BatchExecution}.
 */
final class UpdateAssignments extends PhysicalNode<UpdateAssignments.Values> {
    private final OutputSchema input;
    private final RecordMetadata metadata;
    private final GenericRecordMetadata output = new GenericRecordMetadata();
    private final ProjectPlan set;

    /**
     * {@code set}: the SET over rows of {@code metadata}.
     */
    UpdateAssignments(ProjectPlan set, RecordMetadata metadata) throws SqlException {
        final ObjList<BoundExpression> expressions = set.getExpressions();
        for (int i = 0, n = expressions.size(); i < n; i++) {
            NativeExpressionLowering.checkBatchRoutes(expressions.getQuick(i));
        }
        this.set = set;
        this.input = set.getChild().getOutput();
        this.metadata = metadata;
        final OutputSchema schema = set.getOutput();
        for (int i = 0, n = schema.getColumnCount(); i < n; i++) {
            final int type = schema.getColumnType(i);
            // a value keeps the static symbol table its function reports
            output.add(new TableColumnMetadata(Chars.toString(schema.getColumnName(i)), type, IndexType.NONE, 0,
                    ColumnType.isSymbol(type) && schema.isSymbolTableStatic(i), PlanMetadata.computedFields(type, schema, i)));
        }
    }

    /**
     * The metadata of the values, in the order of the SET.
     */
    RecordMetadata getMetadata() {
        return output;
    }

    /**
     * Builds the functions of the values of the execution of {@code scope}, in the order of the SET, which the caller
     * owns.
     */
    @Override
    protected Values build(ExecutionScope scope, int driver) throws SqlException {
        final FunctionInstantiator instantiator = scope.getFunctionInstantiator();
        final SqlExecutionContext context = scope.getExecutionContext();
        final ObjList<BoundExpression> expressions = set.getExpressions();
        final ObjList<Function> functions = new ObjList<>(expressions.size());
        try {
            for (int i = 0, n = expressions.size(); i < n; i++) {
                final BoundExpression expression = expressions.getQuick(i);
                functions.add(set.hasUpdateConversions()
                        ? instantiator.instantiateUpdateAssignment(expression, set.getUpdateTargetTypes().getQuick(i), input, metadata, context)
                        : instantiator.instantiateBatchExpression(expression, input, metadata, context, null));
            }
            return new Values(functions);
        } catch (Throwable th) {
            Misc.freeObjList(functions, th);
            throw th;
        }
    }

    /**
     * Whether the functions of {@code values} report the metadata the SET declares, see {@link PlanMetadata#isComputedAs}.
     */
    @Override
    protected boolean describes(Values values) {
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            if (!PlanMetadata.isComputedAs(output, i, values.functions.getQuick(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * The functions of the values of an execution, in the order of the SET, which own them.
     */
    record Values(ObjList<Function> functions) implements QuietCloseable {
        @Override
        public void close() {
            Misc.freeObjList(functions);
        }
    }
}
