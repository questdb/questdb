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


package io.questdb.griffin.batch;

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.UnnestSpec;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

/**
 * The description of a {@link BatchUnnest} step: the expressions it expands each input row by and the layout of their
 * elements. Each execution builds the functions of each driver's expansion.
 */
final class UnnestDescriptor extends OperatorDescriptor<BatchUnnest> {
    private final RecordMetadata elementMetadata;
    private final OutputSchema input;
    private final int inputColumnCount;
    private final RecordMetadata inputMetadata;
    private final int maxJsonValueSize;
    private final UnnestSpec spec;

    /**
     * The expansion of rows of {@code inputMetadata} by the expressions of {@code spec} over rows of {@code input},
     * whose elements {@code elementMetadata} describes, after the first {@code inputColumnCount} columns of each row.
     */
    UnnestDescriptor(UnnestSpec spec, OutputSchema input, RecordMetadata inputMetadata, RecordMetadata elementMetadata, int inputColumnCount,
                     int maxJsonValueSize) {
        super(BatchTraits.BLOCKING);
        this.spec = spec;
        this.input = input;
        this.inputMetadata = inputMetadata;
        this.elementMetadata = elementMetadata;
        this.inputColumnCount = inputColumnCount;
        this.maxJsonValueSize = maxJsonValueSize;
    }

    @Override
    BatchUnnest build(ExecutionScope scope, int driver) throws SqlException {
        final ObjList<Function> functions = functions(scope.getFunctionInstantiator(), scope.getExecutionContext());
        // the operator owns the functions, on success or failure
        return new BatchUnnest(functions, spec.getJsonColumnNames(), spec.getJsonColumnTypes(), spec.hasOrdinality(), elementMetadata, inputColumnCount,
                maxJsonValueSize);
    }

    private ObjList<Function> functions(FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        final ObjList<BoundExpression> expressions = spec.getExpressions();
        final ObjList<Function> functions = new ObjList<>(expressions.size());
        try {
            for (int i = 0, n = expressions.size(); i < n; i++) {
                functions.add(BatchExpression.recordFunction(expressions.getQuick(i), input, inputMetadata, instantiator, context, null));
            }
            return functions;
        } catch (Throwable th) {
            Misc.freeObjList(functions, th);
            throw th;
        }
    }
}
