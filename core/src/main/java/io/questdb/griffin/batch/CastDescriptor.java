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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.constants.NullConstant;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

/**
 * The description of the projection that casts the columns of rows of {@code base} to the types of {@code metadata}:
 * the branch of a set operation to the operation's types, or the rows of a UNION to the SYMBOL columns it carries as
 * STRING. Per column it passes the input column on, writes NULL from a NULL column, or computes the cast the plan
 * selected, which each execution compiles again, so that each execution's casts to SYMBOL build dictionaries of their
 * own. A deferred projection, over a branch whose readers compute its rows, see {@link BatchLazyProjection#deferOutput},
 * computes each cast when a reader reads it. The planner lowers the casts as it constructs the descriptor, see
 * {@link ExecutionScope#planColumn}, for the traits of the projection and the overloads its kernels select.
 */
final class CastDescriptor extends OperatorDescriptor<BatchOperator> {
    private final RecordMetadata base;
    // per column, the cast the plan selected, or null where the column passes on or is NULL
    private final ObjList<FunctionExpression> casts;
    private final boolean isDeferred;
    private final RecordMetadata metadata;
    // the value of a column of NULL, which the projection writes as the NULL of the column's type
    private final ConstantExpression nullValue = new ConstantExpression().ofNull(0);
    private final int position;
    // the input the casts read, its column ids the column indexes of base
    private final OutputSchema schema;

    private CastDescriptor(ExpressionPlanData planData, BatchTraits traits, RecordMetadata base, RecordMetadata metadata, int position, boolean isDeferred,
                           OutputSchema schema, ObjList<FunctionExpression> casts) {
        super(planData, traits);
        this.base = base;
        this.metadata = metadata;
        this.position = position;
        this.isDeferred = isDeferred;
        this.schema = schema;
        this.casts = casts;
    }

    /**
     * Selects the casts from the column types of {@code base} to those of {@code metadata}, which the planner lowers in
     * {@code scope}; an array cast fails at {@code position}.
     */
    static CastDescriptor of(RecordMetadata base, RecordMetadata metadata, int position, boolean isDeferred, ExecutionScope scope) throws SqlException {
        final FunctionInstantiator instantiator = scope.getFunctionInstantiator();
        final SqlExecutionContext context = scope.getExecutionContext();
        final int count = metadata.getColumnCount();
        final OutputSchema schema = new OutputSchema();
        final ObjList<FunctionExpression> casts = new ObjList<>(count);
        for (int i = 0; i < count; i++) {
            schema.addColumnFrom(base, i, i);
            final int from = base.getColumnType(i);
            final int to = metadata.getColumnType(i);
            if (from == to || from == ColumnType.NULL) {
                casts.add(null);
            } else {
                final int pos = ColumnType.isArray(to) ? position : 0;
                casts.add(instantiator.bindCast(new ColumnExpression().of(i, from, pos), to, pos, context));
            }
        }
        // the executions of the plan read the schema concurrently
        schema.freeze();
        final ExpressionPlanData planData = new ExpressionPlanData();
        if (isDeferred) {
            // the readers compute each cast through its function, and the projection drops no row
            return new CastDescriptor(planData, BatchLazyProjection.traits(false), base, metadata, position, true, schema, casts);
        }
        // the projection passes the columns of the same type on, and computes the others: a NULL column as a constant
        final IntList inputIndexes = new IntList(count);
        boolean canReadAhead = true;
        for (int i = 0; i < count; i++) {
            final FunctionExpression cast = casts.getQuick(i);
            if (cast != null) {
                inputIndexes.add(-1);
                canReadAhead &= (cast.getFunctionFlags() & BoundExpression.CONSTANT) != 0 || scope.planColumn(planData, cast, schema, base).canReadAhead();
            } else {
                inputIndexes.add(base.getColumnType(i) == metadata.getColumnType(i) ? i : -1);
            }
        }
        return new CastDescriptor(planData, BatchProjection.traits(metadata, inputIndexes, false, canReadAhead, null), base, metadata, position, false,
                schema, casts);
    }

    @Override
    boolean hasDeferredProjection(boolean hasDeferredInput) {
        return isDeferred;
    }

    @Override
    BatchOperator build(ExecutionScope scope, int driver) throws SqlException {
        return isDeferred ? deferred(scope) : projection(scope);
    }

    /** The deferred projection, which computes each cast through its function when a reader reads it. */
    private BatchLazyProjection deferred(ExecutionScope scope) throws SqlException {
        final FunctionInstantiator instantiator = scope.getFunctionInstantiator();
        final SqlExecutionContext context = scope.getExecutionContext();
        final int count = metadata.getColumnCount();
        final IntList indexes = new IntList(count);
        final ObjList<Function> functions = new ObjList<>(count);
        BatchLazyProjection projection = null;
        try {
            for (int i = 0; i < count; i++) {
                final FunctionExpression cast = casts.getQuick(i);
                if (cast != null) {
                    indexes.add(-1);
                    functions.add(BatchExpression.recordFunction(cast, schema, base, instantiator, context, null));
                } else if (base.getColumnType(i) == metadata.getColumnType(i)) {
                    indexes.add(i);
                    functions.add(FunctionResolver.createColumn(position, i, base));
                } else {
                    indexes.add(-1);
                    functions.add(NullConstant.NULL);
                }
            }
            final ObjList<BatchLazyProjection.Level> levels = new ObjList<>(1);
            levels.add(new BatchLazyProjection.Level(metadata, functions, indexes, false));
            projection = new BatchLazyProjection(levels, new ObjList<>(), new IntList(), new ObjList<>(), false, false);
            projection.deferOutput(base);
            return projection;
        } catch (Throwable th) {
            if (projection != null) {
                Misc.free(projection, th);
            } else {
                Misc.freeObjList(functions, th);
            }
            throw th;
        }
    }

    /** The projection that computes each cast through its kernel, and the NULL of a column of NULL as a constant. */
    private BatchProjection projection(ExecutionScope scope) throws SqlException {
        final FunctionInstantiator instantiator = scope.getFunctionInstantiator();
        final SqlExecutionContext context = scope.getExecutionContext();
        final int count = metadata.getColumnCount();
        final IntList indexes = new IntList(count);
        final ObjList<BatchExpression> kernels = new ObjList<>(count);
        try {
            for (int i = 0; i < count; i++) {
                final FunctionExpression cast = casts.getQuick(i);
                if (cast != null) {
                    indexes.add(-1);
                    kernels.add(BatchExpression.compileColumn(cast, schema, base, instantiator, context));
                } else if (base.getColumnType(i) == metadata.getColumnType(i)) {
                    indexes.add(i);
                    kernels.add(null);
                } else {
                    indexes.add(-1);
                    kernels.add(BatchExpression.compileColumn(nullValue, schema, base, instantiator, context));
                }
            }
            return new BatchProjection(metadata, indexes, kernels, false, null);
        } catch (Throwable th) {
            Misc.freeObjList(kernels, th);
            throw th;
        }
    }
}
