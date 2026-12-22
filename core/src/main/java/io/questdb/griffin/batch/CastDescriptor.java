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
import org.jetbrains.annotations.Nullable;

/**
 * The description of the projection that casts the columns of rows of {@code base} to the types of {@code metadata}:
 * the branch of a set operation to the operation's types, or the rows of a UNION to the SYMBOL columns it carries as
 * STRING. Per column it passes the input column on, writes NULL from a NULL column, or computes the cast the plan
 * selected. A deferred projection, over a branch whose readers compute its rows, see {@link BatchLazyProjection#deferOutput},
 * computes each cast when a reader reads it. One program computes the casts of
 * any other projection, see {@link ExecutionScope#planProgram}.
 */
final class CastDescriptor extends OperatorDescriptor<BatchOperator> {
    // the value of a column of NULL, which the projection writes as the NULL of the column's type
    private static final ConstantExpression NULL_VALUE = new ConstantExpression().ofNull(0);
    private final RecordMetadata base;
    // per column, the cast the plan selected, or null where the column passes on or is NULL
    private final ObjList<FunctionExpression> casts;
    // null for a deferred projection
    private final @Nullable Computed computed;
    private final RecordMetadata metadata;
    private final int position;
    // the input the casts read, its column ids the column indexes of base
    private final OutputSchema schema;

    private CastDescriptor(ExpressionPlanData planData, BatchTraits traits, RecordMetadata base, RecordMetadata metadata, int position,
                           OutputSchema schema, ObjList<FunctionExpression> casts, @Nullable Computed computed) {
        super(planData, traits);
        this.base = base;
        this.metadata = metadata;
        this.position = position;
        this.schema = schema;
        this.casts = casts;
        this.computed = computed;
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
            return new CastDescriptor(planData, BatchLazyProjection.traits(false), base, metadata, position, schema, casts, null);
        }
        // the projection passes the columns of the same type on, and computes the others: a NULL column as a constant
        final Computed computed = new Computed(new IntList(count), new ObjList<>(), new IntList());
        for (int i = 0; i < count; i++) {
            final boolean isPassed = base.getColumnType(i) == metadata.getColumnType(i);
            computed.inputIndexes.add(isPassed ? i : -1);
            if (!isPassed) {
                computed.expressions.add(casts.getQuick(i) != null ? casts.getQuick(i) : NULL_VALUE);
                computed.types.add(metadata.getColumnType(i));
            }
        }
        try {
            final boolean canReadAhead = scope.planProgram(planData, computed.expressions, computed.types, schema).canReadAhead();
            return new CastDescriptor(planData, BatchProjection.traits(metadata, computed.inputIndexes, canReadAhead, null), base, metadata, position,
                    schema, casts, computed);
        } catch (Throwable th) {
            Misc.free(planData, th);
            throw th;
        }
    }

    @Override
    boolean hasDeferredProjection(boolean hasDeferredInput) {
        return computed == null;
    }

    @Override
    BatchOperator build(ExecutionScope scope, int driver) throws SqlException {
        if (computed == null) {
            return deferred(scope);
        }
        return new NativeProjection(computed.inputIndexes, NativeExpression.newState(computed.expressions, computed.types, schema,
                scope.getFunctionInstantiator(), scope.getExecutionContext()), traits());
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
                    functions.add(instantiator.instantiateBatchExpression(cast, schema, base, context, null));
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

    /**
     * The input column each output column passes on, -1 for a computed column, and the expressions of the computed ones, in
     * the order of the columns, with their types.
     */
    private record Computed(IntList inputIndexes, ObjList<BoundExpression> expressions, IntList types) {
    }
}
