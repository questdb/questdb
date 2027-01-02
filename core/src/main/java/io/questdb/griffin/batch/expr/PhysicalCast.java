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
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.plan.PhysicalOperator;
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
 * The description of the projection that casts the columns of rows of {@code base}, those of a branch of a set
 * operation, to the types of {@code metadata}, those of the operation. Per column it passes the input column on, writes
 * NULL from a NULL column, or computes the cast the plan selected. A SYMBOL column of a UNION takes its keys from the
 * dictionary that the branches share. A deferred projection, over a branch whose readers compute its rows, see
 * {@link BatchLazyProjection#deferOutput}, computes each cast when a reader reads it. One program computes the casts of
 * any other projection, see {@link ExecutionScope#planProgram}.
 */
public final class PhysicalCast extends PhysicalOperator<BatchOperator> {
    // the value of a column of NULL, which the projection writes as the NULL of the column's type
    private static final ConstantExpression NULL_VALUE = new ConstantExpression().ofNull(0);
    private final RecordMetadata base;
    private final boolean canFailMergeOrder;
    // per column, the cast the plan selected, or null where the column passes on or is NULL
    private final ObjList<FunctionExpression> casts;
    // null for a deferred projection
    private final @Nullable Computed computed;
    // per column, the dictionary the branches of a UNION share, null for a column without one; null when none has one
    private final @Nullable ObjList<Handle<SharedDictionaries.Common>> dictionaries;
    private final RecordMetadata metadata;
    private final int position;
    // the input the casts read, its column ids the column indexes of base
    private final OutputSchema schema;

    private PhysicalCast(ExpressionPlanData planData, BatchTraits traits, boolean canFailMergeOrder, RecordMetadata base, RecordMetadata metadata,
                         int position, OutputSchema schema, ObjList<FunctionExpression> casts,
                         @Nullable ObjList<Handle<SharedDictionaries.Common>> dictionaries, @Nullable Computed computed) {
        super(planData, traits);
        this.canFailMergeOrder = canFailMergeOrder;
        this.base = base;
        this.metadata = metadata;
        this.position = position;
        this.schema = schema;
        this.casts = casts;
        this.dictionaries = dictionaries;
        this.computed = computed;
    }

    /**
     * Selects the casts from the column types of {@code base} to those of {@code metadata}, which the planner lowers in
     * {@code scope}; an array cast fails at {@code position}. {@code dictionaries}: per column, the dictionary that gives
     * the SYMBOL column its keys, or null for another column; null when no column has one, as in a deferred projection.
     */
    public static PhysicalCast of(RecordMetadata base, RecordMetadata metadata, int position, boolean isDeferred,
                                  @Nullable ObjList<Handle<SharedDictionaries.Common>> dictionaries, ExecutionScope scope) throws SqlException {
        assert dictionaries == null || !isDeferred;
        final FunctionInstantiator instantiator = scope.getFunctionInstantiator();
        final SqlExecutionContext context = scope.getExecutionContext();
        final int count = metadata.getColumnCount();
        final OutputSchema schema = new OutputSchema();
        final ObjList<FunctionExpression> casts = new ObjList<>(count);
        for (int i = 0; i < count; i++) {
            schema.addColumnFrom(base, i, i);
            final int from = base.getColumnType(i);
            final int to = metadata.getColumnType(i);
            if (dictionaries != null && dictionaries.getQuick(i) != null) {
                // the text of the column gets its key in the dictionary, also where the column is a SYMBOL already
                assert ColumnType.isSymbol(to);
                BoundExpression text = new ColumnExpression().of(i, from, 0);
                if (ColumnType.isSymbol(from)) {
                    text = instantiator.bindCast(text, ColumnType.STRING, 0, context);
                }
                casts.add(instantiator.bindCast(text, to, 0, context));
            } else if (from == to || from == ColumnType.NULL) {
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
            return new PhysicalCast(planData, BatchLazyProjection.traits(false), true, base, metadata, position, schema, casts, null, null);
        }
        // the projection passes the columns of the same type on, and computes the others: a NULL column as a constant
        final Computed computed = new Computed(new IntList(count), new ObjList<>(), new IntList());
        for (int i = 0; i < count; i++) {
            final boolean isPassed = casts.getQuick(i) == null && base.getColumnType(i) == metadata.getColumnType(i);
            computed.inputIndexes.add(isPassed ? i : -1);
            if (!isPassed) {
                computed.expressions.add(casts.getQuick(i) != null ? casts.getQuick(i) : NULL_VALUE);
                computed.types.add(metadata.getColumnType(i));
            }
        }
        try {
            final NativeExpression program = scope.planProgram(planData, computed.expressions, computed.types, schema);
            return new PhysicalCast(planData, BatchProjection.traits(metadata, computed.inputIndexes, program.evaluation(), null),
                    program.canFailRows(), base, metadata, position, schema, casts, dictionaries, computed);
        } catch (Throwable th) {
            Misc.free(planData, th);
            throw th;
        }
    }

    @Override
    public boolean canFailMergeOrder() {
        return canFailMergeOrder;
    }

    @Override
    public boolean hasDeferredProjection(boolean hasDeferredInput) {
        return computed == null;
    }

    @Override
    protected BatchOperator build(ExecutionScope scope, int driver) throws SqlException {
        if (computed == null) {
            return deferred(scope);
        }
        final NativeExpressionState state = NativeExpression.newState(computed.expressions, computed.types, schema,
                scope.getFunctionInstantiator(), scope.getExecutionContext(), scope.getDriverMemory());
        try {
            shareDictionaries(state, scope);
        } catch (Throwable th) {
            Misc.free(state, th);
            throw th;
        }
        return new NativeProjection(computed.inputIndexes, state, traits());
    }

    /**
     * The deferred projection, which computes each cast through its function when a reader reads it.
     */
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
     * Has {@code state}, that of the computed columns, take the keys of the SYMBOL columns from the dictionaries of {@code scope}.
     */
    private void shareDictionaries(NativeExpressionState state, ExecutionScope scope) throws SqlException {
        assert computed != null;
        for (int i = 0, expression = 0, n = dictionaries != null ? dictionaries.size() : 0; i < n; i++) {
            if (dictionaries.getQuick(i) != null) {
                state.share(expression, scope.shared(dictionaries.getQuick(i), SharedDictionaries.Common::new));
            }
            if (computed.inputIndexes.getQuick(i) < 0) {
                expression++;
            }
        }
    }

    /**
     * The input column each output column passes on, -1 for a computed column, and the expressions of the computed ones, in
     * the order of the columns, with their types.
     */
    private record Computed(IntList inputIndexes, ObjList<BoundExpression> expressions, IntList types) {
    }
}
