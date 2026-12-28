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

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.RekeyedSymbols;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.cast.AbstractCastToTimestampFunction;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

/**
 * The projection of an {@link InputProjection} that computes a value row by row, see {@link BatchPredicate#isByRow}: a
 * {@link BatchLazyProjection} computes the values, one after another, and appends them to the row. A wait stops it at
 * the row and value it reached, the values the row computed before it memoized, and it resumes there. It passes on
 * batches of the rows that its consumer demands.
 */
final class PreEvaluation extends PhysicalOperator<BatchLazyProjection> {
    private final ObjList<BoundExpression> expressions = new ObjList<>();
    private final OutputSchema input;
    private final GenericRecordMetadata metadata;
    private final RecordMetadata rows;

    /**
     * Over the rows of {@code input}, which {@code rows} describes.
     */
    PreEvaluation(OutputSchema input, RecordMetadata rows) {
        // the stage drops no row
        super(BatchLazyProjection.traits(false));
        this.input = input;
        this.rows = rows;
        metadata = GenericRecordMetadata.copyOfNew(rows);
    }

    /**
     * Appends {@code column}, which the stage computes as {@code expression}.
     */
    void append(BoundExpression expression, TableColumnMetadata column) {
        expressions.add(expression);
        metadata.add(column);
    }

    /**
     * The rows the operator reads: the input columns, then the computed ones.
     */
    RecordMetadata getMetadata() {
        return metadata;
    }

    @Override
    protected BatchLazyProjection build(ExecutionScope scope, int driver) throws SqlException {
        assert expressions.size() > 0;
        final FunctionInstantiator instantiator = scope.getFunctionInstantiator();
        final SqlExecutionContext context = scope.getExecutionContext();
        final int rowColumnCount = rows.getColumnCount();
        final ObjList<Function> functions = new ObjList<>(rowColumnCount + expressions.size());
        final ObjList<MemoizerFunction> memoizers = new ObjList<>();
        final boolean isOpenWaiting = BatchOpen.canSuspend(expressions);
        final ObjList<Function> waitingFunctions = isOpenWaiting ? new ObjList<>() : null;
        try {
            final IntList inputIndexes = new IntList(rowColumnCount + expressions.size());
            for (int i = 0; i < rowColumnCount; i++) {
                functions.add(FunctionResolver.createColumn(0, i, rows));
                inputIndexes.add(i);
            }
            for (int i = 0, n = expressions.size(); i < n; i++) {
                final BoundExpression expression = expressions.getQuick(i);
                final Function function = RekeyedSymbols.wrapDynamic(
                        expression,
                        instantiator.instantiateBatchExpression(expression, input, rows, context, memoizers, waitingFunctions)
                );
                functions.add(function);
                final int type = metadata.getColumnType(rowColumnCount + i);
                final int timestampType = NativeExpressionLowering.timestampTypeOf(function.getType(), type);
                if (timestampType != type) {
                    functions.setQuick(rowColumnCount + i, new TimestampReader(function, timestampType, type));
                }
                inputIndexes.add(-1);
                // the value of a computed expression has no fields of its own
                assert function.getMetadata() == null : "pre-evaluated expression of a RECORD column";
            }
            final ObjList<BatchLazyProjection.Level> levels = new ObjList<>(1);
            levels.add(new BatchLazyProjection.Level(metadata, functions, inputIndexes, false));
            final BatchLazyProjection projection = new BatchLazyProjection(
                    levels,
                    new ObjList<>(),
                    new IntList(),
                    memoizers,
                    false,
                    isOpenWaiting,
                    waitingFunctions != null && waitingFunctions.size() > 0 ? waitingFunctions : null
            );
            projection.followDemand();
            return projection;
        } catch (Throwable th) {
            Misc.freeObjList(functions, th);
            throw th;
        }
    }

    /**
     * A time of another type, whose getter returns the units of {@code timestampType}.
     */
    private static final class TimestampReader extends AbstractCastToTimestampFunction {
        private final int timestampType;

        TimestampReader(Function time, int timestampType, int type) {
            super(time, type);
            this.timestampType = timestampType;
        }

        @Override
        public long getTimestamp(Record rec) {
            return timestampDriver.from(arg.getTimestamp(rec), timestampType);
        }
    }
}
