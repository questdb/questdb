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

import io.questdb.griffin.batch.expr.NativeExpressionLowering;
import io.questdb.griffin.batch.plan.PhysicalSource;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The description of the source of a table function whose rows come in no page frames, see
 * {@link CursorBatchSource#of}: the function source of the plan and the columns the plan reads, as the rows of the
 * source or, for a cursor call in a SELECT list, as the fields of one RECORD column. Each execution builds the source
 * over a factory of its own, which it creates from the call as a generation of the plan creates it, so the function's
 * arguments, which the source evaluates as it opens, belong to that execution alone. The source of the plan's first
 * execution builds over the factory the call was typed with, which the sources keep until then.
 */
public final class PhysicalFunctionSource extends PhysicalSource<BatchSource> {
    private final IntList columnIndexes;
    private final @Nullable BoundExpression filter;
    private final boolean isRecord;
    private final FunctionSourcePlan plan;

    /**
     * {@code isRecord}: the source delivers the rows of the call as the fields of one RECORD column. {@code filter}: a
     * predicate over the output of {@code plan}, which the source applies as it reads the rows of the call, or null.
     */
    public PhysicalFunctionSource(FunctionSourcePlan plan, IntList columnIndexes, boolean isRecord, @Nullable BoundExpression filter) throws SqlException {
        if (filter != null) {
            NativeExpressionLowering.checkBatchRoutes(filter);
        }
        this.plan = plan;
        this.columnIndexes = columnIndexes;
        this.isRecord = isRecord;
        this.filter = filter;
    }

    /**
     * The source over a factory of the call, which the source owns on success or failure: the one the sources keep for
     * the plan's first execution, see {@link io.questdb.griffin.TableFunctionSources#peekSourceFactory}, or a new one.
     */
    @Override
    protected BatchSource build(ExecutionScope scope, int driver) throws SqlException {
        final RecordCursorFactory factory = scope.getFunctionInstantiator().takeSourceFactory(plan, scope.getExecutionContext());
        Function predicate = null;
        final BatchSource source;
        try {
            if (filter == null) {
                source = CursorBatchSource.of(factory, columnIndexes);
            } else {
                predicate = scope.getFunctionInstantiator().instantiate(filter, plan.getOutput(), scope.getExecutionContext());
                source = new CursorBatchSource(factory, columnIndexes, predicate);
                predicate = null;
            }
        } catch (Throwable th) {
            Misc.free(predicate, th);
            Misc.free(factory, th);
            throw th;
        }
        if (!isRecord) {
            return source;
        }
        try {
            return new BatchRecordSource(source, factory.getMetadata());
        } catch (Throwable th) {
            Misc.free(source, th);
            throw th;
        }
    }
}
