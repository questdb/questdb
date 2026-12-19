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

import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.codegen.PushdownFilterConditionBuilder;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.ParquetPushdown;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The description of the scan of a table function whose rows come in page frames, {@link BatchScanProvider}: the
 * function source of the plan, the columns the scan reads and the filter whose conditions let it skip frames. Each
 * execution builds the scan over a factory of its own, which it creates from the call as a generation of the plan
 * creates it, see {@link FunctionSourceDescriptor}, and the conditions over functions of its own; the scan of the plan's
 * first execution builds over the factory the planner created.
 */
final class ProviderScanDescriptor extends TableScanDescriptor {
    private final RecordMetadata metadata;
    private final FunctionSourcePlan plan;
    // the predicate of the filter over the scan whose conditions let it skip the frames that statistics prove hold no
    // row, or null
    private final @Nullable BoundExpression pruning;
    // the factory the planner created, which the first build takes, or null
    private @Nullable RecordCursorFactory firstFactory;

    /**
     * The scan of the {@code metadata} columns of the rows of {@code plan}, which skips the frames that statistics prove
     * hold no row that {@code pruning}, the predicate of the drivers' filter, keeps, unless it is null, in the read path
     * {@code readPaths} chooses for the frames of a function. Takes {@code firstFactory}, a factory of the call that
     * serves page frames, which the first build builds over.
     */
    ProviderScanDescriptor(ReadPathPolicy readPaths, FunctionSourcePlan plan, RecordMetadata metadata, @Nullable BoundExpression pruning,
                           RecordCursorFactory firstFactory) {
        super(readPaths.ofFunctionScan());
        this.plan = plan;
        this.metadata = metadata;
        this.pruning = pruning;
        this.firstFactory = firstFactory;
    }

    @Override
    public void close() {
        firstFactory = Misc.free(firstFactory);
    }

    @Override
    public RecordMetadata getMetadata() {
        return metadata;
    }

    /**
     * The scan over a factory of the call that serves page frames, which the scan owns on success or failure.
     */
    @Override
    TableScan buildScan(ExecutionScope scope) throws SqlException {
        final FunctionInstantiator instantiator = scope.getFunctionInstantiator();
        final SqlExecutionContext context = scope.getExecutionContext();
        RecordCursorFactory factory = firstFactory;
        firstFactory = null;
        if (factory == null) {
            factory = instantiator.takeSourceFactory(plan, context);
        }
        final ParquetPushdown pushdown = plan.getPushdown();
        final ObjList<PushdownFilterCondition> conditions;
        try {
            conditions = pruning != null && pushdown.isPushed()
                    ? PushdownFilterConditionBuilder.build(pushdown, plan.getOutput(), metadata, null, metadata, instantiator, context)
                    : null;
        } catch (Throwable th) {
            Misc.free(factory, th);
            throw th;
        }
        return ((BatchScanProvider) factory).newScan(metadata, conditions);
    }

    @Override
    public boolean isIndexed() {
        return false;
    }

    @Override
    public boolean isRowBackward() {
        return false;
    }

    @Override
    public boolean isUpdate() {
        return false;
    }

    @Override
    public boolean supportsFilteredRewind() {
        return false;
    }
}
