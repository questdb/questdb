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

package io.questdb.griffin.batch.scan;

import io.questdb.cairo.CairoException;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.PhysicalFunctionSource;
import io.questdb.griffin.batch.join.ScanRuntimeFilter;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.codegen.PushdownFilterConditionBuilder;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.ParquetPushdown;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The physical node of the scan of a table function whose rows come in page frames, {@link BatchScanProvider}: the
 * function source of the plan, the columns the scan reads and whether its pushed filter conditions prune frames. Each
 * execution builds the scan over a factory of its own, which it creates from the call as a generation of the plan
 * creates it, see {@link PhysicalFunctionSource}, and the conditions over functions of its own.
 */
public final class PhysicalProviderScan extends PhysicalTableScan {
    private final boolean hasPruning;
    private final boolean isParquetRead;
    private final RecordMetadata metadata;
    private final FunctionSourcePlan plan;

    /**
     * The scan of the {@code metadata} columns of the rows of {@code plan}, which skips the frames that statistics prove
     * hold no row matching the drivers' filter when {@code hasPruning} is true, in the read path {@code readPaths}
     * chooses for the function provider.
     */
    public PhysicalProviderScan(
            ReadPathPolicy readPaths,
            FunctionSourcePlan plan,
            RecordMetadata metadata,
            boolean hasPruning,
            boolean isExplicitIoSupported,
            boolean isParquetRead
    ) {
        super(readPaths.ofFunctionScan(
                isExplicitIoSupported,
                plan.getBindingAlias(),
                plan.getQbName(),
                plan.getBindingAlias() != null ? plan.getBindingAlias() : "function scan"
        ));
        this.plan = plan;
        this.metadata = metadata;
        this.hasPruning = hasPruning;
        this.isParquetRead = isParquetRead;
    }

    @Override
    public RecordMetadata getMetadata() {
        return metadata;
    }

    @Override
    @Nullable CharSequence getScanName() {
        return plan.getBindingAlias() != null ? plan.getBindingAlias() : "function scan";
    }

    /**
     * The scan over a factory of the call that serves page frames, which the scan owns on success or failure: the one
     * the sources keep for the plan's first execution, see {@link io.questdb.griffin.TableFunctionSources#peekSourceFactory},
     * or a new one.
     */
    @Override
    MorselScan buildScan(ExecutionScope scope) throws SqlException {
        final FunctionInstantiator instantiator = scope.getFunctionInstantiator();
        final SqlExecutionContext context = scope.getExecutionContext();
        final RecordCursorFactory factory = instantiator.takeSourceFactory(plan, context);
        final ParquetPushdown pushdown = plan.getPushdown();
        final ObjList<PushdownFilterCondition> conditions;
        try {
            conditions = hasPruning && pushdown.isPushed()
                    ? PushdownFilterConditionBuilder.build(pushdown, plan.getOutput(), metadata, null, metadata, instantiator, context)
                    : null;
        } catch (Throwable th) {
            Misc.free(factory, th);
            throw th;
        }
        final BatchScanProvider provider = (BatchScanProvider) factory;
        final ReadPathPolicy.ReadPath readPath = getReadPath();
        final MorselScan scan;
        try {
            if (readPath.isExplicit()) {
                scan = provider.newExplicitScan(readPath, context.getCairoEngine().getConfiguration(), metadata, conditions);
            } else {
                readPath.onBuild(ReadPathPolicy.Path.MAPPED);
                scan = provider.newScan(metadata, conditions);
            }
        } catch (Throwable th) {
            Throwable failure = Misc.freeObjListBestEffort(th, conditions);
            failure = Misc.freeBestEffort(failure, factory);
            if (failure == th) {
                throw th;
            }
            CairoException.rethrowCleanupFailure(failure);
            throw th;
        }
        if (scan instanceof AbstractTableScan abstractScan) {
            abstractScan.setDictColumns(getDictColumns());
            abstractScan.setAuxOnlyColumns(getAuxOnlyColumns());
        }
        if (hasRuntimeFilters()) {
            try {
                scan.setRuntimeFilters(ScanRuntimeFilter.instantiateAll(getRuntimeFilters(), scope, this));
            } catch (Throwable th) {
                Misc.free(scan, th);
                throw th;
            }
        }
        return scan;
    }

    @Override
    public boolean isIndexed() {
        return false;
    }

    @Override
    public boolean isParquetRead() {
        return isParquetRead;
    }

    @Override
    public boolean isRowBackward() {
        return false;
    }

    @Override
    public boolean isUpdate() {
        return false;
    }
}
