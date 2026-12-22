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

import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.SetOperationKind;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The description of the {@link BatchSetFilter} of UNION, EXCEPT or INTERSECT: the layout of its tuples, whose sink
 * class the plan defines once, and the pipeline of the right input of EXCEPT and INTERSECT, which each execution builds
 * with its filter. Owns the right input's descriptor.
 */
final class SetFilterDescriptor extends OperatorDescriptor<BatchSetFilter> {
    private final int columnCount;
    private final BatchSetFilter.Layout layout;
    private final SetOperationKind operation;
    private final @Nullable PipelineDescriptor right;

    /**
     * {@code right}: the right input of EXCEPT and INTERSECT, null for UNION, whose input is both branches.
     */
    SetFilterDescriptor(BatchSetFilter.Layout layout, int columnCount, SetOperationKind operation, @Nullable PipelineDescriptor right) {
        super(BatchTraits.BLOCKING);
        this.layout = layout;
        this.columnCount = columnCount;
        this.operation = operation;
        this.right = right;
    }

    @Override
    public void close() {
        Misc.free(right);
    }

    /**
     * What EXPLAIN shows of the filter: its labels over {@code input}, then the right branch, whose tuples it reads.
     */
    @Override
    ExplainNode explain(ExplainNode input, int workers) {
        return explainOver(input, right != null ? right.explain() : null, workers);
    }

    @Override
    BatchSetFilter build(ExecutionScope scope, int driver) throws SqlException {
        final BatchPipeline input = right != null ? right.instantiate(scope) : null;
        try {
            return new BatchSetFilter(layout, columnCount, operation, input, scope.getDriverCount());
        } catch (Throwable th) {
            Misc.free(input, th);
            throw th;
        }
    }

    /**
     * The filter declares no traits of its own.
     */
}
