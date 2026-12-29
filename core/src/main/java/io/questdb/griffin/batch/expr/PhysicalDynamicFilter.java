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
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.griffin.batch.plan.PipelineGraph;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.plan.RuntimeFilterSpec;
import io.questdb.griffin.batch.scan.LateFilterRows;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Immutable physical node for {@link DynamicFilterOperator}.
 * <p>
 * Used both at Level 3 (stage 0 directly over a scan with {@link LateFilterRows} late materialization and optional
 * Parquet RLE dictionary filtering) and at Level 4 (above a pushdown barrier as its own {@code Dynamic Filter} plan
 * node).
 */
public final class PhysicalDynamicFilter extends PhysicalOperator<BatchOperator> {
    private final ObjList<Binding> bindings;
    private final int columnCount;
    private final @Nullable IntHashSet consumedColumns;
    private final boolean isLevel4;
    private final boolean isParquetRead;
    private final @Nullable IntHashSet lateColumns;

    public PhysicalDynamicFilter(
            int columnCount,
            ObjList<Binding> bindings,
            @Nullable IntHashSet lateColumns,
            boolean isParquetRead,
            @Nullable IntHashSet consumedColumns,
            boolean isInDriver,
            boolean isLevel4,
            @Nullable String explainLabel,
            @Nullable OutputSchema outputSchema
    ) {
        super(traitsOf(isInDriver));
        assert bindings.size() > 0;
        this.columnCount = columnCount;
        this.bindings = new ObjList<>(bindings);
        this.lateColumns = lateColumns;
        this.isParquetRead = isParquetRead;
        this.consumedColumns = consumedColumns;
        this.isLevel4 = isLevel4;
        if (isLevel4) {
            final ExplainNode node = new ExplainNode("Dynamic Filter");
            if (explainLabel != null) {
                node.predicate("filter", explainLabel);
            }
            if (outputSchema != null) {
                node.output(outputSchema);
            }
            show(node);
        }
    }

    private static BatchTraits traitsOf(boolean isInDriver) {
        final BatchTraits base = BatchTraits.subsetRows()
                .selection()
                .evaluation(BatchTraits.Evaluation.AHEAD)
                .replay(true)
                .rowBytes(Integer.BYTES)
                .demandTransparent();
        return isInDriver ? base : base.earlyEnd(true);
    }

    @Override
    public void addTo(PipelineGraph graph, int reader) {
        for (int i = 0, n = bindings.size(); i < n; i++) {
            final RuntimeFilterSpec spec = bindings.getQuick(i).spec;
            if (spec.getCondition() == io.questdb.griffin.optimiser.RuntimeFilterCatalog.Condition.ALWAYS) {
                graph.recordRuntimeFilterConsumer(spec, reader);
            }
        }
    }

    @Override
    protected DynamicFilterOperator build(ExecutionScope scope, int driver) throws SqlException {
        final int count = bindings.size();
        final ObjList<RuntimeFilter> filters = new ObjList<>(count);
        final ObjList<RuntimeFilter.ConsumerStats> statsList = new ObjList<>(count);
        final ExecutionMemory sharedMemory = scope.getMemory();
        for (int i = 0; i < count; i++) {
            final Binding binding = bindings.getQuick(i);
            final RuntimeFilter rf = scope.shared(binding.spec.getHandle(), () -> new RuntimeFilter(binding.spec, sharedMemory));
            final RuntimeFilter.ConsumerStats consumerStats = scope.shared(
                    binding.statsHandle,
                    () -> new RuntimeFilter.ConsumerStats(binding.spec, rf)
            );
            filters.add(rf);
            statsList.add(consumerStats);
        }
        final DynamicFilterOperator operator = new DynamicFilterOperator(
                columnCount,
                traits(),
                bindings,
                filters,
                statsList,
                lateColumns,
                isParquetRead,
                consumedColumns,
                isLevel4,
                scope.getDriverMemory()
        );
        final PlanAnalysis analysis = scope.getAnalysis();
        if (analysis != null && isLevel4) {
            for (int i = 0; i < count; i++) {
                analysis.addRuntimeFilterConsumerStats(this, statsList.getQuick(i));
            }
        }
        return operator;
    }

    public @Nullable IntHashSet getLateColumns() {
        return lateColumns;
    }

    public IntHashSet collectKeyColumns() {
        final IntHashSet cols = new IntHashSet(bindings.size());
        for (int i = 0, n = bindings.size(); i < n; i++) {
            final IntList keyCols = bindings.getQuick(i).keyColumns;
            for (int j = 0, m = keyCols.size(); j < m; j++) {
                cols.add(keyCols.getQuick(j));
            }
        }
        return cols;
    }

    /**
     * Immutable binding of one {@link RuntimeFilterSpec} to the probe-side column index(es) and type(s) of this
     * operator's input batch.
     */
    public static final class Binding {
        public final IntList keyColumns;
        public final IntList keyTypes;
        public final RuntimeFilterSpec spec;
        final Handle<RuntimeFilter.ConsumerStats> statsHandle;

        public Binding(
                RuntimeFilterSpec spec,
                Handle<RuntimeFilter.ConsumerStats> statsHandle,
                IntList keyColumns,
                IntList keyTypes
        ) {
            assert keyColumns.size() == spec.getKeyCount();
            assert keyTypes.size() == spec.getKeyCount();
            this.spec = spec;
            this.statsHandle = statsHandle;
            this.keyColumns = new IntList(keyColumns);
            this.keyTypes = new IntList(keyTypes);
        }
    }
}
