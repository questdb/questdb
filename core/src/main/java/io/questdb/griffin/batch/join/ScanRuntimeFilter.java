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

package io.questdb.griffin.batch.join;

import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.plan.RuntimeFilterSpec;
import io.questdb.griffin.batch.scan.PhysicalProviderScan;
import io.questdb.griffin.batch.scan.PhysicalScan;
import io.questdb.griffin.SqlException;
import io.questdb.std.ObjList;

/**
 * Immutable plan-level attachment of one {@link RuntimeFilterSpec} to a leaf scan ({@link PhysicalScan} or
 * {@link PhysicalProviderScan}) for Levels 1-2 pruning (partition pruning, Parquet row-group / inline Bloom /
 * RLE dictionary / PageIndex pruning) and unified {@link RuntimeFilter.ConsumerStats} accounting with
 * Level 3 {@link io.questdb.griffin.batch.expr.PhysicalDynamicFilter}.
 */
public final class ScanRuntimeFilter {
    private final boolean canPrunePartitions;
    private final boolean canPruneRowGroups;
    private final boolean isWidenedCast;
    private final long narrowedMaxBound;
    private final long narrowedMinBound;
    private final RuntimeFilterSpec spec;
    private final Handle<RuntimeFilter.ConsumerStats> statsHandle;
    private final int tableColumnIndex;

    public ScanRuntimeFilter(
            RuntimeFilterSpec spec,
            Handle<RuntimeFilter.ConsumerStats> statsHandle,
            int tableColumnIndex,
            boolean canPrunePartitions,
            boolean canPruneRowGroups,
            boolean isWidenedCast,
            long narrowedMinBound,
            long narrowedMaxBound
    ) {
        this.spec = spec;
        this.statsHandle = statsHandle;
        this.tableColumnIndex = tableColumnIndex;
        this.canPrunePartitions = canPrunePartitions;
        this.canPruneRowGroups = canPruneRowGroups;
        this.isWidenedCast = isWidenedCast;
        this.narrowedMinBound = narrowedMinBound;
        this.narrowedMaxBound = narrowedMaxBound;
    }

    public static ObjList<Binding> instantiateAll(
            ObjList<ScanRuntimeFilter> descriptors,
            ExecutionScope scope,
            Object analysisStep
    ) throws SqlException {
        final int n = descriptors.size();
        final ObjList<Binding> bindings = new ObjList<>(n);
        final ExecutionMemory sharedMemory = scope.getMemory();
        final PlanAnalysis analysis = scope.getAnalysis();
        for (int i = 0; i < n; i++) {
            final ScanRuntimeFilter desc = descriptors.getQuick(i);
            final RuntimeFilter rf = scope.shared(desc.spec.getHandle(), () -> new RuntimeFilter(desc.spec, sharedMemory));
            final RuntimeFilter.ConsumerStats stats = scope.shared(
                    desc.statsHandle,
                    () -> new RuntimeFilter.ConsumerStats(desc.spec, rf)
            );
            bindings.add(new Binding(desc, rf, stats));
            if (analysis != null) {
                analysis.addRuntimeFilterConsumerStats(analysisStep, stats);
            }
        }
        return bindings;
    }

    public boolean canPrunePartitions() {
        return canPrunePartitions;
    }

    public boolean canPruneRowGroups() {
        return canPruneRowGroups;
    }

    public long getNarrowedMaxBound() {
        return narrowedMaxBound;
    }

    public long getNarrowedMinBound() {
        return narrowedMinBound;
    }

    public RuntimeFilterSpec getSpec() {
        return spec;
    }

    public int getTableColumnIndex() {
        return tableColumnIndex;
    }

    public boolean isWidenedCast() {
        return isWidenedCast;
    }

    /**
     * Per-execution resolved binding of one {@link ScanRuntimeFilter}.
     */
    public static final class Binding {
        public final ScanRuntimeFilter descriptor;
        public final RuntimeFilter filter;
        public final RuntimeFilter.ConsumerStats stats;

        public Binding(ScanRuntimeFilter descriptor, RuntimeFilter filter, RuntimeFilter.ConsumerStats stats) {
            this.descriptor = descriptor;
            this.filter = filter;
            this.stats = stats;
        }
    }
}
