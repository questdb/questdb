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


package io.questdb.griffin.batch.agg;

import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The description of a {@link HashGroupBy}, or of the {@link RowCount} that takes its place where the groups tell no more
 * than the number of the rows. Owns that of its groups.
 */
public final class PhysicalHashGroupBy extends PhysicalOperator<BatchOperator> {
    private final int countColumnCount;
    private final PhysicalHashGroups groups;
    private final boolean isKeepingTexts;
    private final @Nullable Handle<DriverSegment> segment;

    /**
     * {@code segment}: the segment below, whose drivers find {@code groups}, or null where the operator does. Takes
     * {@code groups}.
     */
    public PhysicalHashGroupBy(PhysicalHashGroups groups, @Nullable Handle<DriverSegment> segment) {
        this(groups, 0, segment, false);
    }

    private PhysicalHashGroupBy(PhysicalHashGroups groups, int countColumnCount, @Nullable Handle<DriverSegment> segment, boolean isKeepingTexts) {
        super(countColumnCount > 0 || groups.getSpec().isRowCount() || groups.getSpec().isSymbolDistinctCount()
                || groups.getSpec().isTimestampEndpoints() || groups.isFusedTopN()
                || (groups.getSpec().isParquetMetadataAgg() && !isKeepingTexts)
                ? RowCount.TRAITS : BatchTraits.BLOCKING);
        this.groups = groups;
        this.countColumnCount = countColumnCount;
        this.segment = segment;
        this.isKeepingTexts = isKeepingTexts;
    }

    /**
     * Builds a single-worker {@link RowCount} over count-only {@code groups} that emits {@code columnCount} count columns.
     */
    public static PhysicalHashGroupBy ofGroupCount(PhysicalHashGroups groups, int columnCount, @Nullable Handle<DriverSegment> segment) {
        assert groups.getSpec().isCountOnly() && columnCount > 0;
        return new PhysicalHashGroupBy(groups, columnCount, segment, false);
    }

    /**
     * Builds a per-morsel {@link HashGroupBy} whose output batches own their VARCHAR texts across morsel restarts.
     */
    public static PhysicalHashGroupBy ofMorsels(PhysicalHashGroups groups) {
        return new PhysicalHashGroupBy(groups, 0, null, true);
    }

    @Override
    protected BatchOperator build(ExecutionScope scope, int driver) throws SqlException {
        final DriverSegment rows = segment != null ? scope.get(segment) : null;
        if (countColumnCount > 0) {
            return new RowCount(countColumnCount, rows, (HashGroups) groups.newInstance(scope, driver), scope.getMemory());
        }
        if (groups.getSpec().isSymbolDistinctCount()) {
            final CountDistinctSymbol count = new CountDistinctSymbol(groups.getSpec(), rows, scope.getMemory());
            scope.onBuild(groups, count.getSink());
            return count;
        }
        if (groups.getSpec().isTimestampEndpoints()) {
            final TimestampEndpoints endpoints = new TimestampEndpoints(groups.getSpec(), rows, scope.getMemory());
            scope.onBuild(groups, endpoints.getSink());
            return endpoints;
        }
        if (!groups.getSpec().isRowCount()) {
            return new HashGroupBy((HashGroups) groups.newInstance(scope, driver), rows, isKeepingTexts, scope.getMemory());
        }
        final RowCount count = new RowCount(groups.getSpec().getMetadata().getColumnCount(), rows, scope.getMemory());
        scope.onBuild(groups, count.getCounts());
        return count;
    }

    @Override
    public ExplainNode explain(ExplainNode input, int workers) {
        return explainOver(segment != null ? groups.explainInDrivers(input) : input, null, workers);
    }

    @Override
    protected void freeOwned() {
        Misc.free(groups);
    }
}
