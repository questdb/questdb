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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The description of a {@link BatchSort} over rows of {@code metadata}: its keys and the plan facts of its rows. Each
 * execution builds the functions of the bounds of the sort's LIMIT, the payload that computes the projection over the
 * sorted rows, and finds, under the handles of the plan, the driver segment the sort reads and the top-k candidates of
 * its drivers. Over a segment whose scan retains its rows, the sort of the execution keeps them by locator.
 */
final class SortDescriptor extends OperatorDescriptor<BatchSort> {
    private final @Nullable Handle<ObjList<BatchTopKCandidates>> candidates;
    private final CairoConfiguration configuration;
    // the sort is the first stage over the segment, whose scan's rows it keeps by locator where the scan retains them
    private final boolean isOverScanPages;
    private final boolean isPresorted;
    private final IntList keys;
    private final @Nullable LimitPlan limit;
    private final RecordMetadata metadata;
    private final @Nullable OperatorDescriptor<?> payload;
    private final @Nullable RecordMetadata payloadMetadata;
    private final @Nullable Handle<DriverSegment> segment;
    private final boolean useSourceRowId;

    /**
     * The full sort of rows of {@code metadata} by {@code keys}, see {@link BatchSort}, which reads no driver segment and
     * applies no LIMIT: the sort under a FILL of buckets that no SAMPLE BY computed, and of the right branch of a merge.
     */
    SortDescriptor(CairoConfiguration configuration, RecordMetadata metadata, IntList keys) {
        this(configuration, metadata, keys, null, false, false, null, false, null, null, null);
    }

    /**
     * {@code keys}, {@code isPresorted} and {@code useSourceRowId}: see {@link BatchSort}. {@code limit}: the LIMIT the
     * sort applies, or null. {@code segment}: the driver segment the sort's rows come from, or null; with
     * {@code isOverScanPages} the sort is the first stage over it. {@code candidates}: the top-k candidates of the
     * segment's drivers, which read the boundary of the LIMIT, or null. {@code payload}: the projection over the sorted
     * rows, whose columns {@code payloadMetadata} describes, or null. Takes the payload.
     */
    SortDescriptor(CairoConfiguration configuration, RecordMetadata metadata, IntList keys, @Nullable LimitPlan limit, boolean isPresorted,
                   boolean useSourceRowId, @Nullable Handle<DriverSegment> segment, boolean isOverScanPages,
                   @Nullable Handle<ObjList<BatchTopKCandidates>> candidates, @Nullable OperatorDescriptor<?> payload,
                   @Nullable RecordMetadata payloadMetadata) {
        super(limit != null ? BatchSort.LIMITED_TRAITS : BatchTraits.BLOCKING);
        assert (payload == null) == (payloadMetadata == null) && (candidates == null || limit != null)
                && (segment != null || !useSourceRowId && !isOverScanPages);
        this.configuration = configuration;
        this.metadata = metadata;
        this.keys = keys;
        this.limit = limit;
        this.isPresorted = isPresorted;
        this.useSourceRowId = useSourceRowId;
        this.segment = segment;
        this.isOverScanPages = isOverScanPages;
        this.candidates = candidates;
        this.payload = payload;
        this.payloadMetadata = payloadMetadata;
    }

    @Override
    public void close() {
        Misc.free(payload);
    }

    @Override
    BatchSort build(ExecutionScope scope, int driver) throws SqlException {
        final DriverSegment source = segment != null ? scope.get(segment) : null;
        BatchOperator projection = null;
        LimitBounds bounds = null;
        try {
            projection = payload != null ? payload.instantiate(scope, driver) : null;
            bounds = limit != null ? LimitDescriptor.bounds(limit, limit.getChild().getOutput(), scope.getFunctionInstantiator(), scope.getExecutionContext())
                    : null;
            return new BatchSort(configuration, metadata, keys, bounds, isPresorted, useSourceRowId, candidates != null ? scope.get(candidates) : null,
                    isOverScanPages ? source : null, projection, payloadMetadata, scope.getDriverCount());
        } catch (Throwable th) {
            Misc.free(bounds, th);
            Misc.free(projection, th);
            throw th;
        }
    }
}
