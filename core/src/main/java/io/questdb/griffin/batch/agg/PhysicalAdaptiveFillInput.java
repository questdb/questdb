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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.batch.BatchDelivery;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.SegmentRows;
import io.questdb.griffin.batch.SegmentSpec;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalSegmentInput;
import io.questdb.griffin.batch.plan.PhysicalSegmentRows;
import io.questdb.griffin.batch.plan.PipelineGraph;
import io.questdb.std.Misc;

/**
 * Physical description of an {@link AdaptiveFillInput} for an unkeyed parallel {@link FillSpec}: owns one
 * upstream {@link PhysicalSegmentRows} and chooses at open time between single-driver streaming {@link BatchFill}
 * (for small inputs) and parallel {@link RoundsInput} ({@link KeyedFill}) for larger inputs.
 */
public final class PhysicalAdaptiveFillInput extends PhysicalSegmentInput {
    private final CairoConfiguration configuration;
    private final FillSpec spec;
    private final PhysicalSegmentRows upstream;
    private final RecordMetadata upstreamMetadata;

    /**
     * Takes {@code upstream}.
     */
    public PhysicalAdaptiveFillInput(
            CairoConfiguration configuration,
            PhysicalSegmentRows upstream,
            RecordMetadata upstreamMetadata,
            FillSpec spec
    ) {
        assert !spec.isKeyed();
        this.configuration = configuration;
        this.upstream = upstream;
        this.upstreamMetadata = upstreamMetadata;
        this.spec = spec;
    }

    /**
     * Unsigned overflow-safe check for whether an unkeyed FILL span fits within the single-driver streaming bucket cap.
     */
    public static boolean isSpanWithinStreamBucketCap(long span, long minBucketStep) {
        return AdaptiveFillInput.isSpanWithinStreamBucketCap(span, minBucketStep);
    }

    @Override
    public void addTo(PipelineGraph graph, int reader, boolean isCollected) {
        upstream.addTo(graph, graph.add(reader), false);
    }

    @Override
    protected SegmentInput build(ExecutionScope scope, int driver) throws SqlException {
        SegmentRows upstreamRows = null;
        DriverSegment segment = null;
        RoundsInput parallelInput = null;
        BatchFill streamFill = null;
        try {
            upstreamRows = upstream.build(scope, new SegmentSpec());
            segment = new DriverSegment(configuration, upstreamRows, upstreamMetadata, BatchDelivery.LOCAL_SINKS, true);
            upstreamRows = null; // owned by `segment` from here on
            final SegmentRows rows = segment.getRows();
            parallelInput = new RoundsInput(segment, spec.newKernel(segment, scope), segment.getDriverCount());
            final DriverSegment ownedSegment = segment;
            segment = null; // owned by `parallelInput` from here on
            final ExecutionMemory driverMemory = scope.getDriverMemory();
            streamFill = new BatchFill(spec.newFill(scope, driverMemory), driverMemory);
            return new AdaptiveFillInput(ownedSegment, rows, parallelInput, streamFill, spec);
        } catch (Throwable th) {
            Misc.free(streamFill, th);
            Misc.free(parallelInput, th);
            Misc.free(segment, th);
            Misc.free(upstreamRows, th);
            throw th;
        }
    }

    @Override
    public ExplainNode explain() {
        return explainOver(upstream.explain(), null);
    }

    @Override
    protected void freeOwned() {
        Misc.free(upstream);
    }
}
