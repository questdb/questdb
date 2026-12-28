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

package io.questdb.griffin.batch.window;

import io.questdb.griffin.batch.BatchDelivery;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.SegmentRows;
import io.questdb.griffin.batch.SegmentSpec;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalNode;
import io.questdb.griffin.batch.plan.PhysicalSegmentInput;
import io.questdb.griffin.batch.plan.PhysicalSegmentRows;
import io.questdb.griffin.batch.plan.PipelineGraph;
import io.questdb.griffin.batch.scan.ReadPathPolicy;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The description of an {@link AdaptiveWindowInput} for an unpartitioned, non-LIMIT streamed window step:
 * owns one upstream {@link PhysicalSegmentRows} (zero duplicate scans) and chooses at execution open time
 * between zero-overhead {@link StreamedWindow} (for small inputs, single-worker, or tight memory budgets)
 * and all-core parallel {@link StoredWindow} (for large unpartitioned scans).
 */
public final class PhysicalAdaptiveWindowInput extends PhysicalSegmentInput {
    private final CairoConfiguration configuration;
    private final WindowStep step;
    private final PhysicalSegmentRows upstream;
    private final RecordMetadata upstreamMetadata;
    private @Nullable PhysicalNode<?> shownBy;

    /**
     * Takes {@code upstream}.
     */
    public PhysicalAdaptiveWindowInput(
            CairoConfiguration configuration,
            PhysicalSegmentRows upstream,
            RecordMetadata upstreamMetadata,
            WindowStep step
    ) {
        this.configuration = configuration;
        this.upstream = upstream;
        this.upstreamMetadata = upstreamMetadata;
        this.step = step;
        joinNext();
    }

    @Override
    public void addTo(PipelineGraph graph, int reader, boolean isCollected) {
        upstream.addTo(graph, graph.add(reader), false);
    }

    @Override
    protected SegmentInput build(ExecutionScope scope, int driver) throws SqlException {
        SegmentRows upstreamRows = null;
        DriverSegment segment = null;
        StoredWindow stored = null;
        StreamedWindow streamed = null;
        ObjList<WindowStream> streams = null;
        try {
            upstreamRows = upstream.build(scope, new SegmentSpec());
            segment = new DriverSegment(configuration, upstreamRows, upstreamMetadata, BatchDelivery.LOCAL_SINKS, true);
            upstreamRows = null; // owned by `segment` from here on
            final SegmentRows rows = segment.getRows();
            final int driverCount = segment.getDriverCount();
            segment.retainPipelineOutputs();
            stored = new StoredWindow(step, step.build(scope, true), null, driverCount, scope.getMemory());
            streamed = new StreamedWindow(step, step.build(scope, false), scope.getMemory());
            streams = new ObjList<>(driverCount);
            for (int d = 0; d < driverCount; d++) {
                streams.add(new WindowStream(streamed, true, true, d == 0 ? scope.getDriverMemory() : null));
            }
            return new AdaptiveWindowInput(segment, rows, step, stored, streamed, streams);
        } catch (Throwable th) {
            Misc.freeObjListIfCloseableBestEffort(th, streams);
            Misc.free(streamed, th);
            Misc.free(stored, th);
            Misc.free(segment, th);
            Misc.free(upstreamRows, th);
            throw th;
        }
    }

    @Override
    public boolean countsRows() {
        return upstream.countsRows();
    }

    @Override
    public ExplainNode explain() {
        return explainOver(upstream.explain(), null);
    }

    @Override
    public boolean fixMorsels() {
        return upstream.getInput().fixMorsels();
    }

    @Override
    protected void freeOwned() {
        Misc.free(upstream);
    }

    @Override
    public void requireFrames(ReadPathPolicy.Reason reason) {
        upstream.getInput().requireFrames(reason);
    }

    public void shownBy(PhysicalNode<?> stage) {
        checkDescribing();
        this.shownBy = stage;
    }

    public void attachStep() {
        if (getStep() == null && shownBy != null) {
            final ExplainNode step = shownBy.getStep();
            if (step != null) {
                workFor(step);
            }
        }
    }
}
