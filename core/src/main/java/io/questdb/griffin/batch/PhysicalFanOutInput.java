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

import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalSegmentInput;
import io.questdb.griffin.batch.plan.PhysicalSource;
import io.questdb.griffin.batch.plan.PipelineGraph;
import io.questdb.griffin.batch.scan.PhysicalScanInput;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The physical input of the batches of a serial stage that the drivers of a segment share as lanes, see
 * {@link FanOutInput}. EXPLAIN shows how the lanes take the batches where the input has a label, and the serial stage
 * alone otherwise. Owns the physical source of the stage.
 */
public final class PhysicalFanOutInput extends PhysicalSegmentInput {
    private final RecordMetadata metadata;
    private final int @Nullable [] readColumns;
    private @Nullable PhysicalSource<?> source;

    /**
     * The batches of {@code source}, rows of {@code metadata}, of which the lanes read the columns {@code readColumns},
     * or all when null. Takes {@code source}.
     */
    public PhysicalFanOutInput(PhysicalSource<?> source, RecordMetadata metadata, int @Nullable [] readColumns) {
        this.source = source;
        this.metadata = metadata;
        this.readColumns = readColumns;
    }

    @Override
    public void addTo(PipelineGraph graph, int reader, boolean isCollected) {
        source.addTo(graph, reader);
    }

    @Override
    protected SegmentInput build(ExecutionScope scope, int driver) throws SqlException {
        final BatchSource input = source.instantiate(scope);
        try {
            return new FanOutInput(input, metadata, readColumns);
        } catch (Throwable th) {
            Misc.free(input, th);
            throw th;
        }
    }

    /**
     * The serial stage, for a caller that takes it from the input.
     */
    public PhysicalSource<?> getSource() {
        return source;
    }

    /**
     * Detaches ownership of the serial stage after transferring it to an inline pipeline so closing this wrapper does
     * not double-free it.
     */
    public void detachSource() {
        checkDescribing();
        source = null;
    }

    @Override
    public ExplainNode explain() {
        return explainOver(source.explain().startSegment(), null);
    }

    @Override
    protected void freeOwned() {
        if (source != null) {
            Misc.free(source);
        }
    }

    @Override
    public @Nullable PhysicalScanInput rowIdScan() {
        return source.rowIdScan();
    }
}
