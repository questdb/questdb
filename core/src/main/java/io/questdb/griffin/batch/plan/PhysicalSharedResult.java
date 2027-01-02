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


package io.questdb.griffin.batch.plan;

import io.questdb.griffin.batch.BatchCopier;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.HandedOutInput;
import io.questdb.griffin.batch.HandedOutRows;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.PhysicalHandOut;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.StoredInput;
import io.questdb.griffin.batch.StoredRows;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The description of the rows of a plan that several consumers read, which each execution computes once: their producer
 * and its output. The drivers that produce the rows hand each batch to all readers where every reader takes the batches as
 * they come, see {@link HandedOutRows}, which {@link #tryHandOut} finds once the plan is described; otherwise they store
 * the rows, or one driver does over a serial producer, see {@link StoredRows}. The readers of an execution share its rows,
 * which the first reader the execution instantiates builds, with the producer, and the others find under a handle, see
 * {@link ExecutionScope#shared}; the readers own them. The physical node of each reader holds a reference on the producer's
 * node, and so does the generation that describes the plan until it ends, so that a generation that fails before a
 * reader takes the producer frees it; the last reference frees it. The planners set the fields as they describe the
 * plan; no build writes them.
 */
final class PhysicalSharedResult {
    private final Handle<StoredRows> handle = new Handle<>("stored rows");
    private final int id;
    // what EXPLAIN shows where the producer stands in the plan
    private final ExplainNode label;
    // by reader: its pipeline, and the wait for the rows there, see PipelineGraph
    private final IntList readerPipelines = new IntList();
    private final IntList readerWaits = new IntList();
    private BatchCopier copier;
    // the last stage of the drivers that produce the rows, which hands them out, or null when they are stored
    private @Nullable PhysicalHandOut handOut;
    // each execution that cuts the input of the drivers into the same morsels has the same rows in them
    private boolean hasFixedRows;
    // a reader reads the rows as one stream, puts out what it makes of them, or is one that an execution may not open
    private boolean hasOtherReader;
    private boolean isDescribing;
    // a consumer reads the order of the producer's rows
    private boolean isOrdered;
    private RecordMetadata metadata;
    // that of the producer in the graph of the plan, or -1 before a reader there reads it
    private int pipeline = -1;
    private PhysicalSource<?> producer;
    private int readerCount;
    private int references;
    // the producer whose drivers put the rows out, or null for a serial one
    private @Nullable PhysicalSegment segment;

    PhysicalSharedResult(int id) {
        this.id = id;
        this.label = new ExplainNode("Shared Result #" + id);
    }

    int getId() {
        return id;
    }

    /**
     * What EXPLAIN shows of the rows over their producer.
     */
    ExplainNode getLabel() {
        return label;
    }

    RecordMetadata getMetadata() {
        return metadata;
    }

    /**
     * Whether the graph of the plan has every reader, once the plan added all its pipelines.
     */
    boolean hasAllReaders() {
        return readerPipelines.size() == readerCount;
    }

    boolean hasProducer() {
        return producer != null;
    }

    /**
     * Whether the planner describes the producer now, which reads its own rows from its plan.
     */
    boolean isDescribing() {
        return isDescribing;
    }

    /**
     * Whether the readers get the rows in an order that one of them reads.
     */
    boolean isOrdered() {
        return isOrdered;
    }

    /**
     * The reader of the columns at {@code columnIndexes} of the rows on {@code readerDrivers} drivers, which holds a
     * reference on the producer's physical node until it closes. EXPLAIN shows the reader where the producer stands in the
     * plan, {@code isProducer}, as the shared result over the producer, and another reader as its label alone.
     * {@code isStream}: the reader takes the rows in their order, as a window does, and may keep some until those before
     * them are there, or look up rows of its own for them.
     */
    PhysicalSegmentInput newReader(IntList columnIndexes, boolean isProducer, int readerDrivers, boolean isStream) {
        assert producer != null;
        hasOtherReader |= isStream;
        final Reader reader = new Reader(columnIndexes, isProducer, readerDrivers);
        readerCount++;
        references++;
        return reader;
    }

    /**
     * Releases a reference on the producer's physical node: a reader's, or the generation's as it ends; the last frees it.
     */
    @Nullable Throwable release(@Nullable Throwable failure) {
        if (references > 0 && --references == 0) {
            failure = Misc.freeBestEffort(failure, producer);
            producer = null;
            segment = null;
        }
        return failure;
    }

    void setDescribing(boolean isDescribing) {
        this.isDescribing = isDescribing;
    }

    /**
     * Takes {@code rows}, those of the producer, also on failure, with the generation's reference; checks that they can be
     * copied as the plan is described. {@code isOrderRead}: a consumer reads their order.
     */
    void setProducer(PlanRows rows, boolean isOrderRead) throws SqlException {
        assert producer == null;
        metadata = rows.metadata();
        label.output(metadata);
        try {
            copier = BatchCopier.forExecution(metadata);
        } catch (Throwable th) {
            Misc.free(rows, th);
            throw th;
        }
        if (rows instanceof DriverRows driven && !driven.isSerial()) {
            isOrdered = isOrderRead && driven.isOrdered();
            hasFixedRows = driven.hasFixedRows();
            segment = driven.collect();
            producer = segment;
        } else {
            isOrdered = isOrderRead;
            producer = rows.serial().pipeline();
        }
        references = 1;
    }

    /**
     * Tells EXPLAIN how the readers get the rows, once the plan is described.
     */
    void show() {
        label.detail("rows", (handOut != null ? "handed out to " : "stored for ") + readerCount + (readerCount == 1 ? " reader" : " readers"));
    }

    /**
     * Has the drivers that produce the rows hand them out, unless a reader cannot take them as they come, or waits for
     * another reader, which would never start: the pipelines of {@code graph} would wait for each other in a circle.
     */
    void tryHandOut(PipelineGraph graph) {
        if (segment == null || hasOtherReader || readerCount == 0) {
            return;
        }
        for (int i = 0; i < readerCount; i++) {
            graph.join(readerPipelines.getQuick(i), pipeline, readerWaits.getQuick(i));
        }
        if (graph.hasCircle()) {
            for (int i = readerCount - 1; i >= 0; i--) {
                graph.part(readerPipelines.getQuick(i), pipeline, readerWaits.getQuick(i));
            }
            return;
        }
        handOut = new PhysicalHandOut(metadata.getColumnCount());
        segment.handOut(handOut);
    }

    final class Reader extends PhysicalSegmentInput {
        private final IntList columnIndexes;
        private final int readerDrivers;
        // the reader stands where the producer stands in the plan, under which EXPLAIN shows the producer
        private final boolean isProducer;
        private boolean isClosed;

        private Reader(IntList columnIndexes, boolean isProducer, int readerDrivers) {
            this.columnIndexes = columnIndexes;
            this.isProducer = isProducer;
            this.readerDrivers = readerDrivers;
        }

        @Override
        public void addTo(PipelineGraph graph, int reader, boolean isCollected) {
            if (pipeline < 0) {
                pipeline = graph.add();
                if (segment != null) {
                    segment.addRowsTo(graph, pipeline);
                } else {
                    producer.addTo(graph, pipeline);
                }
            }
            readerPipelines.add(reader);
            readerWaits.add(graph.addRead(reader, pipeline));
            // each driver of the producer runs the stages of one of the reader
            hasOtherReader |= !isCollected || graph.isOptional() || segment == null || segment.getDrivers() != readerDrivers;
        }

        @Override
        protected SegmentInput build(ExecutionScope scope, int driver) throws SqlException {
            return handOut != null ? new HandedOutInput(handedOutRows(scope, handOut.getHandle()), metadata, columnIndexes)
                    : new StoredInput(scope.shared(handle, () -> newStoredRows(scope)), metadata, columnIndexes);
        }

        /**
         * The morsels of the reader are those of the producer, whether these store their rows in order or hand them out.
         */
        @Override
        public boolean fixMorsels() {
            return hasFixedRows && isOrdered && segment.fixMorsels();
        }

        /**
         * What EXPLAIN shows of the reader: the shared result over the producer, where the producer stands in the plan,
         * otherwise the reader's label.
         */
        @Override
        public ExplainNode explain() {
            if (!isProducer) {
                return explainOver(null, null, readerDrivers);
            }
            final ExplainNode node = producer.explain();
            return explainOver(handOut != null ? node : node.startSegment(), null, readerDrivers);
        }

        @Override
        protected void freeOwned() {
            if (!isClosed) {
                isClosed = true;
                CairoException.rethrowCleanupFailure(release(null));
            }
        }

        /**
         * The rows of the execution of {@code scope}, which its first reader builds with the segment of the drivers that
         * hand them out.
         */
        private HandedOutRows handedOutRows(ExecutionScope scope, Handle<HandedOutRows> handle) throws SqlException {
            HandedOutRows rows = scope.find(handle);
            if (rows == null) {
                final DriverSegment drivers = segment.instantiate(scope);
                try {
                    rows = scope.get(handle);
                    rows.setSegment(drivers);
                } catch (Throwable th) {
                    Misc.free(drivers, th);
                    throw th;
                }
            }
            return rows;
        }

        private StoredRows newStoredRows(ExecutionScope scope) throws SqlException {
            final BatchSource source = producer.instantiate(scope);
            try {
                final DriverSegment collected = segment != null ? (DriverSegment) source : null;
                return new StoredRows(source, collected, copier, metadata.getColumnCount(), collected != null ? collected.getDriverCount() : 1, isOrdered);
            } catch (Throwable th) {
                Misc.free(source, th);
                throw th;
            }
        }
    }
}
