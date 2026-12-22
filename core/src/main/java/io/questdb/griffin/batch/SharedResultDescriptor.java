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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The description of the rows of a plan that several consumers read, which each execution computes once: the pipeline
 * of their producer, its output and the copier of its rows, which every execution shares. The readers of an execution
 * share its {@link BatchMaterialize}, which the first reader the execution instantiates builds, with the producer's
 * pipeline, and the others find under the descriptor's handle, see {@link ExecutionScope#shared}; the readers own it.
 * The descriptor of each reader holds a reference on the producer's descriptor, and so does the generation that
 * describes the plan until it ends, so that a generation that fails before a reader takes the producer frees it; the
 * last reference frees it. The planners set the fields as they describe the plan; no build writes them.
 */
final class SharedResultDescriptor {
    private final Handle<BatchMaterialize> handle = new Handle<>("shared result");
    private final int id;
    private final ExplainNode producerNode;
    private BatchCopier copier;
    private boolean isDescribing;
    private RecordMetadata metadata;
    private PipelineDescriptor producer;
    private int references;

    SharedResultDescriptor(int id) {
        this.id = id;
        this.producerNode = new ExplainNode("Shared Result #" + id);
    }

    int getId() {
        return id;
    }

    RecordMetadata getMetadata() {
        return metadata;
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
     * The reader of the columns at {@code columnIndexes} of the rows, which holds a reference on the producer's
     * descriptor until it closes. EXPLAIN shows the reader where the producer stands in the plan, {@code isProducer},
     * as the shared result over the producer, and another reader as its label alone.
     */
    SourceDescriptor<BatchSource> newReader(IntList columnIndexes, boolean isProducer) {
        assert producer != null;
        final Reader reader = new Reader(columnIndexes, isProducer);
        references++;
        if (isProducer) {
            reader.show(producerNode);
        }
        return reader;
    }

    /**
     * Releases a reference on the producer's descriptor: a reader's, or the generation's as it ends; the last frees it.
     */
    @Nullable Throwable release(@Nullable Throwable failure) {
        if (references > 0 && --references == 0) {
            failure = Misc.freeBestEffort(failure, producer);
            producer = null;
        }
        return failure;
    }

    void setDescribing(boolean isDescribing) {
        this.isDescribing = isDescribing;
    }

    /**
     * Takes {@code producer}, also on failure, whose output {@code metadata} describes, with the generation's reference;
     * checks that its rows can be copied as the plan is described.
     */
    void setProducer(PipelineDescriptor producer, RecordMetadata metadata) throws SqlException {
        assert this.producer == null;
        try {
            copier = BatchCopier.forExecution(metadata);
            producerNode.output(metadata);
        } catch (Throwable th) {
            Misc.free(producer, th);
            throw th;
        }
        this.producer = producer;
        this.metadata = metadata;
        references = 1;
    }

    private final class Reader extends SourceDescriptor<BatchSource> {
        private final IntList columnIndexes;
        // the reader stands where the producer stands in the plan, under which EXPLAIN shows the producer
        private final boolean isProducer;
        private boolean isClosed;

        private Reader(IntList columnIndexes, boolean isProducer) {
            this.columnIndexes = columnIndexes;
            this.isProducer = isProducer;
        }

        @Override
        public void close() {
            if (!isClosed) {
                isClosed = true;
                CairoException.rethrowCleanupFailure(release(null));
            }
        }

        /**
         * What EXPLAIN shows of the reader: the shared result over the producer, where the producer stands in the plan,
         * otherwise the reader's label.
         */
        @Override
        ExplainNode explain() {
            return explainOver(isProducer ? producer.explain() : null, null);
        }

        @Override
        BatchSource build(ExecutionScope scope, int driver) throws SqlException {
            return scope.shared(handle, () -> new BatchMaterialize(producer.instantiate(scope), new BatchRows(copier, metadata.getColumnCount())))
                    .newReader(columnIndexes);
        }
    }
}
