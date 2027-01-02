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

import io.questdb.griffin.batch.HandedOutRows;
import io.questdb.std.IntList;
import io.questdb.std.ObjIntHashMap;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import org.jetbrains.annotations.Nullable;

/**
 * The pipelines of a described plan, each the stages that the same threads run together, and which of them wait for which:
 * a pipeline waits for those that compute what it reads. The physical nodes add themselves, from the root of the plan down.
 * <p>
 * Where the drivers of one pipeline run the stages of others over their batches, see {@link HandedOutRows}, these
 * pipelines run as one, which waits for all that any of them waits for. A plan can run so as long as no pipeline waits for
 * itself then, see {@link #hasCircle()}.
 */
public final class PipelineGraph {
    // the states of a search for a circle: the pipeline is on the path, or leads to none
    private static final int DONE = 2;
    private static final int ENTERED = 1;
    private static final int UNSEEN = 0;
    // by pipeline: its last wait, or -1
    private final IntList lastWaits = new IntList();
    // by pipeline: the next one of those that run as one, in a ring
    private final IntList partners = new IntList();
    // by wait: the one before it of the same pipeline, or -1
    private final IntList previousWaits = new IntList();
    private final IntList states = new IntList();
    // by wait: the pipeline that it waits for, or -1 for the read of one that runs with it
    private final IntList suppliers = new IntList();
    private @Nullable ObjList<RuntimeFilterSpec> rfConsumerSpecs;
    private @Nullable ObjObjHashMap<RuntimeFilterSpec, IntList> rfConsumers;
    private @Nullable ObjIntHashMap<RuntimeFilterSpec> rfProducers;
    private boolean isOptional;

    private void enter(int pipeline, int state) {
        int partner = pipeline;
        do {
            states.setQuick(partner, state);
            partner = partners.getQuick(partner);
        } while (partner != pipeline);
    }

    /**
     * Whether {@code pipeline}, which the search has not seen, leads back to itself or to one on the path.
     */
    private boolean isInCircle(int pipeline) {
        enter(pipeline, ENTERED);
        int partner = pipeline;
        do {
            for (int wait = lastWaits.getQuick(partner); wait >= 0; wait = previousWaits.getQuick(wait)) {
                final int supplier = suppliers.getQuick(wait);
                if (supplier >= 0) {
                    final int state = states.getQuick(supplier);
                    if (state == ENTERED || state == UNSEEN && isInCircle(supplier)) {
                        return true;
                    }
                }
            }
            partner = partners.getQuick(partner);
        } while (partner != pipeline);
        enter(pipeline, DONE);
        return false;
    }

    private void swapPartners(int pipeline, int other) {
        final int partner = partners.getQuick(pipeline);
        partners.setQuick(pipeline, partners.getQuick(other));
        partners.setQuick(other, partner);
    }

    /**
     * Adds a pipeline, and returns its number.
     */
    public int add() {
        final int pipeline = lastWaits.size();
        lastWaits.add(-1);
        partners.add(pipeline);
        return pipeline;
    }

    /**
     * Adds a pipeline that computes what pipeline {@code reader} reads, and returns its number.
     */
    public int add(int reader) {
        final int pipeline = add();
        addRead(reader, pipeline);
        return pipeline;
    }

    /**
     * Adds the pipelines of {@code source}, which pipeline {@code reader} reads in some executions alone.
     */
    public void addOptional(PhysicalSource<?> source, int reader) {
        final boolean isEnclosingOptional = isOptional;
        isOptional = true;
        source.addTo(this, reader);
        isOptional = isEnclosingOptional;
    }

    /**
     * Adds the pipelines of {@code rows}, which pipeline {@code reader} reads in some executions alone.
     */
    public void addOptional(PhysicalSegmentRows rows, int reader) {
        final boolean isEnclosingOptional = isOptional;
        isOptional = true;
        rows.addTo(this, reader, false);
        isOptional = isEnclosingOptional;
    }

    /**
     * Pipeline {@code reader} waits for pipeline {@code supplier}, whose rows it reads. Returns the number of the wait.
     */
    int addRead(int reader, int supplier) {
        final int wait = suppliers.size();
        previousWaits.add(lastWaits.getQuick(reader));
        lastWaits.setQuick(reader, wait);
        suppliers.add(supplier);
        return wait;
    }

    /**
     * Adds runtime filter dependency edges from every recorded consumer pipeline to its producer build pipeline.
     * Called once after {@code root.addTo(graph, ...)} so shared-result hand-out detects any indirect wait cycle.
     */
    void finalizeRuntimeFilterEdges() {
        if (rfConsumerSpecs == null || rfConsumers == null || rfProducers == null) {
            return;
        }
        for (int i = 0, n = rfConsumerSpecs.size(); i < n; i++) {
            final RuntimeFilterSpec spec = rfConsumerSpecs.getQuick(i);
            final int producer = rfProducers.get(spec);
            if (producer < 0) {
                continue;
            }
            final IntList consumers = rfConsumers.get(spec);
            for (int j = 0, m = consumers.size(); j < m; j++) {
                final int consumer = consumers.getQuick(j);
                if (consumer != producer) {
                    addRead(consumer, producer);
                }
            }
        }
    }

    /**
     * Records that pipeline {@code consumer} consumes {@code spec}.
     */
    public void recordRuntimeFilterConsumer(RuntimeFilterSpec spec, int consumer) {
        if (rfConsumers == null) {
            rfConsumers = new ObjObjHashMap<>();
            rfConsumerSpecs = new ObjList<>();
        }
        IntList list = rfConsumers.get(spec);
        if (list == null) {
            list = new IntList(2);
            rfConsumers.put(spec, list);
            rfConsumerSpecs.add(spec);
        }
        list.add(consumer);
    }

    /**
     * Records that pipeline {@code producer} builds {@code spec}.
     */
    public void recordRuntimeFilterProducer(RuntimeFilterSpec spec, int producer) {
        if (rfProducers == null) {
            rfProducers = new ObjIntHashMap<>(8, 0.5, -1);
        }
        rfProducers.put(spec, producer);
    }

    /**
     * Whether pipelines wait for each other in a circle, so that none of them could start.
     */
    boolean hasCircle() {
        final int n = lastWaits.size();
        states.setAll(n, UNSEEN);
        for (int i = 0; i < n; i++) {
            if (states.getQuick(i) == UNSEEN && isInCircle(i)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether an execution may not read the pipelines that the plan adds now, see {@link #addOptional}.
     */
    boolean isOptional() {
        return isOptional;
    }

    private boolean arePartners(int pipeline, int other) {
        int current = pipeline;
        do {
            if (current == other) {
                return true;
            }
            current = partners.getQuick(current);
        } while (current != pipeline);
        return false;
    }

    /**
     * The drivers of pipeline {@code supplier} run the stages of pipeline {@code reader} over their batches instead of
     * wait {@code wait}, that of the read: the two run as one, until they {@link #part}.
     */
    void join(int reader, int supplier, int wait) {
        assert !arePartners(reader, supplier) : "joining two pipelines already in the same partner ring";
        suppliers.setQuick(wait, -1);
        swapPartners(reader, supplier);
    }

    /**
     * Ends the last {@link #join} that has not ended, that of the same pipelines.
     */
    void part(int reader, int supplier, int wait) {
        swapPartners(reader, supplier);
        suppliers.setQuick(wait, supplier);
    }
}
