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

import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The delivery of drivers whose operators keep their consumer's state: each driver's pipeline hands its rows to the
 * local sink of its lane, which the consumer merges once the drivers end, so the drivers publish no batch and the
 * consumer takes none. Drivers whose operators keep all their rows, such as partial aggregates, have no sink. A
 * failure ends the execution as the plan's error contract says: at once, for a consumer whose legacy plan raises the
 * first error to arrive, or once no earlier morsel can fail, see {@link BatchDelivery#isArrivalFailure}.
 */
final class LocalSinks extends SegmentDelivery.Headless {
    private final boolean isYieldingEachStep;
    private @Nullable Sink sink;

    /**
     * With {@code isYieldingEachStep}, a consumer with a task wait that helps the drivers returns with saved state
     * after each step it helps, see {@link SegmentSpec#yieldEachStep()}.
     */
    LocalSinks(MorselScheduler scheduler, boolean isArrivalFailure, boolean isYieldingEachStep) {
        super(scheduler, isArrivalFailure);
        this.isYieldingEachStep = isYieldingEachStep;
    }

    /**
     * Takes a batch the pipeline of driver {@code driver} produced from morsel {@code ordinal}.
     */
    void accept(int driver, int ordinal, BatchView batch) {
        if (sink == null) {
            throw new IllegalStateException("terminal batch operator produced rows");
        }
        sink.accept(driver, ordinal, batch);
    }

    @Override
    public int getBatchWriterCount() {
        return 0;
    }

    @Override
    public boolean isYieldingEachStep() {
        return isYieldingEachStep;
    }

    @Override
    public DriverPipeline.Step produce(BatchDriver driver) {
        return driver.produceLocally();
    }

    /**
     * Unreachable: the pipelines of local sinks hand their rows to {@link #accept}, so no lease reaches the delivery.
     */
    @Override
    public int publish(BatchLease lease) {
        throw new UnsupportedOperationException();
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        return failure;
    }

    /**
     * Makes the lanes deliver their rows to {@code sink}, the consumer's in the execution that opened, see
     * {@link DriverSegment#deliverLocally}.
     */
    void setSink(Sink sink) {
        this.sink = sink;
    }

    @Override
    public void stop() {
    }

    @Override
    public @Nullable BatchLease take(ObjList<BatchDriver> wakeups) {
        return null;
    }

    /**
     * The sink of the lanes of a consumer, which takes the rows the driver of each lane produced.
     */
    @FunctionalInterface
    interface Sink {
        void accept(int driver, int ordinal, BatchView batch);
    }
}
