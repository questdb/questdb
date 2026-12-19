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

import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * How the drivers of one execution of a {@link DriverSegment} hand their output to its consumer, which the segment
 * chooses as the execution opens, from the plan's {@link BatchDelivery}, whether its operators deliver locally and its
 * driver count: an {@link OrderedGather} restores serial order, a {@link ReadyGather} hands batches over as they
 * arrive, a {@link DirectHandoff} passes the one driver's batches straight to the consumer, and {@link LocalSinks} take
 * the rows of drivers that keep their consumer's state. A producer admits each unit of its morsel through the
 * delivery before it produces it, has the delivery run its pipeline, publishes the batches, and completes or fails
 * the morsel; the consumer takes the batches. The delivery also sizes the morsels and decode windows of the drivers.
 */
interface SegmentDelivery {
    /**
     * The delivery took the lease, and its producer goes on.
     */
    int PUBLISH_ACCEPTED = 0;
    /**
     * The delivery took the lease of its head morsel, which the consumer can take at once.
     */
    int PUBLISH_ACCEPTED_HEAD = 1;
    /**
     * The delivery has no room for the lease yet: it parked the producer, which offers the lease again once woken.
     */
    int PUBLISH_DEFERRED = 2;
    /**
     * The delivery took the lease and parked its producer, which the consumer wakes once it returns the lease, see
     * {@link BatchDriver#parkPublished()}.
     */
    int PUBLISH_PARKED = 3;
    /**
     * The consumer stopped: the producer takes the lease back and ends.
     */
    int PUBLISH_STOPPED = 4;

    /**
     * Admits the claimed morsel {@code ordinal} of {@code driver}, of {@code rows} rows that the driver produces without
     * decode windows, before it produces them; false when the delivery parked the driver, which keeps its morsel.
     */
    boolean admitMorsel(int ordinal, BatchDriver driver, int rows);

    /**
     * Reserves the decompressed pages that the next unit of morsel {@code ordinal} holds, a decode window or the frames
     * of its frame lookups, {@code wanted} bytes for {@code driver} in all, in the budget of the query, see
     * {@link QueryBudget#reserveDecodePages}: pages the driver measures only as it decodes them, not
     * {@code isMeasured}, only the head or a sole driver may take. With {@code isWaiting}, a driver that may not parks
     * until the query releases capacity.
     */
    boolean admitPages(int ordinal, BatchDriver driver, long wanted, boolean isMeasured, boolean isWaiting);

    /**
     * Admits the next decode window of morsel {@code ordinal}, of {@code windowRows} rows that {@code source} decodes,
     * before it decodes it, and may shorten it; false when the delivery parked the driver, which keeps its morsel.
     */
    boolean admitWindow(int ordinal, BatchDriver driver, DriverSource source, int windowRows);

    /**
     * The morsels the drivers may claim past the oldest one the consumer has not consumed, see
     * {@link MorselScheduler#reset}.
     */
    int claimWindow();

    /**
     * Completes morsel {@code ordinal} after its producer ended it, and returns whether the consumer can take more now.
     */
    boolean complete(int ordinal);

    /**
     * The morsels the consumer has consumed, which lets the drivers claim past the claim window.
     */
    int consumed();

    /**
     * The decoded storage a window of a Parquet frame may take in this execution.
     */
    long decodeWindowBytes();

    /**
     * Records the failure of morsel {@code ordinal}, which the consumer raises when it reaches the morsel.
     */
    void fail(int ordinal, Throwable failure);

    /**
     * The drivers the delivery counts as writers of batches for the consumer, each with one more batch the consumer
     * reads, see {@link QueryBudget.Kind#BATCH_WRITERS}.
     */
    int getBatchWriterCount();

    /**
     * The error contract of the delivery: the first failure of a driver to arrive fails the execution at once, rather
     * than the failure of the earliest failing morsel, see {@link BatchDelivery#isArrivalFailure}.
     */
    boolean isArrivalFailure();

    /**
     * Whether the last {@link #take} found the output ended: every morsel delivered.
     */
    boolean isEnded();

    /**
     * Whether a consumer with a task wait returns with saved state after each driver step it helps, see
     * {@link SegmentSpec#yieldEachStep()}.
     */
    default boolean isYieldingEachStep() {
        return false;
    }

    /**
     * Whether {@code driver}, the driver of morsel {@code ordinal}, which kept the decompressed pages it holds reserved
     * for the frames of its frame lookups since its last morsel, {@code decoded} bytes of them decoded still, may read
     * them in this one, see {@link QueryBudget#keepDecodePages}.
     */
    boolean keepPages(int ordinal, BatchDriver driver, long decoded);

    /**
     * The most rows of a morsel a driver claims.
     */
    int morselRowLimit();

    /**
     * Runs the pipeline of {@code driver} to its next output: into a lease the driver then publishes, see
     * {@link BatchDriver#produceLease()}, or into local sinks.
     */
    default DriverPipeline.Step produce(BatchDriver driver) {
        return driver.produceLease();
    }

    /**
     * Publishes {@code lease}, a batch of the morsel of its owner, and returns one of the {@code PUBLISH_} outcomes.
     */
    int publish(BatchLease lease);

    void readEvidence(ExchangeEvidence sink);

    /**
     * Lets go of what the delivery still holds after the drivers of its execution stopped.
     */
    @Nullable Throwable release(@Nullable Throwable failure);

    /**
     * Refuses the output of the drivers that still run and lets go of the batches it holds.
     */
    void stop();

    /**
     * Returns to its producer the lease the previous call took, adding the producers to wake to {@code wakeups}, and
     * takes the next batch for the consumer, or null when none is ready, see {@link #isEnded()}.
     */
    @Nullable BatchLease take(ObjList<BatchDriver> wakeups);

    /**
     * A delivery without a head: the consumer takes the batches as they arrive, or the drivers keep them, so no morsel
     * must progress before others. Its morsels and windows take no admission, and its drivers reserve decompressed
     * pages in the account of the query: the one driver of an execution always may, and one of several while no other
     * driver of the query holds pages.
     */
    abstract class Headless implements SegmentDelivery {
        protected final boolean isArrivalFailure;
        protected final MorselScheduler scheduler;
        protected int driverCount;
        protected @Nullable MemoryTracker tracker;

        protected Headless(MorselScheduler scheduler, boolean isArrivalFailure) {
            this.scheduler = scheduler;
            this.isArrivalFailure = isArrivalFailure;
        }

        @Override
        public boolean admitMorsel(int ordinal, BatchDriver driver, int rows) {
            return true;
        }

        @Override
        public boolean admitPages(int ordinal, BatchDriver driver, long wanted, boolean isMeasured, boolean isWaiting) {
            assert tracker != null;
            if (isWaiting) {
                driver.preparePageWait(wanted, isMeasured);
            }
            return tracker.getBudget().reserveDecodePages(
                    driver.getPageAccount(),
                    wanted,
                    driverCount == 1,
                    true,
                    isMeasured,
                    isWaiting ? driver : null
            );
        }

        @Override
        public boolean admitWindow(int ordinal, BatchDriver driver, DriverSource source, int windowRows) {
            return true;
        }

        @Override
        public int claimWindow() {
            return Integer.MAX_VALUE;
        }

        @Override
        public boolean complete(int ordinal) {
            return false;
        }

        @Override
        public int consumed() {
            return 0;
        }

        /**
         * The decoded storage a window of a Parquet frame may take for each of {@code driverCount} readers whose consumer
         * reads their batches as they come, under the limit of {@code tracker}: a share of the query's memory limit.
         */
        static long decodeWindowBytes(@Nullable MemoryTracker tracker, int driverCount) {
            final long limit = tracker != null ? tracker.getEffectiveLimit() : 0;
            return limit > 0 ? Math.min(OrderedGather.DEFAULT_SLOT_BYTE_LIMIT, limit / 4 / driverCount) : OrderedGather.DEFAULT_SLOT_BYTE_LIMIT;
        }

        /**
         * A share of the query's memory limit for each driver, which consumes its own batches.
         */
        @Override
        public long decodeWindowBytes() {
            return decodeWindowBytes(tracker, driverCount);
        }

        @Override
        public void fail(int ordinal, Throwable failure) {
        }

        @Override
        public int getBatchWriterCount() {
            return driverCount + 1;
        }

        @Override
        public boolean isArrivalFailure() {
            return isArrivalFailure;
        }

        @Override
        public boolean isEnded() {
            return scheduler.isComplete();
        }

        @Override
        public boolean keepPages(int ordinal, BatchDriver driver, long decoded) {
            assert tracker != null;
            return tracker.getBudget().keepDecodePages(driver.getPageAccount(), decoded, driverCount == 1, true);
        }

        @Override
        public int morselRowLimit() {
            return TableScan.MORSEL_ROW_LIMIT;
        }

        @Override
        public void readEvidence(ExchangeEvidence sink) {
        }

        /**
         * Starts the delivery of an execution of {@code driverCount} drivers whose query accounts its memory in
         * {@code tracker}, or none.
         */
        void open(@Nullable MemoryTracker tracker, int driverCount) {
            this.tracker = tracker;
            this.driverCount = driverCount;
        }
    }
}
