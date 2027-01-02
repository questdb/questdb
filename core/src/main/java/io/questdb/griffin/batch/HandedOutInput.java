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

import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The input of a segment that reads {@link HandedOutRows}: its drivers claim no morsel of it. Each driver that computes the
 * rows runs the stages of the driver of the same number here over its batches, and pushes what they put out into the sink
 * of the segment. Once all rows are out, the drivers of the segment complete the sink, and read the rows that its stages
 * held back, as those of any segment do.
 * <p>
 * What the stages wait for, such as the builds of their joins, completes before the first row is computed, whichever
 * reader starts that, see {@link StagePreparation}. A failure of the stages counts only once the consumer of the segment
 * needs its rows: it may not, as behind a LIMIT that the rows before them fill.
 */
public final class HandedOutInput extends SharedInput<HandedOutRows> {
    private final ObjList<Lane> lanes = new ObjList<>();
    // see BatchTestHooks#setReaderBatchLimit
    private int batchLimit;
    // no row passes the stages
    private volatile boolean isClosed;
    // the consumer of the segment waits for the rows
    private volatile boolean isDemanded;
    // what the stages wait for is complete
    private volatile boolean isPrepared;
    // whether StagePreparation was registered on rows.getProducer()
    private boolean isStagePreparationAdded;
    private DriverSegment segment;

    /**
     * The columns at {@code columnIndexes} of {@code rows}, rows of {@code metadata}.
     */
    public HandedOutInput(HandedOutRows rows, RecordMetadata metadata, IntList columnIndexes) {
        super(rows, metadata, columnIndexes);
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        isClosed = isDemanded = false;
        isPrepared = !segment.hasPreparations();
        assert isPrepared == !isStagePreparationAdded;
        batchLimit = open.getExecutionContext().getCairoEngine().getBatchTestHooks().getReaderBatchLimit();
        super.beginOpen(open);
    }

    @Override
    public DriverSource newDriverSource(int driver) {
        final Lane lane = new Lane();
        lanes.extendAndSet(driver, lane);
        return lane;
    }

    @Override
    public long rowBound() {
        return rows.getProducer().rowBound();
    }

    /**
     * Has the drivers that compute the rows run the stages of {@code segment}, which reads this input.
     */
    void attach(DriverSegment segment) {
        this.segment = segment;
        assert !segment.keepsBatches() : "a stage keeps batches that are gone once it returns";
        for (int i = 0, n = lanes.size(); i < n; i++) {
            lanes.getQuick(i).driver = segment.getDriver(i);
        }
        ensureStagePreparation();
        rows.addReader(this);
    }

    /**
     * Registers {@link StagePreparation} on the producer segment once this segment has any preparations, including
     * preparations added after {@link #attach} by downstream nested {@link HandedOutInput} readers.
     */
    void ensureStagePreparation() {
        if (!isStagePreparationAdded && segment != null && segment.hasPreparations()) {
            isStagePreparationAdded = true;
            // behind every step of the drivers that compute the rows
            rows.getProducer().addPreparation(new StagePreparation(), Integer.MAX_VALUE - 1);
        }
    }

    /**
     * Whether the segment may have enough rows before the last one.
     */
    boolean canEndInput() {
        return batchLimit > 0 || !segment.needsInput() || segment.canEndInput();
    }

    /**
     * Ends the morsel that driver {@code driver} opened, whose batches it handed out: false when it must call again to go
     * on.
     */
    boolean endMorsel(int driver) {
        final Lane lane = lanes.getQuick(driver);
        lane.isMorselEnded = true;
        return lane.run();
    }

    /**
     * The segment whose drivers compute the rows.
     */
    DriverSegment getProducer() {
        return rows.getProducer();
    }

    boolean hasSecondInput() {
        return segment.hasSecondInput();
    }

    /**
     * Driver {@code driver} leaves the morsel that it opened, see {@link BatchOperator#leaveMorsel}. The driver that ran the
     * stages for it leaves that morsel, too, unless it has reached its end: the segment starts its own drivers later.
     */
    @Nullable Throwable leaveMorsel(int driver, @Nullable Throwable failure) {
        final BatchDriver reader = lanes.getQuick(driver).driver;
        if (reader.isInMorsel()) {
            try {
                reader.leaveHanded();
            } catch (Throwable th) {
                return Misc.foldCleanupFailure(failure, th);
            }
        }
        return failure;
    }

    /**
     * Whether the segment needs rows of morsel {@code ordinal}.
     */
    boolean needsMorsel(int ordinal) {
        return !isClosed && segment.needsInput() && segment.coordinator().needsMorsel(ordinal);
    }

    /**
     * Driver {@code driver} begins to hand out the batches of morsel {@code ordinal}.
     */
    void openMorsel(int driver, int ordinal) {
        lanes.getQuick(driver).open(ordinal);
    }

    /**
     * Runs the stages over {@code batch}, which driver {@code driver} computed: false when it must call again with the same
     * batch to go on.
     */
    boolean take(int driver, BatchView batch) {
        final Lane lane = lanes.getQuick(driver);
        if (!lane.isRunning) {
            lane.isRunning = true;
            lane.batch = batch;
        }
        if (!lane.run()) {
            return false;
        }
        if (++lane.batchCount == batchLimit && lane.driver.isInMorsel()) {
            segment.endInput(lane.driver.getOrdinal());
        }
        return true;
    }

    /**
     * Has the drivers compute the rows and run the stages over them, or waits until another reader has. Returns whether the
     * stages were ready, as they are unless there was no row to compute. It may return with saved state after registering a
     * task wait, and the next call goes on.
     */
    boolean takeRows() {
        isDemanded = true;
        if (!complete()) {
            return false;
        }
        segment.throwIfFailed();
        return isPrepared;
    }

    /**
     * The source of one driver of the segment, whose batches a driver that computes the rows hands to it, and the run of its
     * stages on that driver.
     */
    private final class Lane extends Reader {
        private @Nullable BatchView batch;
        // the batches that the stages are done with
        private int batchCount;
        // the driver whose stages the lane feeds
        private BatchDriver driver;
        private boolean isMorselEnded;
        // the stages have not done all they can with the last batch
        private boolean isRunning;

        @Override
        public boolean claimNext(int phase, int maxRows) {
            throw new UnsupportedOperationException();
        }

        @Override
        public @Nullable BatchView next() {
            if (batch == null) {
                assert isMorselEnded;
                return null;
            }
            final BatchView next = viewOf(batch);
            batch = null;
            return next;
        }

        /**
         * The drivers that compute the rows hold the windows, those of a segment that knows no reader's memory.
         */
        @Override
        public long readWindowBytes(long windowBytes) {
            return -1;
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            batch = null;
            batchCount = 0;
            isMorselEnded = isRunning = false;
            return super.release(failure);
        }

        /**
         * Records {@code failure}, which ends the morsel, and the read of the segment unless it can do without the morsel.
         * Raises it when the consumer waits for the rows: the query fails then.
         */
        private void fail(Throwable failure) {
            if (driver.failMorsel(failure)) {
                segment.endInput();
                if (isDemanded) {
                    segment.throwIfFailed();
                }
            }
        }

        private void open(int ordinal) {
            batch = null;
            isMorselEnded = isRunning = false;
            if (needsMorsel(ordinal)) {
                try {
                    driver.enterMorsel(ordinal);
                } catch (Throwable th) {
                    fail(th);
                }
            }
        }

        /**
         * Runs the stages, to their next output at most, over what the lane has: true once they are done with it.
         */
        private boolean run() {
            if (driver.isInMorsel()) {
                if (needsMorsel(driver.getOrdinal())) {
                    try {
                        final DriverPipeline.Step step = driver.produceHanded();
                        if (isMorselEnded ? step != DriverPipeline.Step.END : driver.getPipeline().isResumable()) {
                            return false;
                        }
                    } catch (QueryPendingException e) {
                        throw e;
                    } catch (Throwable th) {
                        fail(th);
                    }
                } else {
                    driver.leaveHanded();
                }
            }
            isRunning = false;
            return true;
        }
    }

    /**
     * What the stages of the segment wait for, as part of what the drivers that compute the rows wait for.
     */
    private final class StagePreparation implements SegmentPreparation {
        @Override
        public boolean canOverlap() {
            return segment.canOverlapPreparations();
        }

        @Override
        public void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
            segment.collectStageUnbuiltProducedFilters(out);
        }

        @Override
        public int getBusyDriverCount() {
            return segment.getBusyDriverCount();
        }

        @Override
        public boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
            return segment.hasStageUnreadyRuntimeFilter(candidates);
        }

        /**
         * The rows reach the other readers whether or not they pass the stages of this one.
         */
        @Override
        public boolean isPassable() {
            return true;
        }

        @Override
        public boolean prepare(Host host) {
            try {
                isClosed = !needsMorsel(0) || !segment.prepareStages();
            } catch (QueryPendingException e) {
                throw e;
            } catch (Throwable th) {
                isClosed = true;
                segment.failDriver(segment.getGeneration(), th);
                if (isDemanded) {
                    throw th;
                }
            }
            isPrepared = true;
            return rows.needsMorsel(0);
        }

        @Override
        public void stop() {
            segment.stopPreparations();
        }
    }
}
