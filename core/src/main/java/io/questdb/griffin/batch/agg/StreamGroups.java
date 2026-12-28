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

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ExchangeEvidence;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.LateRows;
import io.questdb.griffin.batch.scan.MorselScan;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeStreamGroups;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * What the drivers of an execution share that group rows which arrive in the order of a key, each in a {@link StreamGroupBy}:
 * the buckets that go on in the morsel of another driver, see {@link NativeStreamGroups}. No later row ends the last
 * bucket, so its groups are the late rows of the drivers.
 * <p>
 * The objects of the kernel stay for the next execution where they are small, as those of {@link HashGroups} do.
 */
final class StreamGroups implements ExecutionMemory.Kept, LateRows, QuietCloseable {
    private final ObjList<AggregateCall> calls;
    // those of the kernel
    private final LongList drivers = new LongList();
    private final int entryStage;
    // the first-observation coordinator shared by drivers for ALIGN TO FIRST OBSERVATION, or null
    private final @Nullable FirstObservation first;
    // whether the specification of the kernel stays from one execution to the next
    private final boolean isSpecFixed;
    // of the grouping and the drivers in the kernel, or null
    private final @Nullable ExecutionMemory memory;
    private final GroupSpec spec;
    // the stages of the drivers, by driver
    private final ObjList<StreamGroupBy> stages = new ObjList<>();
    private long grouping;
    // see #isAlone()
    private boolean isAlone;
    // whether the last bucket went out
    private boolean isComplete;
    private boolean isLastClaimed;
    private long nativeSpec;
    private @Nullable MemoryTracker tracker;

    /**
     * {@code entryStage}: the stage of the drivers after the one that groups the rows. Takes {@code calls}, those of
     * {@code spec}. {@code memory}: that of the groups, which stay for the next execution then, or null. {@code first}:
     * the shared first-observation coordinator for ALIGN TO FIRST OBSERVATION, or null.
     */
    StreamGroups(GroupSpec spec, ObjList<AggregateCall> calls, int entryStage, @Nullable ExecutionMemory memory, @Nullable FirstObservation first) {
        this.spec = spec;
        this.calls = calls;
        this.entryStage = entryStage;
        this.memory = memory;
        this.first = first;
        this.isSpecFixed = GroupSpec.hasFixedParams(calls);
    }

    @Override
    public void close() {
        destroy();
        destroySpec();
        Misc.freeObjList(calls);
    }

    @Override
    public void destroy() {
        while (drivers.size() > 0) {
            destroyLastDriver();
        }
        if (grouping != 0) {
            NativeStreamGroups.destroy(grouping);
            grouping = 0;
            if (memory != null) {
                memory.remove(this);
            }
        }
        isComplete = false;
    }

    @Override
    public int getMemoryTag() {
        return MemoryTag.NATIVE_GROUP_BY_FUNCTION;
    }

    @Override
    public boolean hasExternalRows() {
        return false;
    }

    @Override
    public boolean isSolo() {
        return true;
    }

    @Override
    public Reader newReader(int driver) {
        return new LastBucket(stages.getQuick(driver));
    }

    @Override
    public void open(SqlExecutionContext context) throws SqlException {
        tracker = context.getMemoryTracker();
        isAlone = isLastClaimed = false;
        if (first != null) {
            first.resetForOpen();
        }
        if (nativeSpec == 0) {
            nativeSpec = spec.createNative(calls, 0, context);
        }
        if (grouping == 0) {
            grouping = NativeStreamGroups.create(nativeSpec, allocator());
            if (memory != null) {
                memory.add(this);
            }
        }
    }

    @Override
    public void readEvidence(ExchangeEvidence sink) {
        if (first != null) {
            first.readEvidence(sink);
        }
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        if (first != null) {
            first.release();
        }
        if (!(memory != null && isComplete && isSpecFixed && failure == null)) {
            // the objects may have stopped half way
            destroy();
        }
        if (!isSpecFixed) {
            destroySpec();
        }
        return failure;
    }

    @Override
    public void renew() {
        NativeStreamGroups.renew(grouping, memory.getExcessBytes());
        for (int i = drivers.size() - 1; i >= 0; i--) {
            NativeStreamGroups.renewDriver(drivers.getQuick(i), memory.getExcessBytes());
        }
        while (drivers.size() > 1 && memory.getExcessBytes() > 0) {
            destroyLastDriver();
        }
        isComplete = false;
    }

    /**
     * Seeds the shared {@link FirstObservation} from {@code scan} on the owner thread before drivers start when
     * plan-time lineage proved the scan's first timestamp is the exact first observation.
     */
    @Override
    public void seedFirstObservation(MorselScan scan) {
        if (first != null && spec.canPeekScanOrigin() && !first.isAlone() && first.isOpen()) {
            final long origin = scan.peekFirstTimestamp();
            if (origin != Numbers.LONG_NULL) {
                first.seed(origin);
            }
        }
    }

    @Override
    public void setDriverCount(int driverCount) {
        isAlone = driverCount == 1;
        if (first != null) {
            first.setDriverCount(driverCount);
        }
    }

    @Override
    public void setLeading(boolean isLeading) {
        isAlone = isLeading;
        if (!isLeading) {
            stages.getQuick(0).endLead();
        }
    }

    /**
     * Adds the stage of driver {@code driver}.
     */
    void addDriver(int driver, StreamGroupBy stage) {
        stages.extendAndSet(driver, stage);
    }

    /**
     * Tells that all groups went out.
     */
    void complete() {
        isComplete = true;
    }

    /**
     * The address of the groups in the open execution.
     */
    long getAddress() {
        return grouping;
    }

    /**
     * The morsels that the drivers ended.
     */
    long getMorselCount() {
        long count = 0;
        for (int i = 0, n = stages.size(); i < n; i++) {
            count += stages.getQuick(i).getMorselCount();
        }
        return count;
    }

    GroupSpec getSpec() {
        return spec;
    }

    /**
     * Whether a single driver reads all rows, or those that any driver read so far, so that no bucket goes on in the morsel of
     * another.
     */
    boolean isAlone() {
        return isAlone;
    }

    /**
     * Driver {@code driver} of the kernel for the open execution, which belongs to the groups. The drivers open in their
     * order.
     */
    long openDriver(int driver) {
        if (driver == drivers.size()) {
            drivers.add(NativeStreamGroups.createDriver(nativeSpec, allocator()));
        }
        return drivers.getQuick(driver);
    }

    private long allocator() {
        return ExecutionMemory.allocator(memory, getMemoryTag(), tracker);
    }

    private void destroyLastDriver() {
        final int last = drivers.size() - 1;
        NativeStreamGroups.destroyDriver(drivers.getQuick(last));
        drivers.setPos(last);
    }

    private void destroySpec() {
        if (nativeSpec != 0) {
            NativeStreamGroups.destroySpec(nativeSpec);
            nativeSpec = 0;
        }
        for (int i = 0, n = calls.size(); i < n; i++) {
            calls.getQuick(i).release();
        }
    }

    /**
     * The groups of the last bucket, a single unit, which {@code stage} returns for its driver.
     */
    private final class LastBucket implements LateRows.Reader {
        private final StreamGroupBy stage;
        private boolean hasNext;

        private LastBucket(StreamGroupBy stage) {
            this.stage = stage;
        }

        @Override
        public boolean claimNext() {
            if (isLastClaimed) {
                return false;
            }
            isLastClaimed = true;
            stage.seal(getMorselCount());
            hasNext = true;
            return true;
        }

        @Override
        public void close() {
        }

        @Override
        public int getEntryStage() {
            return entryStage;
        }

        @Override
        public boolean next(BatchView output) {
            if (!hasNext) {
                return false;
            }
            hasNext = stage.next(output);
            if (!hasNext) {
                complete();
            }
            return output.getRowCount() > 0;
        }

        @Override
        public void open(BatchOpen open) {
            hasNext = false;
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            return failure;
        }
    }
}
