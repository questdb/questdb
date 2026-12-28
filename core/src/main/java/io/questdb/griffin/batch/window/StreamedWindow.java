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

import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.SegmentSpec;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeWindow;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * A window whose calls need no later row, over rows that come in its order: the stream that the stages of the drivers of
 * a segment run together, each a {@link WindowStream}, or that of a single stage. The stream of one driver stays for the
 * next execution where it is small, see {@link ExecutionMemory}.
 */
final class StreamedWindow implements ExecutionMemory.Kept, SegmentSpec.DriverCountListener {
    // the stages, by driver
    private final ObjList<WindowStream> drivers = new ObjList<>();
    private final NativeWindowSpec lowering;
    // of the stream, or null
    private final @Nullable ExecutionMemory memory;
    private final WindowStep step;
    // what the execution measures as EXPLAIN ANALYZE runs it, or null
    private @Nullable PlanAnalysis analysis;
    // the drivers that the open execution may run, set before any of them opens
    private int driverCount = 1;
    // whether the open execution uses the stream
    private boolean isBegun;
    // see BatchTestHooks#setStreamedWindowSplit
    private boolean isSplit;
    // the stages that opened
    private int openCount;
    private long spec;
    private long stream;
    private @Nullable MemoryTracker tracker;

    /**
     * The window of {@code step}, whose calls {@code lowering} describes. {@code memory}: that of the stream, which stays
     * for the next execution then, or null. Takes {@code lowering}.
     */
    StreamedWindow(WindowStep step, NativeWindowSpec lowering, @Nullable ExecutionMemory memory) {
        this.step = step;
        this.lowering = lowering;
        this.memory = memory;
    }

    @Override
    public void close() {
        assert openCount == 0 : "a window closed before its release";
        destroy();
        if (spec != 0) {
            NativeWindow.destroySpec(spec);
            spec = 0;
        }
        Misc.free(lowering);
    }

    @Override
    public void destroy() {
        isBegun = false;
        if (stream != 0) {
            NativeWindow.destroyStream(stream);
            stream = 0;
            if (memory != null) {
                memory.remove(this);
            }
        }
    }

    @Override
    public int getMemoryTag() {
        return MemoryTag.NATIVE_CIRCULAR_BUFFER;
    }

    @Override
    public void renew() {
        // release() did it, and no list of a stream goes without the others
    }

    /**
     * Adds the stage of the next driver, and returns the driver's number.
     */
    int addDriver(WindowStream stage) {
        drivers.add(stage);
        return drivers.size() - 1;
    }

    /**
     * The stream of the open execution, which its first morsel begins, for as many drivers as the execution may run.
     */
    synchronized long begin() {
        if (!isBegun) {
            if (driverCount > 1) {
                // the one that an execution with one driver left
                destroy();
            }
            if (stream == 0) {
                stream = NativeWindow.createStream(spec, ExecutionMemory.allocator(memory, getMemoryTag(), tracker), driverCount, isSplit);
                if (memory != null) {
                    memory.add(this);
                }
            }
            isBegun = true;
        }
        return stream;
    }

    int getDriverCount() {
        return driverCount;
    }

    /**
     * Tells how many drivers may run the window in the open execution, before the first of them opens.
     */
    @Override
    public void setDriverCount(int driverCount) {
        this.driverCount = driverCount;
    }

    WindowStep getStep() {
        return step;
    }

    IntList getReadColumns() {
        return lowering.readColumns();
    }

    /**
     * Opens the window for one of its stages, which releases it, whether or not this fails.
     */
    void open(SqlExecutionContext context) throws SqlException {
        if (openCount++ == 0) {
            isSplit = context.getCairoEngine().getBatchTestHooks().isStreamedWindowSplit();
            analysis = PlanAnalysis.of(context);
            tracker = context.getMemoryTracker();
            if (spec == 0) {
                spec = lowering.create(context);
                assert NativeWindow.isStream(spec);
            }
        }
    }

    /**
     * The place of call column {@code source}, see {@link WindowStep#getSource}, in the output of the stream.
     */
    int outputOf(int source) {
        return lowering.outputOf(source);
    }

    /**
     * Ends the use of a stage that opened the window: the last one ends the execution.
     */
    void release() {
        if (--openCount == 0) {
            if (analysis != null && isBegun && driverCount > 1 && !step.isTextLimit()) {
                analysis.note(drivers.getQuick(0), NativeWindow.isStreamSplit(stream)
                        ? "computed partitions side by side" : "computed one part of its input at a time");
            }
            analysis = null;
            endUse();
            if (memory == null) {
                destroy();
            }
        }
    }

    /**
     * As {@link #begin()}, a new one for each morsel of a single stage whose morsels hold the partitions whole.
     */
    long restart() {
        assert drivers.size() == 1;
        endUse();
        return begin();
    }

    /**
     * Driver {@code driver} has the turn, or its results.
     */
    void wake(int driver) {
        drivers.getQuick(driver).wake();
    }

    /**
     * Wakes every driver waiting on this stream after an early morsel exit, failure, or cancellation.
     */
    void wakeAll() {
        for (int i = 0, n = drivers.size(); i < n; i++) {
            drivers.getQuick(i).wake();
        }
    }

    /**
     * Ends the use of the stream, which the next one goes on with if it can.
     */
    private void endUse() {
        if (isBegun) {
            isBegun = false;
            if (!NativeWindow.renewStream(stream)) {
                destroy();
            }
        }
    }
}
