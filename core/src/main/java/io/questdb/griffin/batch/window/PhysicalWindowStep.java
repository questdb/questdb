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

import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.SegmentSpec;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.griffin.batch.scan.LateReadRows;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The description of a step of a window as a stage of a pipeline or of a driver: a {@link WindowStream} over rows in the
 * order of the window, or a {@link BlockingWindow}.
 */
public final class PhysicalWindowStep extends PhysicalOperator<BatchOperator> {
    // whether consecutive morsels share one continuous window stream rather than resetting per morsel
    private final boolean isAcrossMorsels;
    // whether the drivers of a segment run the window together, which passes their rows on
    private final boolean isShared;
    private final @Nullable Handle<DriverSegment> segment;
    private final WindowStep step;
    private final Handle<StreamedWindow> window = new Handle<>("streamed window");

    /**
     * {@code segment}: the segment that delivers the input of the step, or null for a step that no segment feeds.
     */
    public PhysicalWindowStep(WindowStep step, @Nullable Handle<DriverSegment> segment) {
        this(step, segment, false, false);
    }

    private PhysicalWindowStep(WindowStep step, @Nullable Handle<DriverSegment> segment, boolean isShared, boolean isAcrossMorsels) {
        super(step.isStreamed() ? WindowStream.TRAITS : BatchTraits.BLOCKING);
        this.step = step;
        this.segment = segment;
        this.isShared = isShared;
        this.isAcrossMorsels = isAcrossMorsels;
        if (!step.isTextLimit()) {
            joinNext();
        }
    }

    /**
     * {@code step}, which passes its rows on, as a stage of each driver of a segment: shared across {@code isShared}
     * drivers taking turns on consecutive morsels, or unshared on a single-driver segment.
     */
    public static PhysicalWindowStep inDrivers(WindowStep step, boolean isShared) {
        assert step.isStreamed();
        return new PhysicalWindowStep(step, null, isShared, true);
    }

    @Override
    protected BatchOperator build(ExecutionScope scope, int driver) throws SqlException {
        if (isShared && scope.getDriverCount() > 1) {
            return new WindowStream(scope.get(window), true, true, scope.getDriverMemory());
        }
        NativeWindowSpec lowering = step.build(scope);
        StreamedWindow streamed = null;
        StoredWindow stored = null;
        try {
            if (step.isStreamed()) {
                streamed = new StreamedWindow(step, lowering, scope.getDriverMemory());
                lowering = null;
                return new WindowStream(streamed, false, isAcrossMorsels, isShared, scope.getDriverMemory());
            }
            final LateReadRows late = step.buildLateReadRows(scope, segment != null ? scope.get(segment) : null);
            stored = new StoredWindow(step, lowering, late, 1, scope.getMemory());
            lowering = null;
            return new BlockingWindow(step, stored);
        } catch (Throwable th) {
            Misc.free(stored, th);
            Misc.free(streamed, th);
            Misc.free(lowering, th);
            throw th;
        }
    }

    @Override
    public void buildShared(ExecutionScope scope, SegmentSpec segment, int stage) throws SqlException {
        if (isShared && scope.getDriverCount() > 1) {
            NativeWindowSpec lowering = step.build(scope);
            StreamedWindow shared = null;
            try {
                shared = new StreamedWindow(step, lowering, scope.getMemory());
                lowering = null;
                segment.addWindow(shared);
                scope.put(window, shared);
            } catch (Throwable th) {
                Misc.free(shared, th);
                Misc.free(lowering, th);
                throw th;
            }
        }
    }

    /**
     * A driver whose morsel has to wait for its turn keeps the batches.
     */
    @Override
    public boolean keepsBatches() {
        return isShared;
    }
}
