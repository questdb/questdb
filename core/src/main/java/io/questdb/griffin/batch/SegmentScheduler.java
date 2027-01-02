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
import io.questdb.cairo.CairoException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.FiberLocal;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Decides which of the segments that a segment waits for run, when and beside which others: the builds and copies of its
 * join steps and the input that other drivers produce, each a {@link SegmentPreparation}. The preparations run on the
 * consumer of the segment, which starts their drivers, helps them and merges what they produced, and every preparation
 * that has to wait gives way to the others. Each of those segments has a scheduler of its own for what it waits for.
 * <p>
 * The preparations come in the order in which a serial execution runs them: the builds, the last join step first, the
 * copies, and the input. One starts once each before it completed or, when drivers do its work, once a row is certain to
 * pass each before it, so an empty input never makes an execution do work that nothing reads. One that would run beside
 * an unfinished one starts only while the memory limit of the query leaves headroom for both, so the overlap never fails
 * an execution that the serial order completes.
 * <p>
 * When no row can pass a join step, or the input has none, the output holds only the rows that nothing matched of the
 * RIGHT and FULL steps after it. The scheduler then stops every preparation before the first of those steps, and the
 * drivers start with its rows. The first preparation to fail ends the execution and stops the others.
 */
public final class SegmentScheduler {
    // Active visited set for runtime-filter DAG traversals on the current fiber/carrier; cleared and restored in finally.
    private static final FiberLocal<VisitedSlot> ACTIVE_VISITED = new FiberLocal<>(VisitedSlot::new);
    // the late-row sources aligned with outerSteps, queried at open/run time so BuildSide.SMALLER skips inactive outer steps
    private final ObjList<LateRows> outerRows = new ObjList<>(0);
    // the RIGHT and FULL steps, in step order, and -1 for the late rows of another stage
    private final IntList outerSteps = new IntList(0);
    private final ObjList<RuntimeFilter> otherUnbuiltFilters = new ObjList<>(0);
    private final ObjList<Run> runs = new ObjList<>(0);
    private final ObjList<RuntimeFilter> selfUnbuiltFilters = new ObjList<>(0);
    private final ObjList<RuntimeFilter> singleFilter = new ObjList<>(1);
    private final ProgressWait wait = new ProgressWait();
    // what the execution measures as EXPLAIN ANALYZE runs it, or null
    private @Nullable PlanAnalysis analysis;
    private SqlExecutionContext context;
    // the first outer step after the last step that no row passes, by index, or -1 while rows pass every step
    private int firstOuter;
    private SegmentPreparation.Host host;
    private boolean isOpen;
    private @Nullable PlanAnalysis metrics;

    /**
     * Adds {@code preparation}, which the rows need to pass join step {@code step}, or -1 for the input, after those that
     * a serial execution runs before it.
     */
    public void add(SegmentPreparation preparation, int step) {
        add(preparation, step, step);
    }

    /**
     * As {@link #add(SegmentPreparation, int)}, for one that ends the rows at step {@code endStep}, at or before
     * {@code step}, when no row can pass.
     */
    public void add(SegmentPreparation preparation, int step, int endStep) {
        preparation.onPassable(wait.signaller());
        runs.add(new Run(preparation, step, endStep));
    }

    /**
     * Join step {@code step}, which is number {@code index} of the stages with late rows, puts out rows that nothing
     * matched, for which it needs its own preparation and those of the steps after it alone. Late rows of a stage that has
     * only rows that reach it come with step -1: no execution starts with them.
     */
    void addOuterStep(int index, int step, LateRows rows) {
        outerSteps.insert(index, step);
        outerRows.insert(index, 1, rows);
    }

    /**
     * Whether every preparation can run beside others.
     */
    public boolean canOverlap() {
        for (int i = 0, n = runs.size(); i < n; i++) {
            if (!runs.getQuick(i).preparation.canOverlap()) {
                return false;
            }
        }
        return true;
    }

    /**
     * No row passes step {@code step}, or the input has none when it is -1.
     */
    void endRows(int step) {
        firstOuter = Math.max(firstOuter, 0);
        while (firstOuter < outerSteps.size()
                && (outerSteps.getQuick(firstOuter) <= step || !outerRows.getQuick(firstOuter).hasExternalRows())) {
            firstOuter++;
        }
        CairoException.rethrowCleanupFailure(stopBefore(firstOuter < outerSteps.size() ? outerSteps.getQuick(firstOuter) : Integer.MAX_VALUE, null));
    }

    /**
     * The drivers that work for the preparations now, see {@link SegmentPreparation#getBusyDriverCount()}.
     */
    int getBusyDriverCount() {
        int count = 0;
        for (int i = 0, n = runs.size(); i < n; i++) {
            final Run run = runs.getQuick(i);
            if (run.state == Run.WAITING) {
                count += run.preparation.getBusyDriverCount();
            }
        }
        return count;
    }

    int getFirstOuter() {
        return firstOuter;
    }

    static boolean markVisited(Object node) {
        final ObjHashSet<Object> active = ACTIVE_VISITED.get().active;
        return active == null || active.add(node);
    }

    @TestOnly
    public void collectUnbuiltProducedFiltersForTesting(ObjList<RuntimeFilter> out) {
        collectUnbuiltProducedFilters(out);
    }

    @TestOnly
    public boolean hasUnreadyRuntimeFilterForTesting(ObjList<RuntimeFilter> candidates) {
        return hasUnreadyRuntimeFilter(candidates);
    }

    /**
     * Collects every unbuilt runtime filter produced by scheduled preparations, visiting each DAG node once.
     */
    void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
        final VisitedSlot slot = ACTIVE_VISITED.get();
        final ObjHashSet<Object> active = slot.active;
        if (active == null) {
            final ObjHashSet<Object> visited = slot.visited;
            visited.clear();
            slot.active = visited;
            try {
                collectUnbuiltProducedFiltersVisited(out, visited);
            } finally {
                visited.clear();
                ACTIVE_VISITED.get().active = null;
            }
            return;
        }
        collectUnbuiltProducedFiltersVisited(out, active);
    }

    boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
        final VisitedSlot slot = ACTIVE_VISITED.get();
        final ObjHashSet<Object> active = slot.active;
        if (active == null) {
            final ObjHashSet<Object> visited = slot.visited;
            visited.clear();
            slot.active = visited;
            try {
                return hasUnreadyRuntimeFilterVisited(candidates, visited);
            } finally {
                visited.clear();
                ACTIVE_VISITED.get().active = null;
            }
        }
        return hasUnreadyRuntimeFilterVisited(candidates, active);
    }

    private void collectUnbuiltProducedFiltersVisited(ObjList<RuntimeFilter> out, ObjHashSet<Object> active) {
        if (!active.add(this)) {
            return;
        }
        for (int i = 0, n = runs.size(); i < n; i++) {
            final Run run = runs.getQuick(i);
            if (run.state != Run.DONE) {
                run.preparation.collectUnbuiltProducedFilters(out);
            }
        }
    }

    private boolean hasUnreadyRuntimeFilterVisited(ObjList<RuntimeFilter> candidates, ObjHashSet<Object> active) {
        if (!active.add(this)) {
            return false;
        }
        for (int i = 0, n = runs.size(); i < n; i++) {
            final Run run = runs.getQuick(i);
            if (run.state != Run.DONE && run.preparation.hasUnreadyRuntimeFilter(candidates)) {
                return true;
            }
        }
        return false;
    }

    boolean isEmpty() {
        return runs.size() == 0;
    }

    /**
     * Whether every preparation is, see {@link SegmentPreparation#isSelfContained()}.
     */
    boolean isSelfContained() {
        for (int i = 0, n = runs.size(); i < n; i++) {
            if (!runs.getQuick(i).preparation.isSelfContained()) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether there is one preparation.
     */
    boolean isSingle() {
        return runs.size() == 1;
    }

    @Nullable SegmentPreparation getSinglePreparation() {
        return runs.size() == 1 ? runs.getQuick(0).preparation : null;
    }

    /**
     * Opens the preparations of an execution, as steps of {@code open}.
     */
    void open(BatchOpen open) throws SqlException {
        isOpen = true;
        context = open.getExecutionContext();
        analysis = PlanAnalysis.of(context);
        metrics = PlanAnalysis.metricsOf(context);
        wait.of(context);
        firstOuter = -1;
        for (int i = 0, n = runs.size(); i < n; i++) {
            open.then(runs.getQuick(i).openStep);
        }
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        if (!isOpen) {
            return failure;
        }
        isOpen = false;
        otherUnbuiltFilters.clear();
        selfUnbuiltFilters.clear();
        singleFilter.clear();
        try {
            wait.close();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        for (int i = 0, n = runs.size(); i < n; i++) {
            final Run run = runs.getQuick(i);
            failure = run.closeWait(failure);
            failure = run.preparation.release(failure);
        }
        return failure;
    }

    /**
     * Stops all active preparations so no nested preparation driver continues running after the segment stops.
     */
    void stop() {
        CairoException.rethrowCleanupFailure(stopBefore(Integer.MAX_VALUE, null));
    }

    /**
     * Completes the preparations of the execution, and returns -1 when the drivers start with the rows of the input, else
     * the outer step whose unmatched rows they start with, by index, which is the number of those steps when the output
     * has no row. It may return with saved state after registering a task wait, and the next call goes on.
     */
    int run(SegmentPreparation.Host host) {
        final boolean hasOuterWork = SideWork.isBesideOther();
        this.host = host;
        for (int i = 0, n = runs.size(); i < n; i++) {
            final Run run = runs.getQuick(i);
            if (run.state == Run.IDLE && !run.preparation.isNeeded()) {
                run.state = Run.DONE;
            }
        }
        wait.resume();
        while (true) {
            wait.observe();
            context.getCircuitBreaker().statefulThrowExceptionIfTrippedTimeThrottled();
            boolean isDone = true;
            boolean hasMadeProgress = false;
            for (int i = 0, n = runs.size(); i < n; i++) {
                final Run run = runs.getQuick(i);
                if (run.state == Run.WAITING ? !run.isWaiting() : run.state == Run.IDLE && canStart(i)) {
                    if (run.state == Run.IDLE && !isDone && metrics != null) {
                        metrics.addMetric(PlanAnalysis.Metric.OVERLAPPED_PREPARATIONS, 1);
                    }
                    hasMadeProgress = true;
                    run.resume(hasOuterWork || isAnyLeftBut(i));
                }
                isDone &= run.state == Run.DONE;
            }
            if (isDone) {
                return firstOuter;
            }
            // each preparation left waits on a wait it armed, whose wake signals the progress, or for one before it
            if (isAnyWoken()) {
                if (hasOuterWork || QueryTaskGroup.isHandOverDue(context)) {
                    wait.yieldToSink();
                }
                continue;
            }
            if (hasMadeProgress) {
                continue;
            }
            if (!isAnyWaiting()) {
                if (breakRuntimeFilterCycle()) {
                    continue;
                }
                throw CairoException.nonCritical().put("unresolved runtime filter dependency in segment scheduler");
            }
            wait.await();
        }
    }

    /**
     * Breaks a runtime filter dependency cycle among idle preparations by bypassing the unbuilt runtime filter(s)
     * blocking the first blocked preparation. Returns {@code true} if at least one filter was bypassed.
     */
    private boolean breakRuntimeFilterCycle() {
        final VisitedSlot slot = ACTIVE_VISITED.get();
        final ObjHashSet<Object> previous = slot.active;
        final ObjHashSet<Object> visited = previous != null ? new ObjHashSet<>() : slot.visited;
        visited.clear();
        slot.active = visited;
        try {
            for (int i = 0, n = runs.size(); i < n; i++) {
                final Run run = runs.getQuick(i);
                if (run.state != Run.IDLE) {
                    continue;
                }
                selfUnbuiltFilters.clear();
                visited.clear();
                visited.add(this);
                run.preparation.collectUnbuiltProducedFilters(selfUnbuiltFilters);
                otherUnbuiltFilters.clear();
                visited.clear();
                visited.add(this);
                for (int j = 0; j < n; j++) {
                    if (j != i && runs.getQuick(j).state != Run.DONE) {
                        runs.getQuick(j).preparation.collectUnbuiltProducedFilters(otherUnbuiltFilters);
                    }
                }
                if (selfUnbuiltFilters.size() > 0 && otherUnbuiltFilters.size() > 0) {
                    for (int k = otherUnbuiltFilters.size() - 1; k >= 0; k--) {
                        if (RuntimeFilter.contains(selfUnbuiltFilters, otherUnbuiltFilters.getQuick(k))) {
                            otherUnbuiltFilters.remove(k);
                        }
                    }
                }
                if (otherUnbuiltFilters.size() == 0) {
                    continue;
                }
                boolean hasBypassed = false;
                for (int k = 0, m = otherUnbuiltFilters.size(); k < m; k++) {
                    final RuntimeFilter candidate = otherUnbuiltFilters.getQuick(k);
                    if (!candidate.isUnbuilt()) {
                        continue;
                    }
                    singleFilter.clear();
                    singleFilter.add(candidate);
                    visited.clear();
                    visited.add(this);
                    if (run.preparation.hasUnreadyRuntimeFilter(singleFilter) && candidate.bypassForCycle()) {
                        hasBypassed = true;
                    }
                }
                singleFilter.clear();
                if (hasBypassed) {
                    return true;
                }
            }
            return false;
        } finally {
            singleFilter.clear();
            visited.clear();
            ACTIVE_VISITED.get().active = previous;
        }
    }

    private boolean isBlockedByRuntimeFilter(int index) {
        if (runs.size() <= 1) {
            return false;
        }
        final VisitedSlot slot = ACTIVE_VISITED.get();
        final ObjHashSet<Object> previous = slot.active;
        final ObjHashSet<Object> visited = previous != null ? new ObjHashSet<>() : slot.visited;
        visited.clear();
        slot.active = visited;
        try {
            selfUnbuiltFilters.clear();
            visited.add(this);
            runs.getQuick(index).preparation.collectUnbuiltProducedFilters(selfUnbuiltFilters);
            otherUnbuiltFilters.clear();
            visited.clear();
            visited.add(this);
            for (int j = 0, n = runs.size(); j < n; j++) {
                if (j != index && runs.getQuick(j).state != Run.DONE) {
                    runs.getQuick(j).preparation.collectUnbuiltProducedFilters(otherUnbuiltFilters);
                }
            }
            if (selfUnbuiltFilters.size() > 0 && otherUnbuiltFilters.size() > 0) {
                // Two sibling preparations may share one SharedRows producer that both builds and consumes
                // the same runtime filter internally; never block a preparation on a filter it can build itself.
                for (int i = otherUnbuiltFilters.size() - 1; i >= 0; i--) {
                    if (RuntimeFilter.contains(selfUnbuiltFilters, otherUnbuiltFilters.getQuick(i))) {
                        otherUnbuiltFilters.remove(i);
                    }
                }
            }
            if (otherUnbuiltFilters.size() == 0) {
                return false;
            }
            visited.clear();
            visited.add(this);
            return runs.getQuick(index).preparation.hasUnreadyRuntimeFilter(otherUnbuiltFilters);
        } finally {
            visited.clear();
            ACTIVE_VISITED.get().active = previous;
        }
    }

    private static final class VisitedSlot {
        final ObjHashSet<Object> visited = new ObjHashSet<>();
        @Nullable ObjHashSet<Object> active;
    }

    private boolean canStart(int index) {
        if (isBlockedByRuntimeFilter(index)) {
            return false;
        }
        final SegmentPreparation prep = runs.getQuick(index).preparation;
        final boolean canOverlap = prep.canOverlap();
        boolean isOverlapping = false;
        for (int i = 0; i < index; i++) {
            final Run earlier = runs.getQuick(i);
            if (earlier.state != Run.DONE) {
                if (earlier.state == Run.IDLE && isBlockedByRuntimeFilter(i)) {
                    // Earlier preparation waits for a runtime filter that a later preparation may produce.
                    continue;
                }
                if (!canOverlap || !earlier.preparation.isPassable()) {
                    return false;
                }
                isOverlapping = true;
            }
        }
        return !isOverlapping || hasHeadroom(index);
    }

    /**
     * Whether the memory limit leaves room for what preparation {@code index} and every unfinished one before it take.
     */
    private boolean hasHeadroom(int index) {
        final MemoryTracker tracker = context.getMemoryTracker();
        final long limit = tracker != null ? tracker.getEffectiveLimit() : 0;
        if (limit <= 0) {
            return true;
        }
        final long available = tracker.getAvailableBytes();
        if (available < 0) {
            return false;
        }
        long required = 0;
        for (int i = 0; i <= index; i++) {
            final Run run = runs.getQuick(i);
            if (run.state != Run.DONE) {
                final long bytes = run.preparation.estimateBytes(limit);
                if (bytes < 0 || bytes > available - required) {
                    return false;
                }
                required += bytes;
            }
        }
        return true;
    }

    private boolean isAnyLeftBut(int index) {
        for (int i = 0, n = runs.size(); i < n; i++) {
            if (i != index && runs.getQuick(i).state != Run.DONE) {
                return true;
            }
        }
        return false;
    }

    private boolean isAnyWaiting() {
        for (int i = 0, n = runs.size(); i < n; i++) {
            if (runs.getQuick(i).state == Run.WAITING) {
                return true;
            }
        }
        return false;
    }

    private boolean isAnyWoken() {
        for (int i = 0, n = runs.size(); i < n; i++) {
            final Run run = runs.getQuick(i);
            if (run.state == Run.WAITING && !run.isWaiting()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Ends the preparations that only the rows of the steps before {@code step} need, folding cleanup failures into
     * {@code failure} so every matching run still stops.
     */
    private @Nullable Throwable stopBefore(int step, @Nullable Throwable failure) {
        for (int i = 0, n = runs.size(); i < n; i++) {
            final Run run = runs.getQuick(i);
            if (run.step < step) {
                failure = run.stop(failure);
            }
        }
        return failure;
    }

    /**
     * One preparation and its progress in the execution.
     */
    private final class Run extends SideWork {
        private static final int DONE = 2;
        private static final int IDLE = 0;
        private static final int WAITING = 1;
        // the step that no row passes when the preparation lets none pass
        private final int endStep;
        private final BatchOpen.Step openStep = this::open;
        private final SegmentPreparation preparation;
        private final int step;
        private boolean canPass;
        private int state;

        private Run(SegmentPreparation preparation, int step, int endStep) {
            this.preparation = preparation;
            this.step = step;
            this.endStep = endStep;
        }

        private void open(BatchOpen open) throws SqlException {
            state = IDLE;
            reset();
            preparation.open(open);
        }

        /**
         * Starts the preparation, or goes on with it once its wait fired.
         */
        private void resume(boolean hasOtherWork) {
            state = WAITING;
            try {
                if (!proceed(hasOtherWork)) {
                    return;
                }
            } catch (Throwable th) {
                CairoException.rethrowCleanupFailure(stopBefore(Integer.MAX_VALUE, th));
                throw th;
            }
            state = DONE;
            if (!canPass) {
                endRows(endStep);
            }
        }

        private @Nullable Throwable stop(@Nullable Throwable failure) {
            failure = closeWait(failure);
            if (state == WAITING) {
                try {
                    preparation.stop();
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
            state = DONE;
            return failure;
        }

        @Override
        void run() {
            canPass = analysis == null ? preparation.prepare(host) : analysis.prepare(preparation, host);
        }

        @Override
        void signal() {
            wait.signal();
        }
    }
}
