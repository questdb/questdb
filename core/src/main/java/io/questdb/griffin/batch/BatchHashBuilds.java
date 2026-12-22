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

import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.cairo.sql.async.AsyncQueryProgressState;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The hash builds the probes of one driver segment read, which the segment's consumer prepares before the segment
 * starts. Each build is work of the execution with a resumable step on the consumer: the step collects the build's
 * input and inserts its rows, and returns with saved state while the input's drivers or the partition tasks run. The
 * consumer runs every build whose wait has fired and waits for the next while none has, so independent builds
 * collect and insert at the same time, on the execution's runtime and against its memory tracker.
 * <p>
 * The builds come in build order, the last join step first, as a serial execution builds them. A build starts once
 * the execution demands it. One whose input's drivers collect it reads a table scan whose stages have no effects to
 * observe, and starts once each build before it that ends the probe when empty holds a row, so no empty build makes
 * it unreachable. Any other build starts once every build before it is complete. A build that would overlap an
 * unfinished one starts only while the query's memory limit leaves headroom for what it and every unfinished build
 * take, as their inputs' row counts bound it, so that the overlap never makes an execution fail that the serial order
 * completes; an input that bounds no row count never overlaps under a limit. While builds wait, the consumer first
 * inserts any partition no lane runs, which releases its collected entries, and a build whose input drivers it helps
 * returns after each driver step, so the consumer can start the next build, launch insertions or decide a failure
 * while the drivers collect.
 * <p>
 * The probe starts once every build is complete. An empty build that ends the probe stops the others. A failure ends
 * the preparation once every build before the failed one is complete, with the error of the first failed build in
 * build order, as a serial execution reports it; a build that an empty one made unreachable discards its error. A
 * stopped build's input drivers and partition tasks stop at once, and its release waits for them.
 */
final class BatchHashBuilds implements SegmentSpec.Preparation {
    private static final int FAILED = 4;
    private static final int IDLE = 0;
    private static final int READY = 3;
    private static final int RUNNING = 1;
    private static final int STOPPED = 5;
    private static final int WAITING = 2;
    private final ObjList<Build> builds;
    private final ProgressWait progress;
    private SqlExecutionContext context;
    // the build, in build order, whose emptiness ended the probe, or -1
    private int endingBuild;
    // the builds of the execution that started while a build before them had not completed
    private int overlappedBuilds;

    /**
     * {@code hashBuilds}: the builds in build order, the last join step first, which signal {@code buildProgress} as
     * they collect their first rows.
     */
    BatchHashBuilds(ObjList<HashBuild> hashBuilds, AsyncQueryProgressState buildProgress) {
        progress = new ProgressWait(buildProgress);
        builds = new ObjList<>(hashBuilds.size());
        for (int i = 0, n = hashBuilds.size(); i < n; i++) {
            builds.add(new Build(hashBuilds.getQuick(i)));
        }
    }

    @Override
    public void open(SqlExecutionContext context) {
        this.context = context;
        progress.of(context);
        endingBuild = -1;
        overlappedBuilds = 0;
        for (int i = 0, n = builds.size(); i < n; i++) {
            builds.getQuick(i).reset();
        }
    }

    @Override
    public boolean prepare() {
        progress.resume();
        final int n = builds.size();
        while (true) {
            progress.observe();
            context.getCircuitBreaker().statefulThrowExceptionIfTrippedTimeThrottled();
            // an insertion no lane runs goes first, as it releases its partition's collected entries
            if (runStalledInsert()) {
                continue;
            }
            boolean isDecided = true;
            for (int i = 0; i < n; i++) {
                final Build build = builds.getQuick(i);
                if (build.state == IDLE && canStart(i)) {
                    build.state = RUNNING;
                    if (!isDecided) {
                        overlappedBuilds++;
                    }
                }
                if (build.state == RUNNING || build.state == WAITING && build.isWoken) {
                    build.run(TaskWait.current() != null || hasOtherWork(i));
                }
                // a failure after complete builds ends the preparation before a later build runs again
                if (isDecided && build.state == FAILED) {
                    break;
                }
                isDecided &= build.state == READY;
            }
            int ready = 0;
            for (; ready < n && builds.getQuick(ready).state == READY; ready++) {
                if (!builds.getQuick(ready).canProbe) {
                    stop();
                    endingBuild = ready;
                    return false;
                }
            }
            if (ready == n) {
                return true;
            }
            if (builds.getQuick(ready).state == FAILED) {
                stop();
                builds.getQuick(ready).error.throwError();
            }
            // every build that has not ended waits on a wait it armed, whose wake signals the progress
            if (!isWoken()) {
                progress.await();
            }
        }
    }

    @Override
    public void readEvidence(ExchangeEvidence sink) {
        sink.addOverlappedBuilds(overlappedBuilds);
        for (int i = 0, n = builds.size(); i < n; i++) {
            builds.getQuick(i).hashBuild.readEvidence(sink);
        }
    }

    /**
     * The build, in build order, whose emptiness ended the probe of this execution, once {@link #prepare} returned
     * false: every build before it completed, and no probe row passes its step.
     */
    int getEndingBuild() {
        assert endingBuild >= 0;
        return endingBuild;
    }

    /**
     * Whether a build whose step returned with saved state can go on, as its wait has fired since.
     */
    private boolean isWoken() {
        for (int i = 0, n = builds.size(); i < n; i++) {
            final Build build = builds.getQuick(i);
            if (build.state == WAITING && build.isWoken) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the execution demands build {@code index} now, see the class description.
     */
    private boolean canStart(int index) {
        final boolean isLocal = builds.getQuick(index).hashBuild.isLocalBuild();
        boolean isOverlapping = false;
        for (int i = 0; i < index; i++) {
            final Build earlier = builds.getQuick(i);
            if (earlier.state == READY) {
                if (!earlier.canProbe) {
                    return false;
                }
            } else if (earlier.state == FAILED || !isLocal || !earlier.hashBuild.isEmptyBuildProbed() && !earlier.hashBuild.hasRows()) {
                return false;
            } else {
                isOverlapping = true;
            }
        }
        if (!isOverlapping) {
            return true;
        }
        final MemoryTracker tracker = context.getMemoryTracker();
        final long limit = tracker != null ? tracker.getEffectiveLimit() : 0;
        if (limit <= 0) {
            return true;
        }
        // the builds already running must still complete, as the serial order completes them, so the limit keeps
        // headroom for all of them and this one
        long required = 0;
        for (int i = 0; i <= index; i++) {
            final Build build = builds.getQuick(i);
            if (build.state != READY) {
                final long bytes = build.hashBuild.estimateBuildBytes(limit);
                if (bytes < 0) {
                    return false;
                }
                required += bytes;
            }
        }
        return tracker.getAvailableBytes() >= required;
    }

    /**
     * Whether a build other than {@code index} may still start or has not ended, which the consumer must not block
     * while build {@code index} waits.
     */
    private boolean hasOtherWork(int index) {
        for (int i = 0, n = builds.size(); i < n; i++) {
            final int state = builds.getQuick(i).state;
            if (i != index && (state == IDLE || state == RUNNING || state == WAITING)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Inserts a partition of a build that no other lane can run now, as the runtime has no fiber slot for it or
     * abandoned it, so a consumer whose runtime is saturated still goes on. A partition the runtime will run stays its
     * own, and the consumer parks on the build's progress, which returns its lane.
     */
    private boolean runStalledInsert() {
        for (int i = 0, n = builds.size(); i < n; i++) {
            final Build build = builds.getQuick(i);
            if (build.state == WAITING && build.hashBuild.runStalledInsert()) {
                return true;
            }
        }
        return false;
    }

    private void stop() {
        for (int i = 0, n = builds.size(); i < n; i++) {
            final Build build = builds.getQuick(i);
            if (build.state == RUNNING || build.state == WAITING) {
                build.hashBuild.stopBuild();
                build.state = STOPPED;
            } else if (build.state == IDLE) {
                build.state = STOPPED;
            }
        }
    }

    /**
     * One build and its progress in the execution. Its step runs on the consumer, detached when the consumer can wait
     * with saved state or another build has work: the build is then the task wait sink, so its wait arms a wake of the
     * consumer instead of suspending it. A build the consumer waits for alone runs as a serial execution runs it.
     */
    private final class Build implements TaskWait.Sink {
        private final AsyncQueryErrorState error = new AsyncQueryErrorState();
        private final HashBuild hashBuild;
        private final Runnable wake = this::wake;
        private boolean canProbe;
        private volatile boolean isWoken;
        private int state;
        private @Nullable TaskWait wait;

        private Build(HashBuild hashBuild) {
            this.hashBuild = hashBuild;
        }

        @Override
        public void accept(TaskWait wait) {
            assert this.wait == null;
            this.wait = wait;
        }

        private void reset() {
            state = IDLE;
            canProbe = false;
            isWoken = false;
            wait = null;
            error.clear();
        }

        private void run(boolean isDetached) {
            isWoken = false;
            final TaskWait.Sink previous = isDetached ? TaskWait.enter(this) : null;
            try {
                canProbe = hashBuild.build();
                state = READY;
            } catch (QueryPendingException pending) {
                // a wait always reaches the sink the build ran with, which only a detached build has
                final TaskWait registered = wait;
                assert isDetached && registered != null;
                wait = null;
                state = WAITING;
                registered.arm(wake);
            } catch (Throwable th) {
                error.setError(th);
                state = FAILED;
                hashBuild.stopBuild();
            } finally {
                if (isDetached) {
                    TaskWait.enter(previous);
                }
            }
        }

        private void wake() {
            isWoken = true;
            progress.signal();
        }
    }
}
