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
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalNode;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.FiberLocal;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjIntHashMap;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

import java.util.Arrays;

/**
 * What EXPLAIN ANALYZE measures of one run of a plan: the rows that each step of the plan puts out, and the time that the
 * threads of the execution work for it. An execution that EXPLAIN ANALYZE runs is built for that run alone, see
 * {@link BatchRecordCursorFactory}, and carries the analysis in its context, see {@link #of}, so every number starts from
 * zero; any other execution has none and measures nothing.
 * <p>
 * A step is a node of the plan's explain tree, named by its place in the tree, depth first, which is the id EXPLAIN
 * prints. The physical nodes tell which objects of the execution do the work of a step, and which one of them puts out its
 * rows, see {@link #add}. The code that runs the stages of a pipeline counts and times around them, see
 * {@link StageMeter}, once per batch.
 * <p>
 * Each thread that works for the execution has a clock and works for one step at a time: it {@link #enter enters} a step
 * where the work of the step starts and goes back to the step of its caller where that ends, so the time of a step holds
 * none of the steps below it. A task works for the step that started it, see {@link QueryTaskGroup#bindStep}. A wait is
 * no work, so its time counts for no step, see {@link #awaitInPlace}. {@link #writeTo} adds the clocks up after the run.
 */
public final class PlanAnalysis {
    // sentinel bytesRead meaning the scan opened but never claimed a morsel (e.g. metadata-only count or join lookup)
    public static final long UNCLAIMED_BYTES = -2L;
    // the thread works for no step of the execution
    private static final int NO_STEP = -1;
    private static final FiberLocal<Worker> WORKER = new FiberLocal<>(Worker::new);
    // lazily allocated per-step runtime frame-scan reason for adaptive index scans
    private @Nullable ObjList<String> adaptiveIndexReasons;
    private final ObjList<Clock> clocks = new ObjList<>();
    // what the run decided, by step: the name of a detail and its value, or null for a step without a choice
    private final ObjList<String> factNames = new ObjList<>();
    private final ObjList<String> factValues = new ObjList<>();
    // lazily allocated overflow facts for steps that record more than one runtime fact
    private @Nullable ObjList<ObjList<String>> extraFactNames;
    private @Nullable ObjList<ObjList<String>> extraFactValues;
    // the clocks no thread uses
    private final ObjList<Clock> idleClocks = new ObjList<>();
    private final ObjList<StageMeter> meters = new ObjList<>();
    // by step: how it ran, where the run decided that
    private final ObjList<String> notes = new ObjList<>();
    // lazily allocated runtime filter build and consumer stats per step
    private @Nullable ObjList<ObjList<RuntimeFilter>> rfBuildStats;
    private @Nullable ObjList<ObjList<RuntimeFilter.ConsumerStats>> rfConsumerStats;
    // the rows of each step, -1 for a step whose rows nothing counted
    private final long[] rows;
    // the step whose rows an object of the execution puts out, by object
    private final ObjIntHashMap<Object> rowSteps = new ObjIntHashMap<>();
    // per-step scan runtime metrics, null for non-scan steps or scans that did not open
    private final ObjList<ScanStats> scanStats = new ObjList<>();
    private final ObjIntHashMap<ExplainNode> steps = new ObjIntHashMap<>();
    // the step an object of the execution works for, by object
    private final ObjIntHashMap<Object> workSteps = new ObjIntHashMap<>();
    private volatile long baselineMemoryBytes;
    private boolean hasMemoryTracker;
    private volatile @Nullable MemoryTracker memoryTracker;
    private long ownerPeakMemoryBytes;
    private long totalNanos;

    public PlanAnalysis(ExplainNode root) {
        addSteps(root);
        rows = new long[steps.size()];
        Arrays.fill(rows, -1);
        factNames.setPos(rows.length);
        factValues.setPos(rows.length);
        scanStats.setPos(rows.length);
    }

    /**
     * Waits in place for {@code wait} to fire, see {@link TaskWait#awaitInPlace}, for the execution of {@code context}.
     */
    public static int awaitInPlace(TaskWait wait, SqlExecutionContext context) {
        return awaitInPlace(wait, 0L, context);
    }

    public static int awaitInPlace(TaskWait wait, long timeoutNanos, SqlExecutionContext context) {
        final PlanAnalysis analysis = of(context);
        if (analysis == null) {
            return TaskWait.awaitInPlace(wait, timeoutNanos);
        }
        final int caller = analysis.enterWait();
        try {
            return TaskWait.awaitInPlace(wait, timeoutNanos);
        } finally {
            analysis.leave(caller);
        }
    }

    /**
     * The analysis of the execution that runs under {@code context}, or null for one that measures nothing.
     */
    public static @Nullable PlanAnalysis of(SqlExecutionContext context) {
        return context instanceof CursorContext cursor ? cursor.getAnalysis() : null;
    }

    /**
     * Records {@code object}, which {@code physicalNode} built for the execution, as one that works for the step the
     * physical node shows as, if any, see {@link PhysicalNode#getStep}. The execution is built before a thread runs it.
     */
    public void add(Object object, PhysicalNode<?> physicalNode) {
        final ExplainNode node = physicalNode.getStep();
        final int step = node != null ? steps.get(node) : NO_STEP;
        if (step != NO_STEP) {
            workSteps.put(object, step);
            if (node.getEmitter() == physicalNode) {
                rowSteps.put(object, step);
            }
        }
    }

    /**
     * Records which way {@code object} went where the plan left it a choice. The step it works for shows {@code value}
     * under {@code name}. Supports multiple distinct facts per step without overwriting earlier facts.
     */
    public synchronized void addFact(Object object, String name, String value) {
        final int step = resolveStep(object);
        if (step == NO_STEP) {
            return;
        }
        final String first = factNames.getQuick(step);
        if (first == null || first.equals(name)) {
            factNames.setQuick(step, name);
            factValues.setQuick(step, value);
            return;
        }
        if (extraFactNames == null) {
            extraFactNames = new ObjList<>(rows.length);
            extraFactNames.setPos(rows.length);
            extraFactValues = new ObjList<>(rows.length);
            extraFactValues.setPos(rows.length);
        }
        ObjList<String> names = extraFactNames.getQuick(step);
        ObjList<String> values = extraFactValues.getQuick(step);
        if (names == null) {
            names = new ObjList<>(2);
            values = new ObjList<>(2);
            extraFactNames.setQuick(step, names);
            extraFactValues.setQuick(step, values);
        }
        for (int i = 0, n = names.size(); i < n; i++) {
            if (names.getQuick(i).equals(name)) {
                values.setQuick(i, value);
                return;
            }
        }
        names.add(name);
        values.add(value);
    }

    /**
     * Registers {@code filter} so EXPLAIN ANALYZE emits {@code dynamic filter build stats} on {@code stepObject}'s node.
     */
    public synchronized void addRuntimeFilterBuildStats(Object stepObject, RuntimeFilter filter) {
        final int step = resolveStep(stepObject);
        if (step == NO_STEP) {
            return;
        }
        if (rfBuildStats == null) {
            rfBuildStats = new ObjList<>(rows.length);
            rfBuildStats.setPos(rows.length);
        }
        ObjList<RuntimeFilter> list = rfBuildStats.getQuick(step);
        if (list == null) {
            list = new ObjList<>(2);
            rfBuildStats.setQuick(step, list);
        }
        for (int i = 0, n = list.size(); i < n; i++) {
            if (list.getQuick(i) == filter) {
                return;
            }
        }
        list.add(filter);
    }

    /**
     * Registers {@code stats} so EXPLAIN ANALYZE emits {@code dynamic filter stats} on {@code stepObject}'s node.
     */
    public synchronized void addRuntimeFilterConsumerStats(Object stepObject, RuntimeFilter.ConsumerStats stats) {
        final int step = resolveStep(stepObject);
        if (step == NO_STEP) {
            return;
        }
        if (rfConsumerStats == null) {
            rfConsumerStats = new ObjList<>(rows.length);
            rfConsumerStats.setPos(rows.length);
        }
        ObjList<RuntimeFilter.ConsumerStats> list = rfConsumerStats.getQuick(step);
        if (list == null) {
            list = new ObjList<>(2);
            rfConsumerStats.setQuick(step, list);
        }
        for (int i = 0, n = list.size(); i < n; i++) {
            if (list.getQuick(i) == stats) {
                return;
            }
        }
        list.add(stats);
    }

    synchronized void addMeter(StageMeter meter) {
        meters.add(meter);
    }

    /**
     * Adds {@code count} to the rows of the step whose rows {@code object} puts out, if any.
     */
    public void addRows(Object object, long count) {
        addRows(rowSteps.get(object), count);
    }

    public synchronized void addRows(int step, long count) {
        if (step != NO_STEP) {
            rows[step] = Math.max(rows[step], 0) + count;
        }
    }

    /**
     * The step the current thread works for, or the top step for a thread that works for none.
     */
    public int currentStep() {
        final Clock clock = WORKER.get().clock;
        return clock != null ? clock.step : 0;
    }

    /**
     * The current thread works for {@code step} from now on, or goes on with the step it works for, the top one for a
     * thread that starts to work, where {@code step} is {@link #NO_STEP}. Returns what the caller passes to {@link #leave}
     * where that work ends.
     */
    public int enter(int step) {
        final Worker worker = WORKER.get();
        if (worker.clock == null) {
            worker.clock = takeClock();
            worker.clock.start(Math.max(step, 0));
            return NO_STEP;
        }
        final Clock clock = worker.clock;
        assert clock.owner == this : "a thread works for two analysed executions at once";
        final int caller = clock.step;
        if (step != NO_STEP) {
            clock.turnTo(step);
        }
        return caller;
    }

    /**
     * As {@link #enter(int)}, for the step that {@code object} works for.
     */
    public int enter(Object object) {
        return enter(stepOf(object));
    }

    /**
     * As {@link #enter(int)}, for a wait, whose time counts for no step.
     */
    int enterWait() {
        return enter(rows.length);
    }

    /**
     * Ends what {@link #enter} started, which returned {@code caller}.
     */
    public void leave(int caller) {
        final Worker worker = WORKER.get();
        worker.clock.turnTo(caller);
        if (caller == NO_STEP) {
            returnClock(worker.clock);
            worker.clock = null;
        }
    }

    /**
     * Notes how the step that {@code object} works for ran, where the plan leaves that to the run.
     * Combines distinct runtime notes on the same step so multi-step operators do not lose earlier notes.
     */
    public synchronized void note(Object object, String note) {
        final int step = stepOf(object);
        if (step != NO_STEP) {
            final String existing = notes.getQuiet(step);
            if (existing == null) {
                notes.extendAndSet(step, note);
            } else if (!containsNoteSegment(existing, note)) {
                notes.extendAndSet(step, existing + "; " + note);
            }
        }
    }

    /**
     * Records the runtime adaptive-index fallback reason for {@code scan}, or null when the scan used its index.
     */
    public synchronized void recordAdaptiveIndexReason(Object scan, @Nullable String reason) {
        final int step = stepOf(scan);
        if (step == NO_STEP) {
            return;
        }
        if (reason != null) {
            if (adaptiveIndexReasons == null) {
                adaptiveIndexReasons = new ObjList<>(rows.length);
                adaptiveIndexReasons.setPos(rows.length);
            }
            adaptiveIndexReasons.setQuick(step, reason);
        } else if (adaptiveIndexReasons != null) {
            adaptiveIndexReasons.setQuick(step, null);
        }
    }

    public synchronized @Nullable String getAdaptiveIndexReason(ExplainNode originalNode) {
        if (adaptiveIndexReasons == null) {
            return null;
        }
        final int step = steps.get(originalNode);
        return step != NO_STEP ? adaptiveIndexReasons.getQuick(step) : null;
    }

    /**
     * Goes on with {@code preparation}, see {@link SegmentPreparation#prepare}, for the step it works for.
     */
    public boolean prepare(SegmentPreparation preparation, SegmentPreparation.Host host) {
        final int caller = enter(preparation);
        final boolean canPass;
        try {
            canPass = preparation.prepare(host);
        } finally {
            leave(caller);
        }
        final long count = preparation.getReadRowCount();
        if (count >= 0) {
            addRows(preparation, count);
        }
        return canPass;
    }

    /**
     * Records rows dropped by Parquet dictionary filtering for the scan {@code scan}.
     */
    synchronized void addScanDictionaryDroppedRows(Object scan, long droppedRows) {
        if (droppedRows <= 0) {
            return;
        }
        final int step = stepOf(scan);
        if (step != NO_STEP) {
            getOrCreateScanStats(step).dictionaryDroppedRows += droppedRows;
        }
    }

    /**
     * Records runtime read mode, storage format, bytes read, and pruning counters for {@code scan}.
     */
    public synchronized void recordScanStats(
            Object scan,
            String readMode,
            boolean hasNative,
            boolean hasParquet,
            long bytesRead,
            long skippedPartitions,
            long skippedRowGroups
    ) {
        final int step = stepOf(scan);
        if (step != NO_STEP) {
            final ScanStats stats = getOrCreateScanStats(step);
            stats.readMode = readMode;
            stats.hasNative |= hasNative;
            stats.hasParquet |= hasParquet || skippedRowGroups > 0;
            if (bytesRead >= 0) {
                stats.bytesRead = stats.bytesRead >= 0 ? stats.bytesRead + bytesRead : bytesRead;
            } else if (bytesRead == UNCLAIMED_BYTES && stats.bytesRead == -1L) {
                stats.bytesRead = UNCLAIMED_BYTES;
            }
            stats.skippedPartitions += skippedPartitions;
            stats.skippedRowGroups += skippedRowGroups;
        }
    }

    /**
     * The step whose rows {@code object} puts out, or {@link #NO_STEP}.
     */
    int rowStepOf(Object object) {
        return rowSteps.get(object);
    }

    /**
     * Samples the active memory tracker from the query-owning thread.
     */
    void sampleMemory() {
        final MemoryTracker tracker = memoryTracker;
        if (tracker != null) {
            final long used = tracker.getUsed() - baselineMemoryBytes;
            if (used > ownerPeakMemoryBytes) {
                ownerPeakMemoryBytes = used;
            }
        }
    }

    /**
     * Waits until every worker thread that entered this analysis has left it.
     */
    void awaitStopped() {
        // a run that parked its task leaves its step a moment after another thread completed the task
        while (!hasStopped()) {
            Os.pause();
        }
    }

    public void clearMemoryTracker() {
        memoryTracker = null;
    }

    public void setMemoryTracker(@Nullable MemoryTracker tracker) {
        hasMemoryTracker = tracker != null;
        baselineMemoryBytes = tracker != null ? tracker.getUsed() : 0L;
        ownerPeakMemoryBytes = 0L;
        memoryTracker = tracker;
    }

    public void setTotalNanos(long nanos) {
        totalNanos = Math.max(0L, nanos);
    }

    /**
     * The step {@code object} works for, or {@link #NO_STEP} for an object that works for the step that runs it.
     */
    public int stepOf(Object object) {
        return workSteps.get(object);
    }

    /**
     * Writes the numbers of the run, which has ended, into {@code root}, a copy of the plan's explain tree.
     */
    public void writeTo(ExplainNode root) {
        awaitStopped();
        for (int i = 0, n = meters.size(); i < n; i++) {
            meters.getQuick(i).addRowsTo(this);
        }
        final long[] nanos = new long[rows.length];
        long cpuNanos = 0;
        long peakMem = hasMemoryTracker ? Math.max(0L, ownerPeakMemoryBytes) : -1L;
        for (int i = 0, n = clocks.size(); i < n; i++) {
            final Clock clock = clocks.getQuick(i);
            for (int step = 0; step < nanos.length; step++) {
                final long stepNanos = clock.nanos[step];
                nanos[step] += stepNanos;
                cpuNanos += stepNanos;
            }
            if (peakMem >= 0 && clock.peakMemoryBytes > peakMem) {
                peakMem = clock.peakMemoryBytes;
            }
        }
        final StringSink rfSink = rfBuildStats != null || rfConsumerStats != null ? new StringSink() : null;
        write(root, 0, -1, nanos, rfSink);
        root.setCpuNanos(cpuNanos);
        root.setTotalNanos(totalNanos);
        root.setPeakMemoryBytes(peakMem);
    }

    private static boolean containsNoteSegment(String existing, String candidate) {
        if (existing.equals(candidate)) {
            return true;
        }
        final int candidateLen = candidate.length();
        final int existingLen = existing.length();
        int from = 0;
        while (from <= existingLen - candidateLen) {
            final int idx = existing.indexOf(candidate, from);
            if (idx < 0) {
                return false;
            }
            final boolean startOk = idx == 0 || (idx >= 2 && existing.charAt(idx - 2) == ';' && existing.charAt(idx - 1) == ' ');
            final int end = idx + candidateLen;
            final boolean endOk = end == existingLen || (end + 1 < existingLen && existing.charAt(end) == ';' && existing.charAt(end + 1) == ' ');
            if (startOk && endOk) {
                return true;
            }
            from = idx + 1;
        }
        return false;
    }

    private int resolveStep(Object object) {
        if (object instanceof PhysicalNode<?> physicalNode) {
            final ExplainNode node = physicalNode.getStep();
            return node != null ? steps.get(node) : NO_STEP;
        }
        return stepOf(object);
    }

    private ScanStats getOrCreateScanStats(int step) {
        ScanStats stats = scanStats.getQuick(step);
        if (stats == null) {
            stats = new ScanStats();
            scanStats.setQuick(step, stats);
        }
        return stats;
    }

    private void addSteps(ExplainNode node) {
        steps.put(node, steps.size());
        for (int i = 0, n = node.getChildCount(); i < n; i++) {
            addSteps(node.getChild(i));
        }
    }

    private synchronized boolean hasStopped() {
        return idleClocks.size() == clocks.size();
    }

    private synchronized void returnClock(Clock clock) {
        idleClocks.add(clock);
    }

    private synchronized Clock takeClock() {
        if (idleClocks.size() > 0) {
            return idleClocks.popLast();
        }
        final Clock clock = new Clock(this, rows.length + 1);
        clocks.add(clock);
        return clock;
    }

    /**
     * Writes the numbers of {@code step}, which {@code node} shows, and of those below it, and returns the step after
     * them. A step that runs as part of the one above it has no rows of its own: it puts out {@code outputRows}, the rows
     * of the step above where that puts out a row for each it reads, else -1, or, where it is such a step itself, the
     * rows of its inputs. Its time is in the time of the step above.
     */
    private int write(ExplainNode node, int step, long outputRows, long[] nanos, @Nullable StringSink rfSink) {
        long count = rows[step] >= 0 ? rows[step] : outputRows;
        final int inputCount = node.getInputCount();
        final long inputRows = node.isRowPreserving() && inputCount == 1 ? count : -1;
        long sum = 0;
        int next = step + 1;
        for (int i = 0, n = node.getChildCount(); i < n; i++) {
            final ExplainNode child = node.getChild(i);
            next = write(child, next, i < inputCount ? inputRows : -1, nanos, rfSink);
            if (i < inputCount) {
                sum = sum < 0 || child.getRows() < 0 ? -1 : sum + child.getRows();
            }
        }
        if (count < 0 && node.isRowPreserving() && inputCount > 0) {
            count = sum;
        }
        if (factNames.getQuick(step) != null) {
            node.detail(factNames.getQuick(step), factValues.getQuick(step));
        }
        if (extraFactNames != null) {
            final ObjList<String> names = extraFactNames.getQuick(step);
            if (names != null) {
                final ObjList<String> values = extraFactValues.getQuick(step);
                for (int i = 0, n = names.size(); i < n; i++) {
                    node.detail(names.getQuick(i), values.getQuick(i));
                }
            }
        }
        if (rfBuildStats != null) {
            final ObjList<RuntimeFilter> filters = rfBuildStats.getQuick(step);
            if (filters != null && filters.size() > 0) {
                rfSink.clear();
                for (int i = 0, n = filters.size(); i < n; i++) {
                    if (i > 0) {
                        rfSink.put("; ");
                    }
                    filters.getQuick(i).formatBuildStats(rfSink);
                }
                node.detail("dynamic filter build stats", rfSink);
            }
        }
        if (rfConsumerStats != null) {
            final ObjList<RuntimeFilter.ConsumerStats> consumers = rfConsumerStats.getQuick(step);
            if (consumers != null && consumers.size() > 0) {
                rfSink.clear();
                for (int i = 0, n = consumers.size(); i < n; i++) {
                    if (i > 0) {
                        rfSink.put("; ");
                    }
                    consumers.getQuick(i).formatStats(rfSink);
                }
                node.detail("dynamic filter stats", rfSink);
            }
        }
        node.setNumbers(count, rows[step] >= 0 || nanos[step] > 0 ? nanos[step] : -1);
        final ScanStats stats = scanStats.getQuick(step);
        if (stats != null) {
            final long resolvedBytes = stats.bytesRead == UNCLAIMED_BYTES ? (count == 0 ? 0L : -1L) : stats.bytesRead;
            node.setScanStats(
                    stats.readMode,
                    stats.storageFormat(),
                    resolvedBytes,
                    stats.skippedPartitions,
                    stats.skippedRowGroups,
                    stats.dictionaryDroppedRows
            );
        }
        if (notes.getQuiet(step) != null) {
            node.appendNote(notes.getQuick(step));
        }
        return next;
    }

    /**
     * The time one thread at a time works for each step, and, at the last index, waits.
     */
    private static final class Clock {
        private final long[] nanos;
        private final PlanAnalysis owner;
        private long peakMemoryBytes;
        private long since;
        private int step;

        private Clock(PlanAnalysis owner, int size) {
            this.owner = owner;
            this.nanos = new long[size];
        }

        private void sampleMemory() {
            final MemoryTracker tracker = owner.memoryTracker;
            if (tracker != null) {
                final long used = tracker.getUsed() - owner.baselineMemoryBytes;
                if (used > peakMemoryBytes) {
                    peakMemoryBytes = used;
                }
            }
        }

        private void start(int step) {
            this.step = step;
            since = System.nanoTime();
            sampleMemory();
        }

        private void turnTo(int next) {
            if (next != step) {
                final long now = System.nanoTime();
                final long delta = now - since;
                if (delta > 0) {
                    nanos[step] += delta;
                }
                since = now;
                step = next;
                sampleMemory();
            }
        }
    }

    private static final class ScanStats {
        private long bytesRead = -1L;
        private long dictionaryDroppedRows;
        private boolean hasNative;
        private boolean hasParquet;
        private @Nullable String readMode;
        private long skippedPartitions;
        private long skippedRowGroups;

        private @Nullable String storageFormat() {
            if (hasNative && hasParquet) {
                return "native, parquet";
            }
            if (hasParquet) {
                return "parquet";
            }
            if (hasNative) {
                return "native";
            }
            return null;
        }
    }

    /**
     * The clock a thread or a fiber works with, or null while it works for no analysed execution.
     */
    private static final class Worker {
        private @Nullable Clock clock;
    }
}
