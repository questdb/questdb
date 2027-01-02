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

import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalNode;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.FiberLocal;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjIntHashMap;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.str.StringSink;

import java.util.concurrent.atomic.AtomicLongArray;

import org.jetbrains.annotations.Nullable;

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
    private final boolean isFullAnalysis;
    private final AtomicLongArray metrics = new AtomicLongArray(Metric.VALUES.length);
    private final ObjList<Clock> clocks = new ObjList<>();
    // the clocks no thread uses
    private final ObjList<Clock> idleClocks = new ObjList<>();
    private final ObjList<StageMeter> meters = new ObjList<>();
    // the step whose rows an object of the execution puts out, by object
    private final ObjIntHashMap<Object> rowSteps = new ObjIntHashMap<>();
    private final int stepCount;
    // lazily populated per-step runtime metrics, facts, notes, and stats
    private final ObjList<StepData> stepData;
    private final ObjIntHashMap<ExplainNode> steps = new ObjIntHashMap<>();
    // the step an object of the execution works for, by object
    private final ObjIntHashMap<Object> workSteps = new ObjIntHashMap<>();
    private volatile long baselineMemoryBytes;
    private boolean hasMemoryTracker;
    private boolean hasRuntimeFilterStats;
    private volatile @Nullable MemoryTracker memoryTracker;
    private long ownerPeakMemoryBytes;
    private long totalNanos;

    public PlanAnalysis(ExplainNode root) {
        this.isFullAnalysis = true;
        addSteps(root);
        stepCount = steps.size();
        stepData = new ObjList<>(stepCount);
        stepData.setPos(stepCount);
    }

    private PlanAnalysis() {
        this.isFullAnalysis = false;
        this.stepCount = 0;
        this.stepData = new ObjList<>(0);
    }

    /**
     * Lightweight metrics-only analysis for recording execution counters without step timing or
     * altering execution fast paths.
     */
    public static PlanAnalysis forMetrics() {
        return new PlanAnalysis();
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
     * The full EXPLAIN ANALYZE analysis of the execution that runs under {@code context}, or null.
     */
    public static @Nullable PlanAnalysis of(SqlExecutionContext context) {
        return context instanceof CursorContext cursor ? cursor.getAnalysis() : null;
    }

    /**
     * The active analysis recording execution metrics under {@code context} (either full EXPLAIN ANALYZE
     * or a lightweight metrics-only collector), or null when metric recording is inactive.
     */
    public static @Nullable PlanAnalysis metricsOf(SqlExecutionContext context) {
        if (context instanceof CursorContext cursor) {
            return cursor.getMetrics();
        }
        return BatchTestHooks.activeMetrics();
    }

    public void addMetric(Metric metric, long delta) {
        if (delta != 0) {
            metrics.addAndGet(metric.ordinal(), delta);
        }
    }

    public long getMetric(Metric metric) {
        return metrics.get(metric.ordinal());
    }

    public boolean isFullAnalysis() {
        return isFullAnalysis;
    }

    public void maxMetric(Metric metric, long value) {
        final int idx = metric.ordinal();
        long current = metrics.get(idx);
        while (value > current) {
            if (metrics.compareAndSet(idx, current, value)) {
                return;
            }
            current = metrics.get(idx);
        }
    }

    public void resetMetrics() {
        for (int i = 0, n = Metric.VALUES.length; i < n; i++) {
            metrics.set(i, 0L);
        }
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
        if (step != NO_STEP) {
            getOrCreateStepData(step).addFact(name, value);
        }
    }

    /**
     * Adds {@code count} to the rows of the step whose rows {@code object} puts out, if any.
     */
    public void addRows(Object object, long count) {
        addRows(rowSteps.get(object), count);
    }

    public synchronized void addRows(int step, long count) {
        if (step != NO_STEP) {
            final StepData data = getOrCreateStepData(step);
            data.rows = Math.max(data.rows, 0) + count;
        }
    }

    /**
     * Registers {@code filter} so EXPLAIN ANALYZE emits {@code dynamic filter build stats} on {@code stepObject}'s node.
     */
    public synchronized void addRuntimeFilterBuildStats(Object stepObject, RuntimeFilter filter) {
        final int step = resolveStep(stepObject);
        if (step != NO_STEP) {
            getOrCreateStepData(step).addRfBuildStat(filter);
            hasRuntimeFilterStats = true;
        }
    }

    /**
     * Registers {@code stats} so EXPLAIN ANALYZE emits {@code dynamic filter stats} on {@code stepObject}'s node.
     */
    public synchronized void addRuntimeFilterConsumerStats(Object stepObject, RuntimeFilter.ConsumerStats stats) {
        final int step = resolveStep(stepObject);
        if (step != NO_STEP) {
            getOrCreateStepData(step).addRfConsumerStat(stats);
            hasRuntimeFilterStats = true;
        }
    }

    public void clearMemoryTracker() {
        memoryTracker = null;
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

    public synchronized @Nullable String getAdaptiveIndexReason(ExplainNode originalNode) {
        final int step = steps.get(originalNode);
        final StepData data = step != NO_STEP ? stepData.getQuick(step) : null;
        return data != null ? data.adaptiveIndexReason : null;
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
            getOrCreateStepData(step).addNote(note);
        }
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
     * Records the runtime adaptive-index fallback reason for {@code scan}, or null when the scan used its index.
     */
    public synchronized void recordAdaptiveIndexReason(Object scan, @Nullable String reason) {
        final int step = stepOf(scan);
        if (step == NO_STEP) {
            return;
        }
        if (reason != null) {
            getOrCreateStepData(step).adaptiveIndexReason = reason;
        } else {
            final StepData data = stepData.getQuick(step);
            if (data != null) {
                data.adaptiveIndexReason = null;
            }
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
            final ScanStats stats = getOrCreateStepData(step).getOrCreateScanStats();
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
        final long[] nanos = new long[stepCount];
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
        final StringSink rfSink = hasRuntimeFilterStats ? new StringSink() : null;
        write(root, 0, -1, nanos, rfSink);
        root.setCpuNanos(cpuNanos);
        root.setTotalNanos(totalNanos);
        root.setPeakMemoryBytes(peakMem);
        final long[] snapshot = new long[Metric.VALUES.length];
        for (int i = 0; i < snapshot.length; i++) {
            snapshot[i] = metrics.get(i);
        }
        root.setExecutionMetrics(snapshot);
    }

    synchronized void addMeter(StageMeter meter) {
        meters.add(meter);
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
            getOrCreateStepData(step).getOrCreateScanStats().dictionaryDroppedRows += droppedRows;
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

    /**
     * As {@link #enter(int)}, for a wait, whose time counts for no step.
     */
    int enterWait() {
        return enter(stepCount);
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

    private void addSteps(ExplainNode node) {
        steps.put(node, steps.size());
        for (int i = 0, n = node.getChildCount(); i < n; i++) {
            addSteps(node.getChild(i));
        }
    }

    private StepData getOrCreateStepData(int step) {
        StepData data = stepData.getQuick(step);
        if (data == null) {
            data = new StepData();
            stepData.setQuick(step, data);
        }
        return data;
    }

    private synchronized boolean hasStopped() {
        return idleClocks.size() == clocks.size();
    }

    private int resolveStep(Object object) {
        if (object instanceof PhysicalNode<?> physicalNode) {
            final ExplainNode node = physicalNode.getStep();
            return node != null ? steps.get(node) : NO_STEP;
        }
        return stepOf(object);
    }

    private synchronized void returnClock(Clock clock) {
        idleClocks.add(clock);
    }

    private synchronized Clock takeClock() {
        if (idleClocks.size() > 0) {
            return idleClocks.popLast();
        }
        final Clock clock = new Clock(this, stepCount + 1);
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
        final StepData data = stepData.getQuick(step);
        final long stepRows = data != null ? data.rows : -1L;
        long count = stepRows >= 0 ? stepRows : outputRows;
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
        if (data != null) {
            data.writeDetails(node, count, rfSink);
        }
        node.setNumbers(count, stepRows >= 0 || nanos[step] > 0 ? nanos[step] : -1);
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
     * Runtime counters, facts, notes, and scan/filter stats recorded for a single explain step.
     */
    private static final class StepData {
        private @Nullable String adaptiveIndexReason;
        // paired [name0, value0, name1, value1, ...]
        private @Nullable ObjList<String> facts;
        private @Nullable ObjList<String> notes;
        private @Nullable ObjList<RuntimeFilter> rfBuildStats;
        private @Nullable ObjList<RuntimeFilter.ConsumerStats> rfConsumerStats;
        private long rows = -1L;
        private @Nullable ScanStats scanStats;

        private void addFact(String name, String value) {
            if (facts == null) {
                facts = new ObjList<>(2);
            } else {
                for (int i = 0, n = facts.size(); i < n; i += 2) {
                    if (facts.getQuick(i).equals(name)) {
                        facts.setQuick(i + 1, value);
                        return;
                    }
                }
            }
            facts.add(name);
            facts.add(value);
        }

        private void addNote(String note) {
            if (notes == null) {
                notes = new ObjList<>(1);
            } else {
                for (int i = 0, n = notes.size(); i < n; i++) {
                    if (notes.getQuick(i).equals(note)) {
                        return;
                    }
                }
            }
            notes.add(note);
        }

        private void addRfBuildStat(RuntimeFilter filter) {
            if (rfBuildStats == null) {
                rfBuildStats = new ObjList<>(2);
            } else {
                for (int i = 0, n = rfBuildStats.size(); i < n; i++) {
                    if (rfBuildStats.getQuick(i) == filter) {
                        return;
                    }
                }
            }
            rfBuildStats.add(filter);
        }

        private void addRfConsumerStat(RuntimeFilter.ConsumerStats stats) {
            if (rfConsumerStats == null) {
                rfConsumerStats = new ObjList<>(2);
            } else {
                for (int i = 0, n = rfConsumerStats.size(); i < n; i++) {
                    if (rfConsumerStats.getQuick(i) == stats) {
                        return;
                    }
                }
            }
            rfConsumerStats.add(stats);
        }

        private ScanStats getOrCreateScanStats() {
            if (scanStats == null) {
                scanStats = new ScanStats();
            }
            return scanStats;
        }

        private void writeDetails(ExplainNode node, long count, @Nullable StringSink rfSink) {
            if (facts != null) {
                for (int i = 0, n = facts.size(); i < n; i += 2) {
                    node.detail(facts.getQuick(i), facts.getQuick(i + 1));
                }
            }
            if (rfBuildStats != null && rfBuildStats.size() > 0) {
                assert rfSink != null;
                rfSink.clear();
                for (int i = 0, n = rfBuildStats.size(); i < n; i++) {
                    if (i > 0) {
                        rfSink.put("; ");
                    }
                    rfBuildStats.getQuick(i).formatBuildStats(rfSink);
                }
                node.detail("dynamic filter build stats", rfSink);
            }
            if (rfConsumerStats != null && rfConsumerStats.size() > 0) {
                assert rfSink != null;
                rfSink.clear();
                for (int i = 0, n = rfConsumerStats.size(); i < n; i++) {
                    if (i > 0) {
                        rfSink.put("; ");
                    }
                    rfConsumerStats.getQuick(i).formatStats(rfSink);
                }
                node.detail("dynamic filter stats", rfSink);
            }
            if (scanStats != null) {
                final long resolvedBytes = scanStats.bytesRead == UNCLAIMED_BYTES ? (count == 0 ? 0L : -1L) : scanStats.bytesRead;
                node.setScanStats(
                        scanStats.readMode,
                        scanStats.storageFormat(),
                        resolvedBytes,
                        scanStats.skippedPartitions,
                        scanStats.skippedRowGroups,
                        scanStats.dictionaryDroppedRows
                );
            }
            if (notes != null) {
                if (notes.size() == 1) {
                    node.appendNote(notes.getQuick(0));
                } else {
                    final StringSink noteSink = rfSink != null ? rfSink : new StringSink();
                    noteSink.clear();
                    for (int i = 0, n = notes.size(); i < n; i++) {
                        if (i > 0) {
                            noteSink.put("; ");
                        }
                        noteSink.put(notes.getQuick(i));
                    }
                    node.appendNote(noteSink.toString());
                }
            }
        }
    }

    /**
     * Execution counters recorded when {@link PlanAnalysis#metricsOf} is active (EXPLAIN ANALYZE or metrics collection).
     * Counters with a non-null {@link #getJsonKey()} are emitted in {@code EXPLAIN (ANALYZE, FORMAT JSON)} when non-zero.
     */
    public enum Metric {
        ACTIVE_DRIVERS("activeDrivers"),
        MORSELS("morsels"),
        DECODE_WINDOWS("decodeWindows"),
        DECOMPRESSED_PAGES("decompressedPages"),
        LATE_WINDOWS("lateWindows"),
        PAYLOAD_WINDOWS("payloadWindows"),
        DICT_ENCODED_COLUMNS("dictEncodedColumns"),
        DICTIONARY_DECIDED_MORSELS("dictionaryDecidedMorsels"),
        DICTIONARY_LISTED_MORSELS("dictionaryListedMorsels"),
        DICTIONARY_PAGES("dictionaryPages"),
        REFETCHED_ROWS("refetchedRows"),
        REFETCH_BYTES("refetchBytes"),
        FETCH_DECODES("fetchDecodes"),
        EARLY_STOPPED_SORTS("earlyStoppedSorts"),
        NATIVE_RUN_BATCHES("nativeRunBatches"),
        WINDOW_COPIED_BYTES("windowCopiedBytes"),
        FIRST_OBSERVATION_OPENS("firstObservationOpens"),
        FIRST_OBSERVATION_PEEKS("firstObservationPeeks"),
        FIRST_OBSERVATION_WAITS("firstObservationWaits"),
        DRIVERS(null),
        SEGMENTS(null),
        SINK_BATCHES(null),
        OVERLAPPED_PREPARATIONS(null),
        READ_BYTES(null),
        NEEDED_READ_BYTES(null),
        DICTIONARY_DROPPED_ROWS(null),
        REFETCH_NEEDED_BYTES(null),
        REFETCH_PARTITION_OPENS(null),
        PACKED_COPIED_BYTES(null),
        CONVERTED_COLUMNS(null),
        NATIVE_RUN_OUTPUTS(null),
        FRAME_DECODES(null),
        SEARCHED_ROWS(null),
        INDEX_MATCH_COUNTS(null),
        FRAME_LATEST_ROWS(null),
        COPIED_LATEST_ROWS(null),
        SIZED_BATCH_BYTES(null),
        SIZED_READ_ROWS(null),
        EMITTED_BATCH_BYTES(null),
        BUILT_STORAGES(null),
        FRESH_STORAGES(null),
        RELEASED_STORAGES(null),
        COLLECTED_LEASES(null),
        FRESH_COLUMNS(null),
        FRESH_MAPPINGS(null),
        HELD_BUFFERS(null),
        SPENT_BUFFERS(null),
        HELD_PEAK_EXCESS(null),
        POOLED_BUFFER_BYTES(null),
        RETAINED_BYTES(null),
        PEAK_RETAINED_BYTES(null),
        HEAD_WAITS(null),
        PAGE_WAITS(null),
        RESERVED_PAGE_BYTES(null),
        FRAME_BYTES(null),
        FRAME_PAGE_BYTES(null),
        FUTILE_WAKES(null),
        AHEAD_WAKES(null),
        HELD_CLAIMS(null),
        FRAME_POOLS(null),
        FRAME_DECODERS(null),
        STORED_FRAMES(null),
        STORED_FRAME_BYTES(null);

        public static final Metric[] VALUES = values();
        private final @Nullable String jsonKey;

        Metric(@Nullable String jsonKey) {
            this.jsonKey = jsonKey;
        }

        public @Nullable String getJsonKey() {
            return jsonKey;
        }
    }

    /**
     * The clock a thread or a fiber works with, or null while it works for no analysed execution.
     */
    private static final class Worker {
        private @Nullable Clock clock;
    }
}
