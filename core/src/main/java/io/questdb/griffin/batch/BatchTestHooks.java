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

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.arr.BorrowedArray;
import io.questdb.cairo.sql.Record;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.str.Utf8SplitString;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.function.IntConsumer;
import java.util.function.LongConsumer;

/**
 * The test hooks of the batch engine of one {@link CairoEngine}, which tests set to observe the work of its generations
 * and executions or to order it: each is null, or off, until a test sets it, and the test removes it again. Code on a
 * data path, a driver's page wait, the copies of retained rows and the pending injection, reads its hook once as its
 * execution opens, so such a hook applies to the executions that open after the test set it; the rest read theirs at
 * the event. The waits of an ordered gather read theirs as the gather opens for an execution as well.
 */
public final class BatchTestHooks {
    /**
     * The stage {@link PendingInjection#beforeStep} receives before a step of a cursor's open.
     */
    public static final int OPEN_STEP = Integer.MIN_VALUE;
    private volatile @Nullable CompileObserver compileObserver;
    private volatile @Nullable IntConsumer gatherWaitObserver;
    private volatile boolean isIntervalTemplateDeclined;
    private volatile boolean isLaneOrderReversed;
    private volatile @Nullable Runnable pageWaitObserver;
    private volatile @Nullable PartitionObserver partitionObserver;
    private volatile @Nullable PendingInjection pendingInjection;
    private volatile long pinShare = -1;
    private volatile @Nullable Runnable readAheadObserver;
    private volatile @Nullable LongConsumer retainedCopyObserver;
    private volatile @Nullable Runnable stopWaitObserver;

    /**
     * Whether column {@code col} of {@code record} holds a LONG-wide value at the record's row, which
     * {@link Record#getLong} reads within its data: a test that reads a column of a batch's row as a LONG, such as the
     * row's id, checks it here, as a narrower or variable-size column would read past its values. A record of legacy's
     * holds its values as its own getters read them.
     */
    @TestOnly
    public static boolean isLongWide(Record record, int col) {
        return !(record instanceof BatchRecord batchRecord) || batchRecord.isFixedWidth(col, 3);
    }

    /**
     * Writes the entries of the rows {@code [0, count)} of {@code values}, a buffer of STRING, VARCHAR or array values,
     * at {@code entries}, as the arguments of an aggregation hand them to its kernels, see {@link AggregateArguments}: a
     * test that calls a kernel of values of variable size directly gives it these.
     */
    @TestOnly
    public static void putEntries(ColumnBuffer values, int count, long entries) {
        final ColumnView view = new ColumnView();
        values.publish(view, null);
        final int type = values.getType();
        final int shift = AggregateArguments.shiftOf(type);
        final Utf8SplitString varchar = new Utf8SplitString();
        final BorrowedArray array = new BorrowedArray();
        for (int row = 0; row < count; row++) {
            AggregateArguments.putEntry(view, row, type, entries + ((long) row << shift), varchar, array);
        }
    }

    /**
     * Told of each plan a generation generates, each JIT filter whose IR it serializes or compiles to native code,
     * each descriptor an execution instantiates and each scan it builds; null removes it.
     */
    @TestOnly
    public void setCompileObserver(@Nullable CompileObserver observer) {
        compileObserver = observer;
    }

    /**
     * Receives, each time a driver parks in an ordered gather, how many of the gather's drivers are parked in it then:
     * for capacity ahead of the head, for their morsels to become the head, or for the head's batches to be read. While
     * the consumer reads nothing, a parked driver stays parked, so a test can hold its consumer until all have; null
     * removes it.
     */
    @TestOnly
    public void setGatherWaitObserver(@Nullable IntConsumer observer) {
        gatherWaitObserver = observer;
    }

    /**
     * With {@code isDeclined}, the generations that follow keep no template of the runtime intervals they extract, as
     * for bounds a template could not build again, so each scan with runtime intervals builds once and its plan
     * generates every later execution again, see {@link ScanDescriptor#buildsEachExecution}. Every bound that SQL can
     * state builds again from its template, so only this hook reaches that path.
     */
    @TestOnly
    public void setIntervalTemplatesDeclined(boolean isDeclined) {
        isIntervalTemplateDeclined = isDeclined;
    }

    /**
     * With {@code isReversed}, the executions that instantiate after build the stages of the drivers of each segment
     * stage by stage, the last driver first, where they build them driver by driver, the first driver first: no
     * execution builds them so otherwise, so only this hook shows that no stage relies on the order the stages of a
     * segment are built in, see {@link ExecutionScope#shared}.
     */
    @TestOnly
    public void setLaneOrderReversed(boolean isReversed) {
        isLaneOrderReversed = isReversed;
    }

    /**
     * Runs each time a driver parks to wait for the decompressed pages that other drivers hold, so a test can order a
     * driver's work after another's wait; null removes it.
     */
    @TestOnly
    public void setPageWaitObserver(@Nullable Runnable observer) {
        pageWaitObserver = observer;
    }

    /**
     * Called first by every partition insertion of a hash build, which lets a test hold the insertion of one build
     * until another's starts and see how many partitions insert at once; null removes it.
     */
    @TestOnly
    public void setPartitionObserver(@Nullable PartitionObserver observer) {
        partitionObserver = observer;
    }

    /**
     * Injects a wait at any position of every pipeline that runs under a task-wait sink, the positions a source, an
     * operator or a consumer can pause at: before the source read, before each stage and before the consumer takes the
     * output, and before each step of a cursor's open, see {@link ProgressWait#injectPending}. {@code injection} may
     * register a wait with the sink and throw {@link io.questdb.griffin.QueryPendingException}, which the pipeline or the open then resumes
     * from, or throw another exception, which fails the open at that step; null turns the hook off.
     */
    @TestOnly
    public void setPendingInjection(@Nullable PendingInjection injection) {
        pendingInjection = injection;
    }

    /**
     * Sets the bytes of the storage of their input batches that each row store pins at most before it keeps their rows
     * by locator, in place of its share of the query's limit, see {@link BatchPageRows.Policy#PIN_THEN_LOCATE}: 0 keeps
     * every row of a page that holds capacity by locator from the append that brought it; -1 restores the shares.
     */
    @TestOnly
    public void setPinShare(long bytes) {
        pinShare = bytes;
    }

    /**
     * Runs on a driver's thread each time a reader of explicit reads is about to look whether the reads of the window
     * it has just started to read ahead completed, so a test can let them complete first: the reader then serves the
     * window in the same call, and the window after it starts only in a later call. The reader reads the hook as its
     * execution opens; null removes it.
     */
    @TestOnly
    public void setReadAheadObserver(@Nullable Runnable observer) {
        readAheadObserver = observer;
    }

    /**
     * Receives the bytes of variable-size values each copy of the rows a sort, a window or a join retains takes, the
     * NULL entries a copy row keeps for the values its page references aside, so a test can tell the rows the
     * operators kept in place from those they copied; null removes it.
     */
    @TestOnly
    public void setRetainedCopyObserver(@Nullable LongConsumer observer) {
        retainedCopyObserver = observer;
    }

    /**
     * Runs each time the stop of the tasks of an execution, a segment's drivers or the tasks of a partitioned operator,
     * finds a task that a run holds, before it waits for the run to leave, so a test can let a run go on only once the
     * stop has seen it: no other event tells a test that the stop reached the task; null removes it.
     */
    @TestOnly
    public void setStopWaitObserver(@Nullable Runnable observer) {
        stopWaitObserver = observer;
    }

    @Nullable CompileObserver getCompileObserver() {
        return compileObserver;
    }

    @Nullable IntConsumer getGatherWaitObserver() {
        return gatherWaitObserver;
    }

    @Nullable Runnable getPageWaitObserver() {
        return pageWaitObserver;
    }

    @Nullable PartitionObserver getPartitionObserver() {
        return partitionObserver;
    }

    @Nullable PendingInjection getPendingInjection() {
        return pendingInjection;
    }

    /**
     * The bytes each row store pins at most in place of its share, see {@link #setPinShare}, or -1 for its share.
     */
    long getPinShare() {
        return pinShare;
    }

    @Nullable Runnable getReadAheadObserver() {
        return readAheadObserver;
    }

    @Nullable LongConsumer getRetainedCopyObserver() {
        return retainedCopyObserver;
    }

    @Nullable Runnable getStopWaitObserver() {
        return stopWaitObserver;
    }

    boolean isIntervalTemplateDeclined() {
        return isIntervalTemplateDeclined;
    }

    boolean isLaneOrderReversed() {
        return isLaneOrderReversed;
    }

    /**
     * Told of the work of generations: each plan generated, a sub-query's included, each JIT filter IR serialized and
     * each JIT filter compiled to native code, on the generating thread; and of each descriptor an execution
     * instantiates, before it builds its object, and each scan it builds, on the instantiating thread.
     */
    @TestOnly
    public interface CompileObserver {
        void onGenerate();

        /**
         * May throw, to fail the instantiation of an execution at that descriptor.
         */
        default void onInstantiate() {
        }

        void onJitCompile();

        void onJitSerialize();

        /**
         * Told of each aggregate call that the build of a GROUP BY, its grouping sets, a SAMPLE BY, their partial states
         * or a WINDOW JOIN step evaluates through its legacy function, as an aggregation whose calls do not all have
         * kernels does, see {@link BatchAggregateCompiler#isRouted}.
         */
        default void onLegacyAggregate() {
        }

        /**
         * Told of each window call that the build of a window evaluates through its legacy function, as a window whose
         * calls do not all have kernels does, see {@link BatchWindowCompiler#isRouted}.
         */
        default void onLegacyWindow() {
        }

        /**
         * Told of each overload a batch kernel selects as it compiles, which a described expression records once.
         */
        default void onOverloadSelection() {
        }

        /**
         * Told of each SAMPLE BY bucket stage a build builds, with {@code hasInputBuckets}: the stage reads the buckets
         * that the partial aggregates of a segment's drivers appended to its input rows, rather than computing them.
         */
        default void onSampleByBucket(boolean hasInputBuckets) {
        }

        /**
         * Told of each scan of a table, or of the frames of a table function, that an execution builds, before it builds
         * it, with the path the scan reads in and the reason the policy chose it, see {@link ReadPathPolicy}.
         */
        default void onScanBuild(ReadPathPolicy.Path path, ReadPathPolicy.Reason reason) {
        }

        /**
         * Told of each match of the symbol keys of a pattern that a filter computes as it opens; the filters of the
         * drivers of one segment share the keys the first one matches.
         */
        default void onSymbolKeyMatch() {
        }
    }

    /**
     * A wait {@link #setPendingInjection} injects.
     */
    @TestOnly
    @FunctionalInterface
    public interface PendingInjection {
        /**
         * Called before {@code stage} of {@code pipeline} runs, before the source read at -1 and before the consumer
         * at the stage count; before a step of a cursor's open with a null pipeline and {@link #OPEN_STEP}.
         */
        void beforeStep(@Nullable StageChain pipeline, TaskWait.Sink sink, int stage);
    }

    /**
     * What a test learns of each partition insertion of a hash build, see {@link #setPartitionObserver}.
     */
    @TestOnly
    @FunctionalInterface
    public interface PartitionObserver {
        /**
         * Called first by the insertion of {@code partition} of a build of {@code buildRows} rows, whose partitions
         * {@code tasks} tasks insert, as many at once.
         */
        void onInsert(long buildRows, int partition, int tasks);
    }
}
