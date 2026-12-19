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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.SingleColumnType;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.codegen.JoinKeyLayout;
import io.questdb.griffin.engine.table.ConcurrentTimeFrameCursorImpl;
import io.questdb.griffin.engine.table.HorizonJoinTimeFrameHelper;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.engine.join.AbstractAsOfJoinFastRecordCursor.scaleTimestamp;
import static io.questdb.griffin.engine.join.AbstractAsOfJoinFastRecordCursor.timestampScale;

/**
 * One driver's lookup of the rows of a {@link FrameTable} that master rows match: a time-frame cursor over the
 * table's frames, the lookup helper that searches them, see {@link HorizonJoinTimeFrameHelper}, the key cache of a
 * keyed lookup, the row ids of the matches, the gather that publishes their columns, and the symbol tables of the
 * table's columns that the driver reads values through. A lookup opens and releases its parts in one order, see
 * {@link #open} and {@link #release}. Its owner runs the searches of a step, see {@link #enterStep()}, and keeps the
 * algorithm that picks the timestamps: ASOF and LT, see {@link BatchFrameAsof}, or horizons, see
 * {@link HorizonFrameInput} and {@link BatchFilteredHorizonInput}. In a driver's pipeline under a memory limit, the
 * Parquet frames a lookup keeps decoded join the driver's reservation of decode pages, see
 * {@link BatchDriver.FrameAdmission}: the lookup keeps no more of them than its reservation leaves beside the pages of
 * a decode, and measures what they take, so the reservation bounds what they hold. The driver keeps them across its
 * morsels while their reservation fits, and the query takes them back between morsels when it needs the memory.
 */
final class FrameLookup implements QuietCloseable, SymbolTableSource {
    private final ConcurrentTimeFrameCursorImpl cursor;
    private final @Nullable Function filter;
    private final BatchFrameGather gather;
    private final SharedOpen.Hold<SqlExecutionContext> hold;
    private final @Nullable Function keyCheck;
    private final @Nullable Map keys;
    private final long masterScale;
    private final @Nullable RecordSink masterSink;
    private final DirectLongList matches = new DirectLongList(BatchRuntime.BATCH_ROW_COUNT, MemoryTag.NATIVE_DEFAULT, true);
    private final HorizonJoinTimeFrameHelper matcher;
    private final @Nullable RecordSink slaveSink;
    private final ObjList<SymbolTable> symbols = new ObjList<>();
    private final FrameTable table;
    private SqlExecutionCircuitBreaker breaker;
    // whether the decoded frames of the lookup are under its driver's frame pages until it releases them, see capFrames()
    private boolean isHoldingFrames;
    // whether the execution has a memory limit, under which a lookup of a driver admits its frames, see enterStep()
    private boolean isLimited;
    // the most bytes the decoded frames of the lookup took at once in this execution, see measureFrames()
    private long observedFrameBytes;
    // the runs of searches that started over at the start of the table in this execution, see beginRun()
    private long rewinds;
    private MemoryTracker tracker;

    /**
     * The lookup in {@code table} of the rows that master rows with timestamps of type {@code masterTimestampType}
     * match: by the keys of {@code layout}, which {@code masterSink} and {@code slaveSink} write, or by time alone when
     * null, among the rows {@code filter} selects, or all when null, for the master rows {@code keyCheck} accepts, or
     * all when null. A publish writes the table's columns that {@code mapping} selects, or all when null. Takes the
     * table and the functions, also when it fails to build.
     */
    FrameLookup(CairoConfiguration configuration, FrameTable table, int masterTimestampType, @Nullable Function filter,
                @Nullable Function keyCheck, @Nullable JoinKeyLayout layout, @Nullable IntList mapping,
                @Nullable RecordSink masterSink, @Nullable RecordSink slaveSink) {
        this.table = table;
        this.hold = table.newHold();
        this.filter = filter;
        this.keyCheck = keyCheck;
        this.masterSink = masterSink;
        this.slaveSink = slaveSink;
        try {
            final RecordMetadata metadata = table.getMetadata();
            final int slaveTimestampType = metadata.getColumnType(metadata.getTimestampIndex());
            masterScale = timestampScale(masterTimestampType, slaveTimestampType);
            cursor = new ConcurrentTimeFrameCursorImpl(configuration, metadata);
            cursor.getFrameMemoryPool().releaseUnreadFrames();
            matcher = HorizonJoinTimeFrameHelper.forBatchJoin(configuration, timestampScale(slaveTimestampType, masterTimestampType), filter,
                    layout != null ? layout.getKeyTypes() : null, keyCheck);
            keys = layout != null
                    ? HorizonJoinTimeFrameHelper.createKeyCache(configuration, layout.getKeyTypes(), new SingleColumnType(ColumnType.LONG), true)
                    : null;
            gather = new BatchFrameGather(metadata, mapping);
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
        }
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, filter);
        failure = Misc.freeBestEffort(failure, keyCheck);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, table));
    }

    @Override
    public SymbolTable getSymbolTable(int column) {
        return symbols.getQuick(column);
    }

    @Override
    public SymbolTable newSymbolTable(int column) {
        return table.newSymbolTable(column);
    }

    /**
     * Starts the run of searches for the timestamps in {@code [first, last]}, see
     * {@link HorizonJoinTimeFrameHelper#beginRun}: a run that starts at or above the last of the run before resumes its
     * searches and keeps its key cache.
     */
    void beginRun(long first, long last) {
        if (matcher.beginRun(first, last)) {
            rewinds++;
        }
    }

    /**
     * Keeps decoded at most {@code bytes} of the frames the lookup does not read now, see
     * {@link PageFrameMemoryPool#setParquetDecodeHint(ParquetDecodeHint, long)}: the frames its record and its frame
     * memory read stay decoded however much they take. The frames are under the frame pages of the lookup's driver from
     * now until {@link #releaseFrames()}.
     */
    void capFrames(long bytes) {
        cursor.getFrameMemoryPool().setParquetDecodeHint(ParquetDecodeHint.MONOTONIC, bytes);
        isHoldingFrames = true;
    }

    /**
     * Drops the first {@code count} matches, which the owner published, see {@link #publish}.
     */
    void dropMatches(int count) {
        final long size = matches.size() - count;
        Vect.memmove(matches.getAddress(), matches.getAddress() + ((long) count << 3), size << 3);
        matches.setPos(size);
    }

    /**
     * Starts a step of the owner, a call that runs searches, which {@link #exitStep()} ends: a keyed lookup gives back
     * the growth of its key cache to the rest of the query between steps, see
     * {@link HorizonJoinTimeFrameHelper#enterStep()}.
     */
    void enterStep() {
        if (isLimited && !isHoldingFrames && TaskWait.current() instanceof BatchDriver.FrameAdmission admission && !admission.admitFrames(this)) {
            // the driver waits for the pages of the frames, and the step starts again
            throw QueryPendingException.INSTANCE;
        }
        matcher.enterStep();
    }

    /**
     * Ends the step {@link #enterStep()} started: a lookup whose frames are under its driver's frame pages has the driver
     * measure what they take, see {@link BatchDriver.FrameAdmission#measureFrames}.
     */
    void exitStep() {
        matcher.exitStep();
        if (isHoldingFrames && TaskWait.current() instanceof BatchDriver.FrameAdmission admission) {
            admission.measureFrames(this);
        }
    }

    /**
     * The native bytes of the frames the lookup keeps decoded now, see {@link PageFrameMemoryPool#getCachedNativeBytes()}.
     */
    long getDecodedFrameBytes() {
        return cursor.getFrameMemoryPool().getCachedNativeBytes();
    }

    /**
     * The decompressed pages that the decode of a frame of the lookup holds while it decodes, see
     * {@link FrameTable#getDecodePageBytes}.
     */
    long getDecodePageBytes() {
        return table.getDecodePageBytes(cursor.getFrameMemoryPool());
    }

    /**
     * The most native bytes the decoded frames of a lookup of the table took at once in this execution, 0 before any
     * lookup measured them, see {@link #measureFrames()}.
     */
    long getFrameBytes() {
        return table.getFrameBytes();
    }

    /**
     * Whether a search started and has not ended, so that its next call resumes it.
     */
    boolean isMatching() {
        return matcher.isMatching();
    }

    /**
     * The row id of the match the last search that ended found, {@link io.questdb.std.Numbers#LONG_NULL} for none.
     */
    long matchRowId() {
        return matcher.getMatchRowId();
    }

    /**
     * The most native bytes the decoded frames of the lookup took at once since the last measure, which the lookups of
     * the table share as what the frames of one take, see {@link #getFrameBytes()}.
     */
    long measureFrames() {
        final long bytes = cursor.getFrameMemoryPool().takeCachedNativePeak();
        if (bytes > observedFrameBytes) {
            observedFrameBytes = bytes;
            table.observeFrameBytes(bytes);
        }
        return bytes;
    }

    /**
     * Opens the lookup for the execution of {@code context} over master rows whose symbols {@code master} serves.
     */
    void open(SymbolTableSource master, SqlExecutionContext context) throws SqlException {
        hold.attach(context);
        tracker = context.getMemoryTracker();
        isLimited = tracker != null && tracker.hasLimit();
        breaker = context.getCircuitBreaker();
        table.bind(cursor);
        final RecordMetadata metadata = table.getMetadata();
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            symbols.add(ColumnType.isSymbol(metadata.getColumnType(i)) ? table.newSymbolTable(i) : null);
        }
        gather.open(cursor.getFrameMemoryPool(), this, tracker);
        if (filter != null) {
            filter.init(this, context);
        }
        if (keyCheck != null) {
            keyCheck.init(master, context);
        }
        matches.setMemoryTracker(tracker);
        matches.reopen();
        if (keys != null) {
            keys.setMemoryTracker(tracker);
            keys.reopen();
        }
        // the helper reads a constant filter as it binds
        matcher.of(cursor, tracker);
        if (keys != null) {
            matcher.registerKeyCache(tracker, keys);
        }
    }

    /**
     * Publishes the matches from {@code lo} on, as many as {@code output} has rows, into its columns from
     * {@code column} on, and returns the column after them.
     */
    int publish(BatchView output, int column, int lo) {
        return gather.publish(matches, lo, output, column);
    }

    /**
     * Lets go of the decoded Parquet frames of the lookup once its driver lets go of them between morsels, see
     * {@link BatchDriver.FrameAdmission}: when its next morsel may not read them, when the query takes them back, on the
     * thread that needs the memory, or when the driver ends. Each search navigates to its frames before it reads them,
     * so the next one decodes them again.
     */
    void releaseFrames() {
        cursor.getFrameMemoryPool().releaseDecodedFrameBuffers();
        isHoldingFrames = false;
    }

    void readEvidence(ExchangeEvidence sink) {
        sink.addLookup(cursor.getFrameMemoryPool().getDecodeCount(), rewinds, matcher.getBackwardScanRows());
        if (keys != null) {
            sink.addKeyCache(matcher.getKeyPeak(), matcher.getKeyBytePeak(), matcher.getKeyLimit(), matcher.getKeyReclaims());
        }
    }

    Throwable release(@Nullable Throwable failure) {
        failure = Misc.freeBestEffort(failure, matches);
        // the lookup lets go of its key cache before the cache closes, so no reclaim closes it as well
        failure = Misc.freeBestEffort(failure, matcher);
        failure = Misc.freeBestEffort(failure, keys);
        failure = Misc.freeBestEffort(failure, gather);
        failure = Misc.freeBestEffort(failure, cursor);
        if (hold.isAttached()) {
            failure = Function.cursorClosed(failure, filter);
            failure = Function.cursorClosed(failure, keyCheck);
            failure = Misc.freeObjListIfCloseableBestEffort(failure, symbols);
            symbols.clear();
            failure = hold.detach(failure);
        }
        breaker = null;
        isHoldingFrames = false;
        isLimited = false;
        observedFrameBytes = 0;
        rewinds = 0;
        tracker = null;
        return failure;
    }

    int remainingBudget() {
        return matcher.getRemainingBudget();
    }

    /**
     * Starts the searches over, as {@link #open} left them: after a search failed, the state of the helper may not hold
     * for later timestamps.
     */
    void restart() {
        matcher.of(cursor, tracker);
    }

    /**
     * Rewinds the searches to the start of the table and empties the key cache, for a timestamp below the last.
     */
    void rewind() {
        matcher.toTop();
        // a reclaim may have closed the cache, which the next search reopens empty
        if (keys != null && keys.isOpen()) {
            keys.clear();
        }
    }

    /**
     * A master timestamp in the unit the searches compare.
     */
    long scaleMaster(long timestamp) {
        return scaleTimestamp(timestamp, masterScale);
    }

    void setMatch(int index, long rowId) {
        matches.set(index, rowId);
    }

    /**
     * Makes room for {@code count} matches, which {@link #setMatch} sets.
     */
    void sizeMatches(int count) {
        if (matches.getCapacity() < count) {
            matches.setCapacity(count);
        }
        matches.setPos(count);
    }

    /**
     * Runs the search for the latest row at or before {@code timestamp}, and not before {@code minTimestamp}, that
     * {@code master}'s keys match, within {@code budget} rows: true once it ended, see {@link #matchRowId()} and
     * {@link #remainingBudget()}, false when the budget ran out and the next call with the same arguments resumes it.
     */
    boolean stepMatch(long timestamp, long minTimestamp, int budget, Record master) {
        return matcher.stepMatch(timestamp, minTimestamp, budget, master, masterSink, slaveSink, keys, breaker);
    }
}
