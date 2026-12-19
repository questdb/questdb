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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.engine.join.AbstractAsOfJoinFastRecordCursor.scaleTimestamp;
import static io.questdb.griffin.engine.join.AbstractAsOfJoinFastRecordCursor.timestampScale;

final class BatchHorizonJoin extends HorizonStep implements BatchSource {
    private final BatchPipeline master;
    // the failure of a master read after rows of the window, which their output goes before
    private final AsyncQueryErrorState masterError = new AsyncQueryErrorState();
    private final SweepInput masterInput;
    private final BatchView output;

    BatchHorizonJoin(BatchPipeline master, RecordMetadata masterMetadata, LongList offsets, ObjList<? extends Input> slaves) throws SqlException {
        super(masterMetadata, offsets, slaves, null);
        this.master = master;
        this.masterInput = new SweepInput(master, -1, 1);
        this.output = BatchView.ofBatches(columnCount);
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, master);
        failure = closeStep(failure);
        Misc.free(output);
        Misc.free(masterInput);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public @Nullable BatchView next() {
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        while (true) {
            // a source returns rows, so the budget only bounds the work between circuit breaker checks
            while (!matchMore()) {
            }
            if (hasOutput()) {
                emit(output);
                return output;
            }
            if (!readStep()) {
                for (int i = 0, n = slaves.size(); i < n; i++) {
                    slaves.getQuick(i).stop();
                }
                return null;
            }
        }
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        final MemoryTracker memoryTracker = executionContext.getMemoryTracker();
        output.open(memoryTracker);
        masterInput.open();
        masterError.clear();
        master.beginOpen(open);
        openStep(master, open);
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        failure = releaseStep(master.release(failure));
        failure = output.release(failure);
        masterInput.release();
        return failure;
    }

    @Override
    public long reportedSize() {
        final long masterSize = master.reportedSize();
        return masterSize >= 0 && masterSize <= Long.MAX_VALUE / offsets.length ? masterSize * offsets.length : -1;
    }

    @Override
    public void finishRead() {
        master.finishRead();
        for (int i = 0, n = slaves.size(); i < n; i++) {
            slaves.getQuick(i).finishRead();
        }
    }

    @Override
    public void stop() {
        master.stop();
        for (int i = 0, n = slaves.size(); i < n; i++) {
            slaves.getQuick(i).stop();
        }
    }

    private static void reopen(DirectIntList list, @Nullable MemoryTracker memoryTracker) {
        list.setMemoryTracker(memoryTracker);
        list.reopen();
        list.clear();
    }

    private static void reopen(DirectLongList list, @Nullable MemoryTracker memoryTracker) {
        list.setMemoryTracker(memoryTracker);
        list.reopen();
        list.clear();
    }

    /**
     * Reads master rows into the window and begins a step over it, false once the master ended and the window has no
     * rows left. The window takes the rows of one master batch at a time, so that the step emits the rows they complete
     * before the read of the next batch, which can wait; a read that waits leaves the window as it was, and the call
     * is repeated.
     */
    private boolean readStep() {
        if (masterError.hasError()) {
            masterError.throwError();
        }
        // the window took rows of a batch this call read, whose output the step emits before the next read
        boolean hasTakenRows = false;
        while (true) {
            try {
                if (!masterInput.ensureRow(hasTakenRows)) {
                    break;
                }
            } catch (RuntimeException e) {
                BatchOperator.deferRowError(masterError, windowRowCount(), e);
                break;
            }
            final int rowCount = masterInput.rowCount();
            final int row = addRows(masterInput.batch(), masterInput.record(), masterInput.row());
            masterInput.advanceTo(row);
            if (row < rowCount) {
                break;
            }
            hasTakenRows = true;
        }
        if (windowRowCount() == 0) {
            return false;
        }
        beginStep(!masterInput.isDone() && !masterError.hasError());
        return true;
    }

    abstract static class Input implements QuietCloseable, SymbolTableSource {
        final int columnCount;
        private final ObjList<Function> openFunctions = new ObjList<>(2);

        Input(int columnCount) {
            this.columnCount = columnCount;
        }

        abstract void beginOpen(SymbolTableSource master, BatchOpen open) throws SqlException;

        final Throwable closeFunctions(@Nullable Throwable failure) {
            failure = Function.cursorClosed(failure, openFunctions);
            openFunctions.clear();
            return failure;
        }

        /**
         * Drops the matches of the first {@code rowCount} rows of the window, {@code horizonCount} horizons, which the
         * steps emitted, see {@link HorizonStep#dropEmittedRows()}.
         */
        abstract void drop(int rowCount, int horizonCount);

        final void initFunction(Function function, SymbolTableSource source, SqlExecutionContext context) throws SqlException {
            openFunctions.add(function);
            function.init(source, context);
        }

        /**
         * Starts a step of the input, a call of {@link HorizonStep#matchMore()}, which {@link #exitStep()} ends: a keyed
         * frame lookup gives back the growth of its key cache to the rest of the query between steps.
         */
        void enterStep() {
        }

        void exitStep() {
        }

        /**
         * Whether the input keeps the slave rows between the lowest horizon of a row of the window and the last horizon
         * of a step, which the offset span of the window's first row then bounds.
         */
        boolean isWindowed() {
            return false;
        }

        /**
         * Matches the horizon at {@code index} of row {@code row} of the window, whose master row the record of
         * {@link #prepare} is at, within {@code budget}: returns the budget left, or -1 when it ran out and the next
         * call with the same arguments resumes the match.
         */
        abstract int match(long horizon, int row, int index, int budget);

        int prefixEnd(int lo, int hi) {
            return hi;
        }

        /**
         * Prepares the input for a step that matches horizons in {@code [first, last]} of the window's {@code rowCount}
         * rows of {@code offsetCount} horizons each, the master rows the record reads. The input
         * keeps the matches of the horizons earlier steps matched, the lowest of which is at or above {@code cut}. A step
         * that resumes the sweep starts at or above the last horizon of the step before; any other starts the sweep
         * over. A read that pauses resumes on the next call with the same arguments.
         */
        abstract void prepare(long cut, long first, long last, BatchRecord masterRecord, int rowCount, int offsetCount);

        abstract int publish(BatchView output, int column, int horizonLo);

        void readEvidence(ExchangeEvidence sink) {
        }

        abstract Throwable release(@Nullable Throwable failure);

        void finishRead() {
        }

        abstract void stop();
    }

    static final class Slave extends Input {
        // the match of a horizon whose master row has no slot
        private static final long NO_MATCH = -1;
        // the slot of a master row whose key check fails, which no slave row matches
        private static final int NO_KEY = -2;
        // the slot of a master row whose key the slave rows read so far lack, see LatestRows.findSlot
        private static final int NO_SLOT = -1;
        private final @Nullable Function keyCheck;
        // the slave rows at or before the cut of the window, the latest of each key slot
        private final LatestRows latest;
        private final @Nullable Map map;
        private final long masterScale;
        private final @Nullable RecordSink masterSink;
        // per horizon of the window, the slave row it matches: 1 + the position of its window row, 0 for the latest row
        // of the master row's slot, NO_MATCH for none; a window row folded into the latest rows is its slot's latest. A
        // publish replaces the matches it maps with their handles
        private final DirectLongList matches = new DirectLongList(BatchRuntime.BATCH_ROW_COUNT, MemoryTag.NATIVE_DEFAULT, true);
        private final SweepInput input;
        private final BatchPipeline pipeline;
        // per master row of the window, the slot of its key, or NO_SLOT or NO_KEY
        private final DirectIntList rowSlots = new DirectIntList(BatchRuntime.BATCH_ROW_COUNT, MemoryTag.NATIVE_DEFAULT, true);
        private final @Nullable RecordSink slaveSink;
        // per slot, 1 + the window row the step's sweep last took for it, 0 for none
        private final DirectIntList stepRows = new DirectIntList(16, MemoryTag.NATIVE_DEFAULT, true);
        // the slave rows read after the cut of a step, from windowLo on: their handles, slots and timestamps; the
        // position of a window row counts the window rows of the execution before it
        private final DirectLongList windowRows = new DirectLongList(BatchRuntime.BATCH_ROW_COUNT, MemoryTag.NATIVE_DEFAULT, true);
        private final DirectIntList windowSlots = new DirectIntList(BatchRuntime.BATCH_ROW_COUNT, MemoryTag.NATIVE_DEFAULT, true);
        private final DirectLongList windowTimestamps = new DirectLongList(BatchRuntime.BATCH_ROW_COUNT, MemoryTag.NATIVE_DEFAULT, true);
        // a publish that waited for the rows it reads back replaced the matches of its horizons with their handles
        private boolean isPublishPending;
        private int offsetCount;
        // the keys of the map when the input found the slots of the master rows
        private long slottedKeys;
        // the window rows the step has swept end here
        private int sweep;
        // the position of the first row of the window lists
        private long windowBase;
        // the window rows before this one are folded into the latest rows
        private int windowLo;

        Slave(
                BatchPipeline pipeline,
                RecordMetadata metadata,
                int masterTimestampType,
                @Nullable Map map,
                @Nullable RecordSink masterSink,
                @Nullable RecordSink slaveSink,
                @Nullable Function keyCheck
        ) throws SqlException {
            super(metadata.getColumnCount());
            this.latest = LatestRows.of(metadata, pipeline);
            this.pipeline = pipeline;
            this.map = map;
            this.masterSink = masterSink;
            this.slaveSink = slaveSink;
            this.keyCheck = keyCheck;
            final int timestampIndex = metadata.getTimestampIndex();
            final int type = metadata.getColumnType(timestampIndex);
            this.masterScale = timestampScale(masterTimestampType, type);
            this.input = new SweepInput(pipeline, timestampIndex, timestampScale(type, masterTimestampType));
        }

        @Override
        public void close() {
            Throwable failure = release(null);
            failure = Misc.freeBestEffort(failure, pipeline);
            failure = Misc.freeBestEffort(failure, keyCheck);
            Misc.free(latest);
            Misc.free(input);
            CairoException.rethrowCleanupFailure(failure);
        }

        @Override
        public SymbolTable getSymbolTable(int column) {
            return pipeline.getSymbolTable(column);
        }

        @Override
        public SymbolTable newSymbolTable(int column) {
            return pipeline.newSymbolTable(column);
        }

        @Override
        void finishRead() {
            pipeline.finishRead();
        }

        @Override
        boolean isWindowed() {
            return true;
        }

        @Override
        void stop() {
            pipeline.stop();
        }

        private static void dropFirst(DirectLongList list, int count) {
            final long size = list.size() - count;
            Vect.memmove(list.getAddress(), list.getAddress() + ((long) count << 3), size << 3);
            list.setPos(size);
        }

        /**
         * Appends rows {@code [rowLo, rowHi)} of the batch to the window.
         */
        private void append(int rowLo, int rowHi) {
            latest.append(input.batch(), rowLo, rowHi, windowRows);
            for (int row = rowLo; row < rowHi; row++) {
                windowTimestamps.add(input.timestamp(row));
                windowSlots.add(map == null ? 0 : LatestRows.slotOf(map, input.record().at(row), slaveSink));
            }
        }

        /**
         * Compacts the copied latest rows, which keep the rows of the window, once superseded rows outnumber them.
         */
        private void compactIfDue() {
            if (latest.isCompactionDue((int) windowRows.size() - windowLo)) {
                latest.compact(windowRows, windowLo);
            }
        }

        private int lookupSlot(BatchRecord masterRecord) {
            if (keyCheck != null && !keyCheck.getBool(masterRecord)) {
                return NO_KEY;
            }
            return map == null ? 0 : LatestRows.findSlot(map, masterRecord, masterSink);
        }

        /**
         * Drops the folded rows of the window once they outnumber its other rows and a batch.
         */
        private void shedWindow() {
            final int live = (int) windowRows.size() - windowLo;
            if (windowLo > Math.max(live, BatchRuntime.BATCH_ROW_COUNT)) {
                Vect.memmove(windowRows.getAddress(), windowRows.getAddress() + ((long) windowLo << 3), (long) live << 3);
                Vect.memmove(windowTimestamps.getAddress(), windowTimestamps.getAddress() + ((long) windowLo << 3), (long) live << 3);
                Vect.memmove(windowSlots.getAddress(), windowSlots.getAddress() + ((long) windowLo << 2), (long) live << 2);
                windowRows.setPos(live);
                windowTimestamps.setPos(live);
                windowSlots.setPos(live);
                windowBase += windowLo;
                windowLo = 0;
            }
        }

        @Override
        void beginOpen(SymbolTableSource master, BatchOpen open) throws SqlException {
            final MemoryTracker memoryTracker = open.getExecutionContext().getMemoryTracker();
            reopen(matches, memoryTracker);
            reopen(rowSlots, memoryTracker);
            reopen(stepRows, memoryTracker);
            reopen(windowRows, memoryTracker);
            reopen(windowSlots, memoryTracker);
            reopen(windowTimestamps, memoryTracker);
            if (map != null) {
                map.setMemoryTracker(memoryTracker);
                map.reopen();
            }
            isPublishPending = false;
            slottedKeys = -1;
            sweep = 0;
            windowBase = 0;
            windowLo = 0;
            input.open();
            pipeline.beginOpen(open);
            open.then(next -> latest.open(next.getExecutionContext()));
            if (keyCheck != null) {
                open.then(next -> initFunction(keyCheck, master, next.getExecutionContext()));
            }
        }

        @Override
        void drop(int rowCount, int horizonCount) {
            final long slots = rowSlots.size() - rowCount;
            Vect.memmove(rowSlots.getAddress(), rowSlots.getAddress() + ((long) rowCount << 2), slots << 2);
            rowSlots.setPos(slots);
            dropFirst(matches, horizonCount);
        }

        @Override
        int match(long horizon, int row, int index, int budget) {
            final long target = scaleTimestamp(horizon, masterScale);
            final int size = (int) windowTimestamps.size();
            while (sweep < size && windowTimestamps.get(sweep) <= target) {
                if (budget-- == 0) {
                    return -1;
                }
                stepRows.set(windowSlots.get(sweep), sweep + 1);
                sweep++;
            }
            assert row < rowSlots.size();
            final int slot = rowSlots.get(row);
            if (slot < 0) {
                matches.set(index, NO_MATCH);
            } else {
                final int stepRow = stepRows.get(slot);
                matches.set(index, stepRow == 0 ? 0 : windowBase + stepRow);
            }
            return budget;
        }

        @Override
        void prepare(long cut, long first, long last, BatchRecord masterRecord, int rowCount, int offsetCount) {
            this.offsetCount = offsetCount;
            final long cutTimestamp = scaleTimestamp(cut, masterScale);
            final long hi = scaleTimestamp(last, masterScale);
            // the slots the previous step swept; a read that pauses calls again with nothing swept
            for (int i = windowLo; i < sweep; i++) {
                stepRows.set(windowSlots.get(i), 0);
            }
            for (final int size = (int) windowTimestamps.size(); windowLo < size && windowTimestamps.get(windowLo) <= cutTimestamp; windowLo++) {
                latest.set(windowSlots.get(windowLo), windowRows.get(windowLo));
            }
            shedWindow();
            sweep = windowLo;
            compactIfDue();
            while (input.ensureRow(false)) {
                final int batchRowCount = input.rowCount();
                final int batchRow = input.row();
                int rowHi = batchRow;
                while (rowHi < batchRowCount && input.timestamp(rowHi) <= cutTimestamp) {
                    rowHi++;
                }
                if (rowHi > batchRow) {
                    // a row of the window lies after the cut, and so do the rows read after it
                    assert windowLo == windowRows.size();
                    latest.upsert(input.batch(), input.record(), batchRow, rowHi, map, slaveSink, null);
                    input.advanceTo(rowHi);
                }
                if (rowHi < batchRowCount) {
                    final int windowFirst = rowHi;
                    while (rowHi < batchRowCount && input.timestamp(rowHi) <= hi) {
                        rowHi++;
                    }
                    if (rowHi > windowFirst) {
                        append(windowFirst, rowHi);
                        input.advanceTo(rowHi);
                    }
                    if (rowHi < batchRowCount) {
                        break;
                    }
                }
                compactIfDue();
            }
            final long keyCount = map == null ? 1 : map.size();
            while (stepRows.size() < keyCount) {
                stepRows.add(0);
            }
            if (keyCount != slottedKeys) {
                // the key of a master row of an earlier step may have arrived
                for (int row = 0, n = (int) rowSlots.size(); row < n; row++) {
                    if (rowSlots.get(row) == NO_SLOT) {
                        masterRecord.setRow(row);
                        rowSlots.set(row, lookupSlot(masterRecord));
                    }
                }
                slottedKeys = keyCount;
            }
            for (int row = (int) rowSlots.size(); row < rowCount; row++) {
                masterRecord.setRow(row);
                rowSlots.add(lookupSlot(masterRecord));
            }
            final long horizonCount = (long) rowCount * offsetCount;
            if (matches.getCapacity() < horizonCount) {
                matches.setCapacity(horizonCount);
            }
            matches.setPos(horizonCount);
        }

        /**
         * Publishes the matches of the output's rows through index lists that no other input of the output and none
         * of the master columns, whose lists precede the inputs' columns, take: twice the first column and the next.
         */
        @Override
        int publish(BatchView output, int column, int horizonLo) {
            final int count = output.getRowCount();
            if (isPublishPending) {
                // the step emits the same rows again, whose matches hold their handles already
                latest.publish(matches, horizonLo, count, output, column, 2 * column);
                isPublishPending = false;
                return column + columnCount;
            }
            final long windowStart = windowBase + windowLo;
            int row = horizonLo / offsetCount;
            int offset = horizonLo - row * offsetCount;
            for (int index = horizonLo, hi = horizonLo + count; index < hi; index++) {
                final long match = matches.get(index);
                final long handle;
                if (match == NO_MATCH) {
                    handle = LatestRows.NULL_ROW;
                } else if (match > windowStart) {
                    handle = windowRows.get(match - 1 - windowBase);
                } else {
                    // a horizon whose master row had a slot keeps it
                    final int slot = rowSlots.get(row);
                    assert slot >= 0;
                    handle = latest.get(slot);
                }
                matches.set(index, handle);
                if (++offset == offsetCount) {
                    offset = 0;
                    row++;
                }
            }
            isPublishPending = true;
            latest.publish(matches, horizonLo, count, output, column, 2 * column);
            isPublishPending = false;
            return column + columnCount;
        }

        @Override
        void readEvidence(ExchangeEvidence sink) {
            latest.readEvidence(sink);
        }

        @Override
        Throwable release(@Nullable Throwable failure) {
            failure = pipeline.release(failure);
            failure = latest.release(failure);
            Misc.free(map);
            failure = closeFunctions(failure);
            matches.close();
            rowSlots.close();
            stepRows.close();
            windowRows.close();
            windowSlots.close();
            windowTimestamps.close();
            input.release();
            return failure;
        }
    }
}
