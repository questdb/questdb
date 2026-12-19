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
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapRecord;
import io.questdb.cairo.map.MapRecordCursor;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.join.JoinSymbolTableSource;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.engine.join.AbstractAsOfJoinFastRecordCursor.nullSlaveTimestamp;
import static io.questdb.griffin.engine.join.AbstractAsOfJoinFastRecordCursor.timestampScale;
import static io.questdb.griffin.engine.join.AsyncWindowJoinRecordCursorFactory.subtractSaturating;

/**
 * ASOF or LT JOIN of two subplans in ascending timestamp order, master columns first: one sweep keeps a locator of the
 * latest slave row of each key at or before the master row, before it for LT, see {@link LatestRows}, and emits each
 * master row with it, or NULL-extended without one or when the row is older than the tolerance. Of slave rows with one
 * timestamp, the last read wins. Timestamps of different precision compare in nanoseconds. With a tolerance, the sweep
 * skips the slave rows older than it and evicts the keys whose latest row it has passed, so it keeps the keys of one
 * tolerance.
 */
public final class BatchAsofJoin implements BatchSource {
    // the errors of the slots whose latest row failed to project, which the master rows that would join it raise
    private final CandidateErrors candidateErrors = new CandidateErrors();
    private final AsyncQueryErrorState error = new AsyncQueryErrorState();
    private final boolean isLt;
    private final @Nullable Function keyCheck;
    private final LatestRows latest;
    // with a tolerance, the timestamp of the latest row of each slot
    private final DirectLongList latestTimestamps = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT, true);
    private final BatchPipeline master;
    private final int masterColumnCount;
    private final SweepInput masterInput;
    private final @Nullable RecordSink masterSink;
    private final BatchView output;
    private final BatchPipeline slave;
    private final SweepInput slaveInput;
    // the latest rows the next output publishes, one per master row
    private final DirectLongList slaveRows = new DirectLongList(BatchRuntime.BATCH_ROW_COUNT, MemoryTag.NATIVE_DEFAULT, true);
    private final @Nullable RecordSink slaveSink;
    private final DirectIntList slotMap = new DirectIntList(16, MemoryTag.NATIVE_DEFAULT, true);
    private final JoinSymbolTableSource symbols;
    private final long tolerance;
    // the slots of the rows an upsert appended
    private final DirectIntList upsertSlots = new DirectIntList(BatchRuntime.BATCH_ROW_COUNT, MemoryTag.NATIVE_DEFAULT, true);
    private SqlExecutionCircuitBreaker circuitBreaker;
    // receives the keys an eviction keeps and then swaps roles with the map
    private @Nullable Map evictionMap;
    private long evictionSize;
    private boolean hasMasterTimestamp;
    // the master rows of the output whose slave rows a read back that waited publishes again, see pendingBatch
    private boolean isPublishPending;
    private boolean isSlaveRead;
    private boolean keyCheckStarted;
    private long masterTimestamp;
    private @Nullable Map map;
    // the master batch, and its rows, of the output pending a read back of its slave rows
    private @Nullable BatchView pendingBatch;
    private int pendingRowHi;
    private int pendingRowLo;

    /**
     * Takes the pipelines, the map, which keys the slave rows by the sinks or is null without keys, and the key check,
     * a predicate over the master row that its keys can match. {@code tolerance}: in the units of the more precise
     * timestamp, or {@link Numbers#LONG_NULL}. {@code evictionMap}, an empty map of the same layout as {@code map},
     * receives the keys an eviction keeps; null without keys or tolerance.
     */
    BatchAsofJoin(
            BatchPipeline master,
            BatchPipeline slave,
            RecordMetadata masterMetadata,
            RecordMetadata slaveMetadata,
            boolean isLt,
            @Nullable Map map,
            @Nullable Map evictionMap,
            @Nullable RecordSink masterSink,
            @Nullable RecordSink slaveSink,
            @Nullable Function keyCheck,
            long tolerance
    ) throws SqlException {
        assert evictionMap == null || map != null && tolerance != Numbers.LONG_NULL;
        this.latest = LatestRows.of(slaveMetadata, slave);
        this.master = master;
        this.slave = slave;
        this.isLt = isLt;
        this.map = map;
        this.evictionMap = evictionMap;
        this.masterSink = masterSink;
        this.slaveSink = slaveSink;
        this.keyCheck = keyCheck;
        this.tolerance = tolerance;
        this.masterColumnCount = masterMetadata.getColumnCount();
        final int masterTimestampIndex = masterMetadata.getTimestampIndex();
        final int slaveTimestampIndex = slaveMetadata.getTimestampIndex();
        final int masterType = masterMetadata.getColumnType(masterTimestampIndex);
        final int slaveType = slaveMetadata.getColumnType(slaveTimestampIndex);
        this.masterInput = new SweepInput(master, masterTimestampIndex, timestampScale(masterType, slaveType));
        this.slaveInput = new SweepInput(slave, slaveTimestampIndex, timestampScale(slaveType, masterType));
        this.symbols = new JoinSymbolTableSource(masterColumnCount);
        symbols.of(master, slave);
        this.output = BatchView.ofBatches(masterColumnCount + slaveMetadata.getColumnCount());
    }

    @Override
    public long calculateSize() {
        return master.calculateSize();
    }

    @Override
    public long reportedSize() {
        return master.reportedSize();
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, master);
        failure = Misc.freeBestEffort(failure, slave);
        failure = Misc.freeBestEffort(failure, keyCheck);
        Misc.free(latest);
        Misc.free(latestTimestamps);
        Misc.free(slaveRows);
        Misc.free(slotMap);
        Misc.free(upsertSlots);
        Misc.free(output);
        Misc.free(masterInput);
        Misc.free(slaveInput);
        Misc.free(candidateErrors);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return symbols.getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return symbols.newSymbolTable(columnIndex);
    }

    @Override
    public void readEvidence(ExchangeEvidence sink) {
        latest.readEvidence(sink);
    }

    @Override
    public @Nullable BatchView next() {
        if (isPublishPending) {
            // the master input reads its batch until the next call, which publishes the same rows again
            publish(pendingBatch, pendingRowLo, pendingRowHi);
            return output;
        }
        if (error.hasError()) {
            error.throwError();
        }
        // the previous output no longer maps the copies
        if (isCompactionDue()) {
            compact();
        }
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        if (!masterInput.ensureRow(false)) {
            slave.stop();
            return null;
        }
        slaveRows.clear();
        // the output reads the batch until the next call
        final BatchView batch = masterInput.batch();
        final BatchRecord masterRecord = masterInput.record();
        final int rowLo = masterInput.row();
        final int rowCount = masterInput.rowCount();
        // a batch holds rows, and the first row of an output never waits for a compaction
        try {
            do {
                final int row = masterInput.row();
                masterRecord.setRow(row);
                if (!hasMasterTimestamp) {
                    masterTimestamp = masterInput.timestamp(row);
                    hasMasterTimestamp = true;
                }
                if (!advance(masterTimestamp, row > rowLo)) {
                    break;
                }
                slaveRows.add(match(masterRecord, masterTimestamp));
                hasMasterTimestamp = false;
                masterInput.advance();
            } while (masterInput.row() < rowCount);
        } catch (RuntimeException e) {
            BatchOperator.deferRowError(error, masterInput.row() - rowLo, e);
        }
        publish(batch, rowLo, masterInput.row());
        return output;
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        circuitBreaker = executionContext.getCircuitBreaker();
        final MemoryTracker memoryTracker = executionContext.getMemoryTracker();
        output.open(memoryTracker);
        latestTimestamps.setMemoryTracker(memoryTracker);
        latestTimestamps.reopen();
        latestTimestamps.clear();
        upsertSlots.setMemoryTracker(memoryTracker);
        upsertSlots.reopen();
        slaveRows.setMemoryTracker(memoryTracker);
        slaveRows.reopen();
        candidateErrors.open(memoryTracker);
        if (map != null) {
            map.setMemoryTracker(memoryTracker);
            map.reopen();
        }
        if (evictionMap != null) {
            evictionMap.setMemoryTracker(memoryTracker);
            evictionMap.reopen();
            slotMap.setMemoryTracker(memoryTracker);
            slotMap.reopen();
        }
        master.beginOpen(open);
        open.then(slave::beginOpen);
        open.then(this::openAfterInputs);
    }

    private void openAfterInputs(BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        latest.open(executionContext);
        if (keyCheck != null) {
            keyCheckStarted = true;
            keyCheck.init(master, executionContext);
        }
        masterInput.open();
        slaveInput.open();
        isSlaveRead = false;
        hasMasterTimestamp = false;
        isPublishPending = false;
        pendingBatch = null;
        masterTimestamp = Long.MIN_VALUE;
        evictionSize = BatchRuntime.BATCH_ROW_COUNT;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        candidateErrors.close();
        error.clear();
        failure = master.release(failure);
        failure = slave.release(failure);
        output.release();
        failure = latest.release(failure);
        latestTimestamps.close();
        upsertSlots.close();
        slaveRows.close();
        failure = Misc.freeBestEffort(failure, map);
        failure = Misc.freeBestEffort(failure, evictionMap);
        slotMap.close();
        if (keyCheckStarted) {
            keyCheckStarted = false;
            failure = Function.cursorClosed(failure, keyCheck);
        }
        masterInput.release();
        slaveInput.release();
        pendingBatch = null;
        return failure;
    }

    @Override
    public void finishRead() {
        master.finishRead();
        slave.finishRead();
    }

    /**
     * A master row joins one output row, so the master takes the rows the consumer still reads.
     */
    @Override
    public void demand(long rows) {
        master.demand(rows);
    }

    @Override
    public void stop() {
        master.stop();
        slave.stop();
    }

    /**
     * Keeps the slave rows at or before {@code timestamp}, before it for LT, as the latest of their keys. Returns false
     * without reading on when the output maps some rows and the slave must read, or compact its rows: the output goes
     * first.
     */
    private boolean advance(long timestamp, boolean isOutputMapped) {
        while (true) {
            if (!slaveInput.ensureRow(isOutputMapped)) {
                return slaveInput.isDone();
            }
            if (!isSlaveRead) {
                isSlaveRead = true;
                if (slaveInput.timestamp(0) == Numbers.LONG_NULL) {
                    throw nullSlaveTimestamp();
                }
            }
            final int rowCount = slaveInput.rowCount();
            final int first = slaveInput.row();
            int rowHi = first;
            while (rowHi < rowCount && isMatchable(slaveInput.timestamp(rowHi), timestamp)) {
                rowHi++;
            }
            if (rowHi > first) {
                int rowLo = first;
                if (tolerance != Numbers.LONG_NULL) {
                    // no later master row matches a row older than the tolerance of this one
                    final long minTimestamp = subtractSaturating(timestamp, tolerance);
                    while (rowLo < rowHi && slaveInput.timestamp(rowLo) < minTimestamp) {
                        rowLo++;
                    }
                }
                if (rowHi > rowLo) {
                    upsert(rowLo, rowHi);
                }
                slaveInput.advanceTo(rowHi);
            }
            if (rowHi < rowCount) {
                return true;
            }
            if (isCompactionDue()) {
                if (isOutputMapped) {
                    return false;
                }
                compact();
            }
        }
    }

    /**
     * Drops the superseded rows and, once the keys have doubled since the last eviction, the keys whose latest row
     * the tolerance of the current master row has passed. No output may map the rows.
     */
    private void compact() {
        if (isEvictionDue()) {
            evict(subtractSaturating(masterTimestamp, tolerance));
        } else {
            latest.compact();
        }
    }

    /**
     * Keeps the keys whose latest row, or deferred error, is at or after {@code minTimestamp}: copies them to the
     * eviction map under dense slots in their slot order, swaps the maps, and compacts the rows to the slots kept.
     */
    private void evict(long minTimestamp) {
        assert map != null && evictionMap != null && evictionMap.size() == 0;
        slotMap.clear();
        int kept = 0;
        for (int slot = 0, n = (int) map.size(); slot < n; slot++) {
            // a slot holds a row or, while its latest row failed to project, that row's error
            final int candidate = candidateErrors.entryOf(slot);
            final long timestamp = candidate >= 0 ? candidateErrors.timestamp(candidate) : latestTimestamp(slot);
            slotMap.add(timestamp >= minTimestamp ? kept++ : -1);
        }
        final MapRecordCursor cursor = map.getCursor();
        final MapRecord record = map.getRecord();
        while (cursor.hasNext()) {
            final int slot = slotMap.get(record.getValue().getInt(0));
            if (slot >= 0) {
                final MapKey key = evictionMap.withKey();
                record.copyToKey(key);
                key.createValue(record.keyHashCode()).putInt(0, slot);
            }
        }
        map.clear();
        final Map evicted = map;
        map = evictionMap;
        evictionMap = evicted;
        latest.compact(slotMap);
        for (int slot = 0, n = (int) slotMap.size(); slot < n; slot++) {
            final int target = slotMap.get(slot);
            if (target >= 0) {
                latestTimestamps.set(target, latestTimestamps.get(slot));
            }
        }
        latestTimestamps.setPos(kept);
        candidateErrors.compact(slotMap);
        evictionSize = Math.max(2 * map.size(), BatchRuntime.BATCH_ROW_COUNT);
    }

    private long latestTimestamp(int slot) {
        assert latest.get(slot) != LatestRows.NULL_ROW;
        return latestTimestamps.get(slot);
    }

    private boolean isCompactionDue() {
        return latest.isCompactionDue() || isEvictionDue();
    }

    private boolean isEvictionDue() {
        return evictionMap != null && map.size() >= evictionSize;
    }

    private boolean isMatchable(long slaveTimestamp, long masterTimestamp) {
        return isLt ? slaveTimestamp < masterTimestamp : slaveTimestamp <= masterTimestamp;
    }

    /**
     * The row of the latest rows that the master row joins: the latest of its key, or the NULL row.
     */
    private long match(BatchRecord masterRecord, long timestamp) {
        if (keyCheck != null && !keyCheck.getBool(masterRecord)) {
            return LatestRows.NULL_ROW;
        }
        int slot = 0;
        if (map != null) {
            slot = LatestRows.findSlot(map, masterRecord, masterSink);
            if (slot < 0) {
                return LatestRows.NULL_ROW;
            }
        }
        final int candidate = candidateErrors.entryOf(slot);
        if (candidate >= 0) {
            if (tolerance == Numbers.LONG_NULL || candidateErrors.timestamp(candidate) >= timestamp - tolerance) {
                candidateErrors.throwError(candidate);
            }
            return LatestRows.NULL_ROW;
        }
        final long row = latest.get(slot);
        if (row == LatestRows.NULL_ROW || tolerance == Numbers.LONG_NULL) {
            return row;
        }
        return latestTimestamp(slot) >= timestamp - tolerance ? row : LatestRows.NULL_ROW;
    }

    /**
     * Publishes master rows {@code [rowLo, rowHi)} of {@code masterBatch} with their slave rows. A read back of the slave
     * rows that waits leaves the output pending, and the next call publishes the same rows again.
     */
    private void publish(BatchView masterBatch, int rowLo, int rowHi) {
        isPublishPending = true;
        pendingBatch = masterBatch;
        pendingRowLo = rowLo;
        pendingRowHi = rowHi;
        for (int i = 0; i < masterColumnCount; i++) {
            output.getColumn(i).copyFrom(masterBatch.getColumn(i), rowLo);
        }
        latest.publish(slaveRows, 0, (int) slaveRows.size(), output, masterColumnCount, 1);
        output.setRowCount(rowHi - rowLo);
        isPublishPending = false;
        pendingBatch = null;
    }

    /**
     * Keeps slave rows {@code [rowLo, rowHi)} as the latest of their keys, the later row of a key replacing the
     * earlier; without keys, only the last row. A deferred projection runs for every row, in order, and a row whose
     * projection fails leaves its error to the master rows that would join it.
     */
    private void upsert(int rowLo, int rowHi) {
        final BatchView batch = slaveInput.batch();
        final BatchRecord record = slaveInput.record();
        if (batch.deferredProjection != null) {
            for (int row = rowLo; row < rowHi; row++) {
                final int slot = map == null ? 0 : LatestRows.slotOf(map, record.at(row), slaveSink);
                final long latestRow;
                try {
                    latestRow = latest.append(batch, row);
                } catch (RuntimeException e) {
                    candidateErrors.put(slot, slaveInput.timestamp(row), e);
                    continue;
                }
                latest.set(slot, latestRow);
                setLatestTimestamp(slot, row);
                candidateErrors.remove(slot);
            }
            return;
        }
        upsertSlots.clear();
        latest.upsert(batch, record, rowLo, rowHi, map, slaveSink, upsertSlots);
        if (tolerance != Numbers.LONG_NULL) {
            for (int i = 0, n = (int) upsertSlots.size(), row = rowHi - n; i < n; i++, row++) {
                setLatestTimestamp(upsertSlots.get(i), row);
            }
        }
    }

    /**
     * Records the timestamp of slave row {@code row}, the latest of {@code slot}, which a tolerance reads.
     */
    private void setLatestTimestamp(int slot, int row) {
        if (tolerance != Numbers.LONG_NULL) {
            while (latestTimestamps.size() <= slot) {
                latestTimestamps.add(Long.MIN_VALUE);
            }
            latestTimestamps.set(slot, slaveInput.timestamp(row));
        }
    }

    /**
     * The errors of the slots whose latest slave row failed to project, each with the timestamp of that row, as an
     * entry per slot. The entries keep their error states for later executions, so a row that fails allocates nothing
     * once the states its slots need exist, and an eviction compacts them in place.
     */
    private static final class CandidateErrors implements QuietCloseable {
        // per slot that has an entry, the entry
        private final IntIntHashMap entries = new IntIntHashMap();
        // per entry: its slot, the timestamp of the row that failed and the row's error
        private final IntList slots = new IntList();
        private final ObjList<AsyncQueryErrorState> states = new ObjList<>();
        private final DirectLongList timestamps = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT, true);

        @Override
        public void close() {
            // the states stay for the next execution, without the failures of this one
            for (int i = 0, n = states.size(); i < n; i++) {
                states.getQuick(i).clear();
            }
            entries.clear();
            slots.clear();
            timestamps.close();
        }

        /**
         * Keeps the entries of the slots {@code slotMap} keeps, under their new slots, in their order.
         */
        void compact(DirectIntList slotMap) {
            entries.clear();
            int kept = 0;
            for (int entry = 0, n = slots.size(); entry < n; entry++) {
                final int slot = slotMap.get(slots.getQuick(entry));
                if (slot >= 0) {
                    move(entry, kept);
                    slots.setQuick(kept, slot);
                    entries.put(slot, kept++);
                }
            }
            slots.setPos(kept);
            timestamps.setPos(kept);
        }

        /**
         * The entry of {@code slot}, or -1 while its latest row projected.
         */
        int entryOf(int slot) {
            return slots.size() > 0 ? entries.get(slot) : -1;
        }

        void open(@Nullable MemoryTracker memoryTracker) {
            timestamps.setMemoryTracker(memoryTracker);
            timestamps.reopen();
            timestamps.clear();
            entries.clear();
            slots.clear();
        }

        /**
         * Records that the latest row of {@code slot}, of {@code timestamp}, failed with {@code failure}, a row error;
         * any other failure is thrown and nothing is recorded.
         */
        void put(int slot, long timestamp, RuntimeException failure) {
            int entry = entryOf(slot);
            final boolean isNew = entry < 0;
            if (isNew) {
                entry = slots.size();
                if (states.size() == entry) {
                    states.add(new AsyncQueryErrorState());
                }
            }
            BatchOperator.deferRowError(states.getQuick(entry), 1, failure);
            if (isNew) {
                entries.put(slot, entry);
                slots.add(slot);
                timestamps.add(timestamp);
            } else {
                timestamps.set(entry, timestamp);
            }
        }

        /**
         * Drops the entry of {@code slot}, if any, whose latest row projected; the last entry takes its place.
         */
        void remove(int slot) {
            final int entry = entryOf(slot);
            if (entry >= 0) {
                entries.remove(slot);
                final int last = slots.size() - 1;
                if (entry < last) {
                    final int lastSlot = slots.getQuick(last);
                    move(last, entry);
                    slots.setQuick(entry, lastSlot);
                    entries.put(lastSlot, entry);
                }
                slots.setPos(last);
                timestamps.setPos(last);
            }
        }

        void throwError(int entry) {
            states.getQuick(entry).throwError();
        }

        long timestamp(int entry) {
            return timestamps.get(entry);
        }

        /**
         * Moves the timestamp and the error state of entry {@code from} to entry {@code to}, whose state takes the
         * place of {@code from}'s for reuse.
         */
        private void move(int from, int to) {
            if (from != to) {
                timestamps.set(to, timestamps.get(from));
                final AsyncQueryErrorState state = states.getQuick(to);
                states.setQuick(to, states.getQuick(from));
                states.setQuick(from, state);
            }
        }
    }
}
