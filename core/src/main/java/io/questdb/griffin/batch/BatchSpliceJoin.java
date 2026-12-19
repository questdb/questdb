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
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.join.JoinSymbolTableSource;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.engine.join.AbstractAsOfJoinFastRecordCursor.timestampScale;

/**
 * SPLICE JOIN of two subplans in ascending timestamp order, master columns first: emits the rows of each key as a
 * splice join of only that key's rows would — in timestamp order, each row with the newest emitted row of the other
 * input that has its key, or NULL, and at a timestamp both sides hold, the n-th master row of a key pairs with the
 * n-th slave row of that key while rows past the shorter run pair with the last row of the other run. Each side keeps
 * the rows it emitted and may pair again, the scan row id of each over a table scan, see {@link LatestRows}, and reads
 * their values when it publishes them.
 */
public final class BatchSpliceJoin implements BatchSource {
    // an entry of pendingMasters: the row handle of a master row, NULL_ROW once a slave row took it, the next entry of
    // its key's queue, and the slot of its key
    private static final int ENTRY_NEXT = 1;
    private static final int ENTRY_SIZE = 3;
    private static final int ENTRY_SLOT = 2;
    private static final int KEY_QUEUES_CAPACITY = 64;
    private static final int PENDING_MASTERS_CAPACITY = 48;
    // the queue state of a key slot in keyQueues: the open timestamp group id, head entry and tail entry
    private static final int QUEUE_GROUP = 0;
    private static final int QUEUE_HEAD = 1;
    private static final int QUEUE_SIZE = 3;
    private static final int QUEUE_TAIL = 2;
    private final AsyncQueryErrorState error = new AsyncQueryErrorState();
    private final DirectLongList keyQueues = new DirectLongList(KEY_QUEUES_CAPACITY, MemoryTag.NATIVE_JOIN_MAP, true);
    private final @Nullable Map map;
    private final BatchPipeline master;
    private final int masterColumnCount;
    private final SweepInput masterInput;
    private final LatestRows masterLatest;
    // the rows of each input the next output publishes, by their handles among the input's latest rows
    private final DirectLongList masterPublished = new DirectLongList(BatchRuntime.BATCH_ROW_COUNT, MemoryTag.NATIVE_DEFAULT, true);
    private final @Nullable RecordSink masterSink;
    private final BatchView output;
    private final DirectLongList pendingMasters = new DirectLongList(PENDING_MASTERS_CAPACITY, MemoryTag.NATIVE_JOIN_MAP, true);
    private final BatchPipeline slave;
    private final SweepInput slaveInput;
    private final LatestRows slaveLatest;
    private final DirectLongList slavePublished = new DirectLongList(BatchRuntime.BATCH_ROW_COUNT, MemoryTag.NATIVE_DEFAULT, true);
    private final @Nullable RecordSink slaveSink;
    private final JoinSymbolTableSource symbols;
    private SqlExecutionCircuitBreaker circuitBreaker;
    // the next entry of pendingMasters the flush emits once the slave rows of the open timestamp group run out,
    // -1 outside that flush
    private long flushIndex = -1;
    private long groupId;
    private long groupTimestamp;
    private boolean isGroupOpen;
    // cached key slots of the current master/slave rows, -1 until read
    private int masterSlot = -1;
    // the output whose rows the published lists hold publishes its master columns, and then its slave columns, which a
    // read back that waits resumes: 1 once the master columns published, 0 while none did, -1 for no output pending
    private int pendingPublish = -1;
    private int slaveSlot = -1;

    /**
     * Takes the pipelines and the map, which keys the rows of both inputs by the sinks or is null without keys.
     */
    BatchSpliceJoin(
            BatchPipeline master,
            BatchPipeline slave,
            RecordMetadata masterMetadata,
            RecordMetadata slaveMetadata,
            @Nullable Map map,
            @Nullable RecordSink masterSink,
            @Nullable RecordSink slaveSink
    ) throws SqlException {
        // the rows allocate nothing until they open
        this.masterLatest = LatestRows.of(masterMetadata, master);
        this.slaveLatest = LatestRows.of(slaveMetadata, slave);
        this.master = master;
        this.slave = slave;
        this.map = map;
        this.masterSink = masterSink;
        this.slaveSink = slaveSink;
        this.masterColumnCount = masterMetadata.getColumnCount();
        final int masterTimestampIndex = masterMetadata.getTimestampIndex();
        final int slaveTimestampIndex = slaveMetadata.getTimestampIndex();
        final int masterType = masterMetadata.getColumnType(masterTimestampIndex);
        final int slaveType = slaveMetadata.getColumnType(slaveTimestampIndex);
        this.masterInput = new SweepInput(master, masterTimestampIndex, timestampScale(masterType, slaveType));
        this.slaveInput = new SweepInput(slave, slaveTimestampIndex, timestampScale(slaveType, masterType));
        this.symbols = new JoinSymbolTableSource(masterColumnCount);
        symbols.of(master, slave);
        this.output = new BatchView(masterColumnCount + slaveMetadata.getColumnCount());
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, master);
        failure = Misc.freeBestEffort(failure, slave);
        Misc.free(masterLatest);
        Misc.free(slaveLatest);
        Misc.free(masterPublished);
        Misc.free(slavePublished);
        Misc.free(keyQueues);
        Misc.free(pendingMasters);
        Misc.free(output);
        Misc.free(masterInput);
        Misc.free(slaveInput);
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
        masterLatest.readEvidence(sink);
        slaveLatest.readEvidence(sink);
    }

    @Override
    public @Nullable BatchView next() {
        if (pendingPublish < 0) {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            if (error.hasError()) {
                error.throwError();
            }
            // the previous output no longer maps the rows; keep masterLatest uncompacted while pendingMasters holds handles
            if (pendingMasters.size() == 0 && masterLatest.isCompactionDue()) {
                masterLatest.compact();
            }
            if (slaveLatest.isCompactionDue()) {
                slaveLatest.compact();
            }
            masterPublished.clear();
            slavePublished.clear();
            try {
                collectRows(masterPublished, slavePublished);
            } catch (RuntimeException e) {
                BatchOperator.deferRowError(error, masterPublished.size(), e);
            }
            if (masterPublished.size() == 0) {
                return null;
            }
            pendingPublish = 0;
        }
        final int rowCount = (int) masterPublished.size();
        // a publish that waits for the rows it reads back is called again with the same rows, and the master columns
        // stay as they published
        if (pendingPublish == 0) {
            masterLatest.publish(masterPublished, 0, rowCount, output, 0, 0);
            pendingPublish = 1;
        }
        slaveLatest.publish(slavePublished, 0, rowCount, output, masterColumnCount, 2);
        pendingPublish = -1;
        output.setRowCount(rowCount);
        return output;
    }

    @Override
    public void beginOpen(BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        circuitBreaker = executionContext.getCircuitBreaker();
        final MemoryTracker memoryTracker = executionContext.getMemoryTracker();
        output.open(memoryTracker);
        masterPublished.setMemoryTracker(memoryTracker);
        masterPublished.reopen();
        slavePublished.setMemoryTracker(memoryTracker);
        slavePublished.reopen();
        keyQueues.setMemoryTracker(memoryTracker);
        keyQueues.reopen();
        keyQueues.clear();
        pendingMasters.setMemoryTracker(memoryTracker);
        pendingMasters.reopen();
        pendingMasters.clear();
        if (map != null) {
            map.setMemoryTracker(memoryTracker);
            map.reopen();
        }
        masterInput.open();
        slaveInput.open();
        flushIndex = -1;
        groupId = 0;
        isGroupOpen = false;
        masterSlot = -1;
        pendingPublish = -1;
        slaveSlot = -1;
        master.beginOpen(open);
        open.then(slave::beginOpen);
        open.then(this::openLatestRows);
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        failure = master.release(failure);
        failure = slave.release(failure);
        error.clear();
        output.release();
        failure = masterLatest.release(failure);
        failure = slaveLatest.release(failure);
        masterPublished.close();
        slavePublished.close();
        keyQueues.close();
        pendingMasters.close();
        flushIndex = -1;
        groupId = 0;
        isGroupOpen = false;
        masterSlot = -1;
        slaveSlot = -1;
        failure = Misc.freeBestEffort(failure, map);
        masterInput.release();
        slaveInput.release();
        return failure;
    }

    @Override
    public void finishRead() {
        master.finishRead();
        slave.finishRead();
    }

    @Override
    public void stop() {
        master.stop();
        slave.stop();
    }

    private void advanceMaster() {
        masterInput.advance();
        masterSlot = -1;
    }

    private void advanceSlave() {
        slaveInput.advance();
        slaveSlot = -1;
    }

    private void collectRows(DirectLongList masterRows, DirectLongList slaveRows) {
        while (masterRows.size() < BatchRuntime.BATCH_ROW_COUNT) {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            if (flushIndex > -1) {
                nextPendingMaster(masterRows, slaveRows);
                continue;
            }
            final boolean hasOutput = masterRows.size() > 0;
            final boolean hasMaster = masterInput.ensureRow(hasOutput);
            if (!hasMaster && !masterInput.isDone()) {
                break;
            }
            final boolean hasSlave = slaveInput.ensureRow(hasOutput);
            if (!hasSlave && !slaveInput.isDone()) {
                break;
            }
            if (isGroupOpen) {
                final boolean isMasterInGroup = hasMaster && masterInput.timestamp() == groupTimestamp;
                final boolean isSlaveInGroup = hasSlave && slaveInput.timestamp() == groupTimestamp;
                if (isMasterInGroup && isSlaveInGroup) {
                    pairGroupRows(masterRows, slaveRows);
                    continue;
                }
                if (isSlaveInGroup) {
                    emitSlave(masterRows, slaveRows);
                    continue;
                }
                if (pendingMasters.size() > 0) {
                    flushIndex = 0;
                    continue;
                }
                if (isMasterInGroup) {
                    emitMaster(masterRows, slaveRows);
                    continue;
                }
                isGroupOpen = false;
            }
            if (!hasMaster && !hasSlave) {
                break;
            }
            if (hasMaster && (!hasSlave || masterInput.timestamp() < slaveInput.timestamp())) {
                emitMaster(masterRows, slaveRows);
            } else if (hasSlave && (!hasMaster || slaveInput.timestamp() < masterInput.timestamp())) {
                emitSlave(masterRows, slaveRows);
            } else {
                isGroupOpen = true;
                groupTimestamp = masterInput.timestamp();
                groupId++;
            }
        }
    }

    private void emitMaster(DirectLongList masterRows, DirectLongList slaveRows) {
        final int slot = masterSlot();
        final long row = masterLatest.append(masterInput.batch(), masterInput.row());
        masterRows.add(row);
        slaveRows.add(slaveLatest.get(slot));
        masterLatest.set(slot, row);
        advanceMaster();
    }

    private void emitSlave(DirectLongList masterRows, DirectLongList slaveRows) {
        final int slot = slaveSlot();
        final long queuedRow = isGroupOpen ? takePendingMaster(slot) : LatestRows.NULL_ROW;
        final long row = slaveLatest.append(slaveInput.batch(), slaveInput.row());
        masterRows.add(queuedRow != LatestRows.NULL_ROW ? queuedRow : masterLatest.get(slot));
        slaveRows.add(row);
        slaveLatest.set(slot, row);
        advanceSlave();
    }

    private void enqueuePendingMaster(int slot, long row) {
        final long entry = pendingMasters.size();
        pendingMasters.add(row);
        pendingMasters.add(-1);
        pendingMasters.add(slot);
        final long queue = queueOffset(slot);
        if (keyQueues.get(queue + QUEUE_GROUP) == groupId && keyQueues.get(queue + QUEUE_HEAD) > -1) {
            pendingMasters.set(keyQueues.get(queue + QUEUE_TAIL) + ENTRY_NEXT, entry);
        } else {
            keyQueues.set(queue + QUEUE_GROUP, groupId);
            keyQueues.set(queue + QUEUE_HEAD, entry);
        }
        keyQueues.set(queue + QUEUE_TAIL, entry);
    }

    private int masterSlot() {
        if (masterSlot < 0) {
            masterSlot = slot(masterInput, masterSink);
        }
        return masterSlot;
    }

    private void nextPendingMaster(DirectLongList masterRows, DirectLongList slaveRows) {
        for (long n = pendingMasters.size(); flushIndex < n; flushIndex += ENTRY_SIZE) {
            final long row = pendingMasters.get(flushIndex);
            if (row != LatestRows.NULL_ROW) {
                final int slot = (int) pendingMasters.get(flushIndex + ENTRY_SLOT);
                flushIndex += ENTRY_SIZE;
                masterRows.add(row);
                slaveRows.add(slaveLatest.get(slot));
                return;
            }
        }
        pendingMasters.clear();
        flushIndex = -1;
    }

    private void openLatestRows(BatchOpen open) {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        masterLatest.open(executionContext);
        slaveLatest.open(executionContext);
    }

    private void pairGroupRows(DirectLongList masterRows, DirectLongList slaveRows) {
        final int slaveKey = slaveSlot();
        final long queuedRow = takePendingMaster(slaveKey);
        if (queuedRow != LatestRows.NULL_ROW) {
            final long slaveRow = slaveLatest.append(slaveInput.batch(), slaveInput.row());
            masterRows.add(queuedRow);
            slaveRows.add(slaveRow);
            slaveLatest.set(slaveKey, slaveRow);
            advanceSlave();
            return;
        }
        final int masterKey = masterSlot();
        final long masterRow = masterLatest.append(masterInput.batch(), masterInput.row());
        masterLatest.set(masterKey, masterRow);
        advanceMaster();
        if (masterKey == slaveKey) {
            final long slaveRow = slaveLatest.append(slaveInput.batch(), slaveInput.row());
            masterRows.add(masterRow);
            slaveRows.add(slaveRow);
            slaveLatest.set(slaveKey, slaveRow);
            advanceSlave();
            return;
        }
        enqueuePendingMaster(masterKey, masterRow);
    }

    private long queueOffset(int slot) {
        final long offset = (long) slot * QUEUE_SIZE;
        while (keyQueues.size() <= offset) {
            keyQueues.add(-1);
            keyQueues.add(-1);
            keyQueues.add(-1);
        }
        return offset;
    }

    private int slaveSlot() {
        if (slaveSlot < 0) {
            slaveSlot = slot(slaveInput, slaveSink);
        }
        return slaveSlot;
    }

    /**
     * The key slot of the current row of {@code input}; all rows share one without keys.
     */
    private int slot(SweepInput input, RecordSink sink) {
        return map == null ? 0 : LatestRows.slotOf(map, input.record().at(input.row()), sink);
    }

    private long takePendingMaster(int slot) {
        final long queue = (long) slot * QUEUE_SIZE;
        if (queue >= keyQueues.size() || keyQueues.get(queue + QUEUE_GROUP) != groupId) {
            return LatestRows.NULL_ROW;
        }
        final long head = keyQueues.get(queue + QUEUE_HEAD);
        if (head < 0) {
            return LatestRows.NULL_ROW;
        }
        final long row = pendingMasters.get(head);
        pendingMasters.set(head, LatestRows.NULL_ROW);
        keyQueues.set(queue + QUEUE_HEAD, pendingMasters.get(head + ENTRY_NEXT));
        return row;
    }
}
