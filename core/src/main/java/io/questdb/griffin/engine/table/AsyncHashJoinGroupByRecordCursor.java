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

package io.questdb.griffin.engine.table;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapRecordCursor;
import io.questdb.cairo.map.ShardedMapCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.cairo.sql.async.UnorderedPageFrameSequence;
import io.questdb.griffin.HashJoinGroupByFunctions;
import io.questdb.griffin.engine.groupby.GroupByUtils;
import io.questdb.griffin.engine.groupby.PostAggregationCircuitBreaker;
import io.questdb.mp.SOUnboundedCountDownLatch;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Keeps probe/build symbols alive until output and parent consumers finish.
 * <p>
 * Opening the cursor reads no row: the factory's getCursor() opens the two scans and initializes
 * the filters and the functions. The first {@link #hasNext()} or {@link #calculateSize} builds
 * the hash table, probes it and merges the result, in that order and once per execution, on the
 * calling thread. {@link #size()} and {@link #toTop()} ask for no row and start none of it.
 */
final class AsyncHashJoinGroupByRecordCursor implements RecordCursor {
    private final CairoEngine engine;
    private final UnorderedPageFrameSequence<AsyncHashJoinGroupByAtom> frameSequence;
    private final HashJoinGroupByFunctions functions;
    private final PostAggregationCircuitBreaker mergeCircuitBreaker;
    private final SOUnboundedCountDownLatch mergeDoneLatch = new SOUnboundedCountDownLatch();
    private final AtomicInteger mergeStartedCounter = new AtomicInteger();
    private final VirtualRecord recordA;
    private final VirtualRecord recordB;
    private final ShardedMapCursor shardedCursor = new ShardedMapCursor();
    private SqlExecutionCircuitBreaker circuitBreaker;
    private boolean isBuilt;
    private boolean isExhausted;
    private boolean isOpen;
    private MapRecordCursor mapCursor;

    AsyncHashJoinGroupByRecordCursor(CairoEngine engine, UnorderedPageFrameSequence<AsyncHashJoinGroupByAtom> frameSequence,
                                     HashJoinGroupByFunctions functions) {
        this.engine = engine;
        this.mergeCircuitBreaker = new PostAggregationCircuitBreaker(engine);
        this.frameSequence = frameSequence;
        this.functions = functions;
        recordA = new VirtualRecord(functions.getOutputFunctions());
        recordB = new VirtualRecord(functions.getOutputFunctions());
    }

    @Override
    public void calculateSize(SqlExecutionCircuitBreaker breaker, Counter counter) {
        buildResult();
        if (functions.isKeyed()) {
            mapCursor.calculateSize(breaker, counter);
        } else if (!isExhausted) {
            counter.inc();
            isExhausted = true;
        }
    }

    @Override
    public void close() {
        if (isOpen) {
            isOpen = false;
            frameSequence.cancel(SqlExecutionCircuitBreaker.STATE_CANCELLED);
            // await() drains publication even when dispatchAndAwait() failed midway.
            frameSequence.await();
            try {
                mapCursor = Misc.free(mapCursor);
            } finally {
                recordA.of(null);
                recordB.of(null);
                circuitBreaker = null;
                isBuilt = false;
                frameSequence.reset();
            }
        }
    }

    @Override
    public Record getRecord() {
        return recordA;
    }

    @Override
    public Record getRecordB() {
        if (!functions.isKeyed()) {
            throw new UnsupportedOperationException();
        }
        return recordB;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return functions.getSymbolTable(columnIndex);
    }

    @Override
    public boolean hasNext() {
        buildResult();
        if (functions.isKeyed()) {
            return mapCursor.hasNext();
        }
        if (isExhausted) {
            return false;
        }
        isExhausted = true;
        return true;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return functions.newSymbolTable(columnIndex);
    }

    @Override
    public long preComputedStateSize() {
        return isBuilt ? 1 : 0;
    }

    @Override
    public void recordAt(Record record, long rowId) {
        if (!functions.isKeyed()) {
            throw new UnsupportedOperationException();
        }
        mapCursor.recordAt(((VirtualRecord) record).getBaseRecord(), rowId);
    }

    /**
     * The group count once the result exists, and -1 for a keyed result that does not yet. It
     * never builds: LIMIT asks for the size while its cursor opens.
     */
    @Override
    public long size() {
        return functions.isKeyed() ? (mapCursor == null ? -1 : mapCursor.size()) : 1;
    }

    @Override
    public void toTop() {
        isExhausted = false;
        if (isBuilt) {
            if (mapCursor != null) {
                mapCursor.toTop();
            }
            GroupByUtils.toTop(functions.getOutputFunctions());
        }
    }

    private void buildResult() {
        if (!isBuilt) {
            try {
                // The build's rounds and the probe's frames measure the query timeout from when the
                // cursor opened, or from a later arm of the query's breaker: a PostgreSQL portal
                // re-arms it at each Execute that resumes it, and the first demand for a result may
                // come in a later Execute than the one that opened the cursor, as in a later branch of
                // a UNION. The tasks then follow the latest arm, as the serial join follows the
                // breaker's own timer.
                frameSequence.refreshStartTime();
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                AsyncHashJoinGroupByAtom atom = frameSequence.getAtom();
                // The build runs here, on first demand for a result, rather than when the cursor
                // opens. It and the SYMBOL key translation complete on this thread before the first
                // probe task is published, which is what publishes the frozen build, the slots'
                // probes and the translation to the reducers.
                // A failure closes the cursor below, and with it the build.
                atom.build(circuitBreaker);
                if (atom.isProbeNeeded()) {
                    frameSequence.prepareForDispatch();
                    long probeRows = 0;
                    for (int i = 0, n = frameSequence.getFrameCount(); i < n; i++) {
                        probeRows += frameSequence.getFrameRowCount(i);
                    }
                    // The reducers read every frame row, whose keys the translation is opened for.
                    atom.bindSymbolKeyTranslation(probeRows, circuitBreaker);
                    atom.maybeCopyPayload(probeRows, circuitBreaker);
                    atom.getFilterContext().initMemoryPools(frameSequence.getPageFrameAddressCache(), frameSequence.getMemoryTracker());
                    frameSequence.dispatchAndAwait();
                }
                circuitBreaker.statefulThrowExceptionIfTrippedNoThrottle();
                if (functions.isKeyed()) {
                    final GroupByShardingContext sharding = atom.getShardingContext();
                    if (sharding.isSharded()) {
                        // mergeShards drains every published task before returning or throwing.
                        // Only then may close() release fragments and shared build backing.
                        final ObjList<Map> shards = sharding.mergeShards(engine.getMessageBus(), frameSequence.getWorkStealingStrategy(),
                                circuitBreaker, mergeCircuitBreaker, mergeDoneLatch, mergeStartedCounter);
                        if (mergeCircuitBreaker.checkIfTripped()) {
                            circuitBreaker.statefulThrowExceptionIfTrippedNoThrottle();
                            if (mergeCircuitBreaker.hasError()) {
                                throw mergeCircuitBreaker.buildError();
                            }
                            throw frameSequence.buildInterruptionException();
                        }
                        shardedCursor.of(shards);
                        mapCursor = shardedCursor;
                    } else {
                        mapCursor = sharding.mergeOwnerMap().getCursor();
                    }
                    recordA.of(mapCursor.getRecord());
                    recordB.of(mapCursor.getRecordB());
                } else {
                    recordA.of(atom.mergeScalar());
                }
                // Observe cancellation during the last frame or merge before exposing output.
                circuitBreaker.statefulThrowExceptionIfTrippedNoThrottle();
                isBuilt = true;
            } catch (Throwable th) {
                Misc.free(this, th);
                throw th;
            }
        }
    }

    void open(SqlExecutionCircuitBreaker circuitBreaker) {
        this.circuitBreaker = circuitBreaker;
        isOpen = true;
        isBuilt = false;
        isExhausted = false;
    }
}
