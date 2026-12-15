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

package io.questdb.griffin.engine.orderby;

import io.questdb.cairo.sql.DelegatingRecordCursor;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.RecordComparator;
import io.questdb.std.DirectIntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;

/**
 * SortedLightRecordCursor which implements LIMIT clause and assumes that base cursor is
 * already sorted on designated timestamp, which is the first sort key. Base record cursor
 * processing is stopped when enough records with different timestamp values are found.
 */
public class LimitedSizePartiallySortedLightRecordCursor implements DelegatingRecordCursor, DynamicLimitCursor {
    private final LimitedSizeLongTreeChain chain;
    private final LimitedSizeLongTreeChain.TreeCursor chainCursor;
    private final RecordComparator comparator;
    private final ObjList<DirectIntList> rankMaps;
    private final int timestampIndex;
    private RecordCursor baseCursor;
    private Record baseRecord;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private long groupTimestamp;
    private boolean isChainBuilt;
    private boolean isEarlyStopEnabled;
    private boolean isOpen;
    private long limit; // <0 - limit disabled; =0 means don't fetch any rows; >0 - apply limit
    private long rowsInGroup;
    private long rowsLeft;
    private long rowsSoFar;
    private long skipFirst; // skip first N rows
    private long skipLast;  // skip last N rows
    private boolean timestampInitialized;

    public LimitedSizePartiallySortedLightRecordCursor(
            LimitedSizeLongTreeChain chain,
            RecordComparator comparator,
            int timestampIndex,
            ObjList<DirectIntList> rankMaps
    ) {
        this.chain = chain;
        this.comparator = comparator;
        this.chainCursor = chain.getCursor();
        // Lazy variant: the chain skeleton is constructed but the key/value heaps
        // are not allocated yet. The first of() call binds the MemoryTracker and
        // calls chain.reopen() to allocate the initial backing under it.
        this.isOpen = false;
        this.timestampIndex = timestampIndex;
        this.rankMaps = rankMaps;
    }

    @Override
    public void close() {
        if (isOpen) {
            Misc.freeObjListAndKeepObjects(rankMaps);
            baseCursor = Misc.free(baseCursor);
            Misc.free(chain);
            isOpen = false;
        }
    }

    @Override
    public void collectFrameMemoryPools(ObjList<PageFrameMemoryPool> out) {
        if (baseCursor != null) {
            baseCursor.collectFrameMemoryPools(out);
        }
    }

    @Override
    public Record getRecord() {
        return baseRecord;
    }

    @Override
    public Record getRecordB() {
        return baseCursor.getRecordB();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return baseCursor.getSymbolTable(columnIndex);
    }

    @Override
    public boolean hasNext() {
        if (!isChainBuilt) {
            buildChain();
            isChainBuilt = true;
        }
        if (rowsLeft-- > 0 && chainCursor.hasNext()) {
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            baseCursor.recordAt(baseRecord, chainCursor.next());
            return true;
        }
        return false;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return baseCursor.newSymbolTable(columnIndex);
    }

    @Override
    public void of(RecordCursor baseCursor, SqlExecutionContext executionContext) {
        this.baseCursor = baseCursor;
        // updateLimits() runs ahead of every of(), so the flag is already re-derived here. Only a
        // first-N scan stops early; a last-N re-bind drains the base in full, and telling it to
        // throttle would cap an async filter's in-flight dispatch for a read that never stops short.
        if (isEarlyStopEnabled) {
            baseCursor.expectLimitedIteration();
        }
        baseRecord = baseCursor.getRecord();
        baseCursor.setParquetDecodeHint(ParquetDecodeHint.SCATTERED);
        if (!isOpen) {
            isOpen = true;
            chain.setMemoryTracker(executionContext.getMemoryTracker());
            chain.reopen();
        }
        SortKeyEncoder.buildRankMaps(baseCursor, rankMaps, comparator);
        circuitBreaker = executionContext.getCircuitBreaker();
        isChainBuilt = false;
        rowsInGroup = 0;
        rowsSoFar = 0;
        groupTimestamp = Numbers.LONG_NULL;
        timestampInitialized = false;
        chain.clear();
    }

    @Override
    public long preComputedStateSize() {
        return isChainBuilt ? 1 : 0;
    }

    @Override
    public void recordAt(Record record, long atRowId) {
        baseCursor.recordAt(record, atRowId);
    }

    @Override
    public long resolveBaseRowId(long rowId) {
        return baseCursor != null ? baseCursor.resolveBaseRowId(rowId) : rowId;
    }

    @Override
    public void setParquetDecodeHint(ParquetDecodeHint hint) {
        // We emit out of order, so of() pins the base to SCATTERED. An outer MONOTONIC push
        // (e.g. an ASOF light join slave) must not downgrade it and force base re-decodes.
    }

    @Override
    public long size() {
        return isChainBuilt ? Math.max(chain.size() - skipFirst - skipLast, 0) : -1;
    }

    @Override
    public void toTop() {
        chainCursor.toTop();

        long skipLeft = skipFirst;
        while (skipLeft-- > 0 && chainCursor.hasNext()) {
            chainCursor.next();
        }

        rowsLeft = Math.max(chain.size() - skipFirst - skipLast, 0);
    }

    @Override
    public void updateLimits(boolean isFirstN, long limit, long skipFirst, long skipLast) {
        this.limit = limit;
        this.skipFirst = skipFirst;
        this.skipLast = skipLast;
        // The factory picks this cursor once, on the first execution's isFirstN, but re-derives
        // isFirstN from the bind variables on every execution. Stopping the scan early is only
        // sound for first-N; for last-N the tail of the base cursor holds the answer.
        this.isEarlyStopEnabled = isFirstN;
    }

    private void buildChain() {
        // Consult the breaker before consuming the base, so an empty base scan still observes cancellation.
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
        final Record placeHolderRecord = baseCursor.getRecordB();
        if (limit != 0) {
            // first record ever, we've to find the timestamp value
            if (!timestampInitialized) {
                if (baseCursor.hasNext()) {
                    chain.put(
                            baseRecord,
                            baseCursor,
                            placeHolderRecord,
                            comparator
                    );
                    groupTimestamp = baseRecord.getTimestamp(timestampIndex);
                    rowsInGroup = 1;
                    timestampInitialized = true;
                }
            }

            while (baseCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();

                long currentTimestamp = baseRecord.getTimestamp(timestampIndex);
                if (groupTimestamp == currentTimestamp) {
                    rowsInGroup++;
                } else {
                    rowsSoFar += rowsInGroup;
                    // A negative limit (e.g. lo >= 0, hi < 0 re-bound on a cached plan) disables the
                    // early stop: every timestamp group must be scanned so toTop() can apply the skips.
                    if (isEarlyStopEnabled && limit >= 0 && rowsSoFar > limit) {
                        break;
                    }

                    groupTimestamp = currentTimestamp;
                    rowsInGroup = 1;
                }

                // Tree chain is liable to re-position record to
                // other rows to do record comparison. We must use our
                // own record instance in case base cursor keeps
                // state in the record it returns.
                chain.put(
                        baseRecord,
                        baseCursor,
                        placeHolderRecord,
                        comparator
                );
            }
        }
        toTop();
    }
}
