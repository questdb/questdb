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
import io.questdb.std.ObjList;

/**
 * SortedLightRecordCursor which implements LIMIT clause.
 */
public class LimitedSizeSortedLightRecordCursor implements DelegatingRecordCursor, DynamicLimitCursor {
    private final LimitedSizeLongTreeChain chain;
    private final LimitedSizeLongTreeChain.TreeCursor chainCursor;
    private final RecordComparator comparator;
    private final ObjList<DirectIntList> rankMaps;
    private RecordCursor baseCursor;
    private Record baseRecord;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private boolean isChainBuilt;
    private boolean isOpen;
    private long limit; // <0 - limit disabled; =0 means don't fetch any rows; >0 - apply limit
    private long rowsLeft;
    private long skipFirst; // skip first N rows
    private long skipLast;  // skip last N rows

    public LimitedSizeSortedLightRecordCursor(
            LimitedSizeLongTreeChain chain,
            RecordComparator comparator,
            ObjList<DirectIntList> rankMaps
    ) {
        this.chain = chain;
        this.comparator = comparator;
        this.chainCursor = chain.getCursor();
        // Lazy variant: the chain skeleton is constructed but the key/value heaps
        // are not allocated yet. The first of() call binds the MemoryTracker and
        // calls chain.reopen() to allocate the initial backing under it.
        this.isOpen = false;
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
        chain.clear();
    }

    @Override
    public long preComputedStateSize() {
        return RecordCursor.fromBool(isChainBuilt) + baseCursor.preComputedStateSize();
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
        // This cursor drains the whole base cursor either way, so isFirstN only steers the
        // chain's eviction end, which the factory sets on the chain directly.
        this.limit = limit;
        this.skipFirst = skipFirst;
        this.skipLast = skipLast;
    }

    private void buildChain() {
        // Consult the breaker before consuming the base, so an empty base scan still observes cancellation.
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
        final Record placeHolderRecord = baseCursor.getRecordB();
        if (limit != 0) {
            while (baseCursor.hasNext()) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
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
