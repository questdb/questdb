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
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.RecordComparator;
import io.questdb.std.DirectIntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

class SortedRecordCursor implements DelegatingRecordCursor {
    private final RecordTreeChain chain;
    private final RecordComparator comparator;
    private final ObjList<DirectIntList> rankMaps;
    private RecordCursor baseCursor;
    private RecordTreeChain.TreeCursor chainCursor;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private boolean isChainBuilt;
    private boolean isOpen;

    public SortedRecordCursor(RecordTreeChain chain, RecordComparator comparator, ObjList<DirectIntList> rankMaps) {
        this.chain = chain;
        this.comparator = comparator;
        // Lazy variant: the chain skeleton is constructed but the MemoryPages
        // key heap is not allocated yet. The first of() call binds the
        // MemoryTracker and calls chain.reopen() to allocate the initial
        // backing under it.
        this.isOpen = false;
        this.rankMaps = rankMaps;
    }

    @Override
    public void close() {
        if (isOpen) {
            isOpen = false;
            Misc.freeObjListAndKeepObjects(rankMaps);
            chainCursor = Misc.free(chainCursor);
            baseCursor = Misc.free(baseCursor);
            Misc.free(chain);
        }
    }

    @Override
    public Record getRecord() {
        return chainCursor.getRecord();
    }

    @Override
    public Record getRecordB() {
        return chainCursor.getRecordB();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return chainCursor.getSymbolTable(columnIndex);
    }

    @Override
    public boolean hasNext() {
        if (!isChainBuilt) {
            buildChain();
            isChainBuilt = true;
        }
        return chainCursor.hasNext();
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return chainCursor.newSymbolTable(columnIndex);
    }

    @Override
    public void of(RecordCursor baseCursor, SqlExecutionContext executionContext) {
        this.baseCursor = baseCursor;
        if (!isOpen) {
            isOpen = true;
            chain.setMemoryTracker(executionContext.getMemoryTracker());
            chain.reopen();
        } else {
            chain.clear();
        }
        SortKeyEncoder.buildRankMaps(baseCursor, rankMaps, comparator);
        chainCursor = chain.getCursor(baseCursor);
        circuitBreaker = executionContext.getCircuitBreaker();
        isChainBuilt = false;
    }

    @Override
    public long preComputedStateSize() {
        return chain.size();
    }

    @Override
    public void recordAt(Record record, long atRowId) {
        chainCursor.recordAt(record, atRowId);
    }

    @Override
    public boolean isSizeCheap() {
        return baseCursor == null || baseCursor.isSizeCheap();
    }

    @Override
    public long size() {
        return baseCursor.size();
    }

    @Override
    public long sizeEstimate() {
        return baseCursor != null ? baseCursor.sizeEstimate() : -1;
    }

    @Override
    public long sizeUpperBound() {
        return baseCursor != null ? baseCursor.sizeUpperBound() : -1;
    }

    @Override
    public void toTop() {
        chainCursor.toTop();
    }

    private void buildChain() {
        // Consult the breaker before consuming the base, so an empty base scan still observes cancellation.
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
        final Record record = baseCursor.getRecord();
        while (baseCursor.hasNext()) {
            circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
            chain.put(record);
        }
        toTop();
    }
}
