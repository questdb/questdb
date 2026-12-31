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

package io.questdb.griffin.engine.window;


import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.RecordArray;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.Reopenable;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.RecordComparator;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.orderby.SortKeyEncoder;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public class CachedWindowRecordCursorFactory extends AbstractRecordCursorFactory {
    private final ObjList<WindowFunction> backwardUnorderedFunctions;
    private final GenericRecordMetadata chainMetadata;
    private final ObjList<WindowFunction> forwardUnorderedFunctions;
    private final ObjList<ObjList<WindowFunction>> ordered2PassFunctions;
    private final ObjList<ObjList<WindowFunction>> orderedFunctions;
    private final int orderedGroupCount;
    private final ObjList<IntList> sortKeys;
    private final ObjList<WindowFunction> unordered2PassFunctions;
    @Nullable
    private final ObjList<WindowFunction> unorderedFunctions;
    // The window Map groups this factory's functions form, arranged by the traversal that
    // drives them, or null when they form none. Owned by this factory; the functions the
    // groups bind are owned as they always were.
    @Nullable
    private final CachedWindowMapGroups windowMapGroups;
    @Nullable
    private final ObjList<SymbolFunction> windowSymbolFunctions;
    private ObjList<WindowFunction> allFunctions;
    private RecordCursorFactory base;
    private CachedWindowRecordCursor cursor;
    private boolean isClosed;

    public CachedWindowRecordCursorFactory(
            CairoConfiguration configuration,
            RecordCursorFactory base,
            RecordSink recordSink,
            GenericRecordMetadata metadata,
            @Transient ColumnTypes chainTypes,
            ObjList<RecordComparator> comparators,
            ObjList<ObjList<WindowFunction>> orderedFunctions,
            @Nullable ObjList<WindowFunction> unorderedFunctions,
            @NotNull IntList columnIndexes,
            @NotNull final ObjList<IntList> sortKeys,
            @NotNull GenericRecordMetadata chainMetadata,
            @Nullable CachedWindowMapGroups windowMapGroups,
            @Nullable ObjList<SymbolFunction> windowSymbolFunctions
    ) {
        super(metadata);
        RecordArray recordChain = null;
        ObjList<WindowSortBuffer> sortBuffers = null;
        // Adopted before anything below can throw, so a failed construction frees the groups
        // through this factory's own close() rather than leaving them to the compiler's catch.
        this.windowMapGroups = windowMapGroups;
        this.base = base;
        this.orderedFunctions = orderedFunctions;
        this.unorderedFunctions = unorderedFunctions;
        try {
            this.windowSymbolFunctions = windowSymbolFunctions;
            this.orderedGroupCount = comparators.size();
            assert orderedGroupCount == orderedFunctions.size();
            recordChain = new RecordArray(
                    chainTypes,
                    recordSink,
                    configuration.getSqlWindowStorePageSize(),
                    configuration.getSqlWindowCacheMaxPagesResolved(),
                    configuration.getSqlWindowCacheMaxPagesConfigKey()
            );
            this.sortKeys = sortKeys;
            this.chainMetadata = chainMetadata;
            this.allFunctions = new ObjList<>();

            sortBuffers = new ObjList<>(orderedGroupCount);
            for (int i = 0; i < orderedGroupCount; i++) {
                final IntList groupKeys = sortKeys.getQuick(i);
                if (comparators.getQuiet(i) == null) {
                    sortBuffers.add(new EncodedWindowSortBuffer(configuration, chainMetadata, groupKeys));
                } else {
                    sortBuffers.add(new TreeWindowSortBuffer(
                            configuration,
                            comparators.getQuick(i),
                            SortKeyEncoder.createRankMaps(chainMetadata, groupKeys)
                    ));
                }
            }
            this.cursor = new CachedWindowRecordCursor(columnIndexes, recordChain, sortBuffers);
            recordChain = null;
            sortBuffers = null;

            ObjList<ObjList<WindowFunction>> orderedTmp = null;
            for (int i = 0, n = orderedFunctions.size(); i < n; i++) {
                ObjList<WindowFunction> functions = orderedFunctions.getQuick(i);
                allFunctions.addAll(functions);

                ObjList<WindowFunction> twoPassFunctions = null;
                for (int j = 0, k = functions.size(); j < k; j++) {
                    WindowFunction function = functions.getQuick(j);
                    if (function.getPassCount() > WindowFunction.ONE_PASS) {
                        if (twoPassFunctions == null) {
                            twoPassFunctions = new ObjList<>();
                        }
                        twoPassFunctions.add(function);
                    }
                }
                if (twoPassFunctions != null) {
                    if (orderedTmp == null) {
                        orderedTmp = new ObjList<>();
                    }

                    orderedTmp.extendAndSet(i, twoPassFunctions);
                }
            }

            ordered2PassFunctions = orderedTmp;

            ObjList<WindowFunction> unorderedTmp = null;
            ObjList<WindowFunction> forwardTmp = null;
            ObjList<WindowFunction> backwardTmp = null;
            if (unorderedFunctions != null) {
                allFunctions.addAll(unorderedFunctions);

                for (int i = 0, n = unorderedFunctions.size(); i < n; i++) {
                    WindowFunction function = unorderedFunctions.getQuick(i);
                    if (function.getPassCount() > WindowFunction.ONE_PASS) {
                        if (unorderedTmp == null) {
                            unorderedTmp = new ObjList<>();
                        }
                        unorderedTmp.add(function);
                    }
                    if (function.getPass1ScanDirection() == WindowFunction.Pass1ScanDirection.FORWARD) {
                        if (forwardTmp == null) {
                            forwardTmp = new ObjList<>();
                        }
                        forwardTmp.add(function);
                    } else {
                        if (backwardTmp == null) {
                            backwardTmp = new ObjList<>();
                        }
                        backwardTmp.add(function);
                    }
                }
            }
            this.unordered2PassFunctions = unorderedTmp;
            this.forwardUnorderedFunctions = forwardTmp;
            this.backwardUnorderedFunctions = backwardTmp;

        } catch (Throwable th) {
            Misc.free(recordChain, th);
            Misc.freeObjList(sortBuffers, th);
            Misc.free(this, th);
            throw th;
        }
    }

    @Override
    public boolean followedOrderByAdvice() {
        return base.followedOrderByAdvice();
    }

    public ObjList<WindowFunction> getAllWindowFunctions() {
        return allFunctions;
    }

    @Override
    public String getBaseColumnName(int idx) {
        return chainMetadata.getColumnName(idx);
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        final RecordCursor baseCursor = base.getCursor(executionContext);
        try {
            cursor.of(baseCursor, executionContext);
            return cursor;
        } catch (Throwable th) {
            // free partial allocations under the still-bound per-query tracker on a failed open
            cursor.close();
            throw th;
        }
    }

    @Override
    public int getScanDirection() {
        return base.getScanDirection();
    }

    /**
     * Returns the window Map groups this factory's functions form, or null when they form
     * none. A group compiled but left unbound - which is what
     * {@code cairo.sql.window.map.fusion.enabled} off produces - is still reported here.
     */
    public @Nullable CachedWindowMapGroups getWindowMapGroups() {
        return windowMapGroups;
    }

    // CachedWindowRecordCursor materializes every row into recordChain once and replays it on toTop().
    @Override
    public boolean isStableAcrossRewinds() {
        return base.isStableAcrossRewinds();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return true;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("CachedWindow");

        boolean oldVal = sink.getUseBaseMetadata();
        try {
            if (orderedFunctions.size() > 0) {
                sink.attr("orderedFunctions");
                sink.val("[");

                sink.useBaseMetadata(true);

                for (int i = 0, n = orderedFunctions.size(); i < n; i++) {
                    if (i > 0) {
                        sink.val(',');
                    }
                    sink.val('[');

                    addSortKeys(sink, sortKeys.getQuick(i));

                    sink.val("] => [");
                    ObjList<WindowFunction> functions = orderedFunctions.getQuick(i);
                    for (int j = 0, k = functions.size(); j < k; j++) {
                        if (j > 0) {
                            sink.val(',');
                        }
                        sink.val(functions.getQuick(j));
                    }

                    sink.val("]");
                }
                sink.val(']');
            }

            sink.optAttr("unorderedFunctions", unorderedFunctions, true);
        } finally {
            sink.useBaseMetadata(oldVal);
        }

        sink.child(base);
    }

    @Override
    public boolean usesCompiledFilter() {
        return base.usesCompiledFilter();
    }

    @Override
    public boolean usesIndex() {
        return base.usesIndex();
    }

    private void addSortKeys(PlanSink sink, IntList list) {
        for (int i = 0, n = list.size(); i < n; i++) {
            int colIdx = list.get(i);
            int col = (colIdx > 0 ? colIdx : -colIdx) - 1;
            if (i > 0) {
                sink.val(", ");
            }
            sink.val(chainMetadata.getColumnName(col));
            if (colIdx < 0) {
                sink.val(" ").val("desc");
            }
        }
    }

    // Symmetric with the streaming WindowRecordCursor, whose AbstractVirtualFunctionRecordCursor
    // base notifies every function on cursor close. Window function args cache cursor-scoped
    // native state (e.g. json_extract's UTF-8 sink); cursorClosed() releases it and the next
    // execution's init() re-inflates it.
    private void cursorClosedFunctions() {
        for (int i = 0, n = allFunctions.size(); i < n; i++) {
            allFunctions.getQuick(i).cursorClosed();
        }
    }

    private void resetFunctions() {
        for (int i = 0, n = allFunctions.size(); i < n; i++) {
            allFunctions.getQuick(i).reset();
        }
    }

    @Override
    protected void _close() {
        if (isClosed) {
            return;
        }
        isClosed = true;
        this.allFunctions = null;
        final RecordCursorFactory base = this.base;
        this.base = null;
        final CachedWindowRecordCursor cursor = this.cursor;
        this.cursor = null;
        Throwable failure = Misc.freeBestEffort(null, base);
        failure = Misc.freeBestEffort(failure, cursor);
        // Before the functions rather than after: a group owns only its own map and its key
        // projection over chain columns, so freeing it touches nothing a function owns - but
        // ordering it first keeps that independence obvious rather than incidental.
        failure = Misc.freeBestEffort(failure, windowMapGroups);
        for (int i = 0, n = orderedFunctions.size(); i < n; i++) {
            failure = Misc.freeObjListBestEffort(failure, orderedFunctions.getQuick(i));
        }
        failure = Misc.freeObjListBestEffort(failure, unorderedFunctions);
        CairoException.rethrowCleanupFailure(failure);
    }

    class CachedWindowRecordCursor implements RecordCursor {
        private final IntList columnIndexes;
        private final RecordArray recordChain;
        private final ObjList<WindowSortBuffer> sortBuffers;
        private RecordCursor baseCursor;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private boolean isOpen;
        private boolean isRecordChainBuilt;
        private long recordChainOffset;

        public CachedWindowRecordCursor(IntList columnIndexes, RecordArray recordChain, ObjList<WindowSortBuffer> sortBuffers) {
            this.columnIndexes = columnIndexes;
            this.recordChain = recordChain;
            this.recordChain.setSymbolTableResolver(this);
            // Lazy: the first of() binds the MemoryTracker on each sort buffer and
            // reopens it, so the per-query counter charges every byte symmetrically.
            this.isOpen = false;
            this.sortBuffers = sortBuffers;
        }

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, RecordCursor.Counter counter) {
            if (!isRecordChainBuilt) {
                buildRecordChain();
            }
            isRecordChainBuilt = true;
            recordChain.calculateSize(circuitBreaker, counter);
        }

        @Override
        public void close() {
            if (isOpen) {
                Misc.free(baseCursor);
                Misc.free(recordChain);
                for (int i = 0, n = sortBuffers.size(); i < n; i++) {
                    Misc.free(sortBuffers.getQuick(i));
                }
                resetFunctions();
                cursorClosedFunctions();
                // Symmetric with the reopen in of(): each group hands its map backing back to
                // the tracker that was bound when it was allocated. Reached on a failed open
                // too, where a group that never got as far as reopen() frees a closed map.
                if (windowMapGroups != null) {
                    windowMapGroups.reset();
                }
                isOpen = false;
            }
        }

        @Override
        public Record getRecord() {
            return recordChain.getRecord();
        }

        @Override
        public Record getRecordB() {
            return recordChain.getRecordB();
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            if (windowSymbolFunctions != null) {
                final SymbolFunction function = windowSymbolFunctions.getQuiet(columnIndex);
                if (function != null) {
                    return function;
                }
            }
            return baseCursor.getSymbolTable(columnIndexes.getQuick(columnIndex));
        }

        @Override
        public boolean hasNext() {
            if (!isRecordChainBuilt) {
                buildRecordChain();
            }
            isRecordChainBuilt = true;
            return recordChain.hasNext();
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            if (windowSymbolFunctions != null) {
                final SymbolFunction function = windowSymbolFunctions.getQuiet(columnIndex);
                if (function != null) {
                    return function.newSymbolTable();
                }
            }
            return baseCursor.newSymbolTable(columnIndexes.getQuick(columnIndex));
        }

        @Override
        public long preComputedStateSize() {
            return recordChain.size();
        }

        @Override
        public void recordAt(Record record, long atRowId) {
            recordChain.recordAt(record, atRowId);
        }

        @Override
        public long size() {
            return isRecordChainBuilt ? recordChain.size() : -1;
        }

        @Override
        public void toTop() {
            recordChain.toTop();
        }

        private void buildRecordChain() {
            // Consult the breaker before building, so even an empty base scan still observes cancellation.
            // Runs once per cursor open, guarded by isRecordChainBuilt.
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
            final Record record = baseCursor.getRecord();
            final Record chainRecord = recordChain.getRecord();
            final boolean hasOrdered = orderedGroupCount > 0;
            final int forwardFnCount = forwardUnorderedFunctions != null ? forwardUnorderedFunctions.size() : 0;
            final ObjList<WindowMapState> forwardStates =
                    windowMapGroups != null ? windowMapGroups.getForwardUnorderedStates() : null;
            final int forwardStateCount = forwardStates != null ? forwardStates.size() : 0;
            if (hasOrdered || forwardFnCount > 0) {
                while (baseCursor.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    recordChainOffset = recordChain.put(record);
                    recordChain.recordAt(chainRecord, recordChainOffset);
                    if (hasOrdered) {
                        for (int i = 0; i < orderedGroupCount; i++) {
                            sortBuffers.getQuick(i).put(chainRecord, recordChainOffset);
                        }
                    }
                    // Groups first, and the whole of a group before any of it is read: a bound
                    // function's pass1 is a no-op computeNext followed by the write of what the
                    // group's projection loop has just materialized.
                    for (int g = 0; g < forwardStateCount; g++) {
                        forwardStates.getQuick(g).computeNext(chainRecord);
                    }
                    for (int j = 0; j < forwardFnCount; j++) {
                        forwardUnorderedFunctions.getQuick(j).pass1(chainRecord, recordChainOffset, recordChain);
                    }
                }
                if (hasOrdered) {
                    for (int i = 0; i < orderedGroupCount; i++) {
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        sortBuffers.getQuick(i).finishPut(circuitBreaker);
                    }
                }
            } else {
                while (baseCursor.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    recordChainOffset = recordChain.put(record);
                }
            }

            long offset;
            if (hasOrdered) {
                for (int i = 0; i < orderedGroupCount; i++) {
                    final WindowSortBuffer group = sortBuffers.getQuick(i);
                    final ObjList<WindowFunction> functions = orderedFunctions.getQuick(i);
                    final int functionCount = functions.size();
                    // This sort group's own Map subgroups: sharing a sort is not sharing a
                    // map, so a bucket holding several window specs drives one group each.
                    final ObjList<WindowMapState> states =
                            windowMapGroups != null ? windowMapGroups.getOrderedStates(i) : null;
                    final int stateCount = states != null ? states.size() : 0;
                    group.toTop();
                    while (group.hasNext()) {
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        offset = group.next();
                        recordChain.recordAt(chainRecord, offset);
                        for (int g = 0; g < stateCount; g++) {
                            states.getQuick(g).computeNext(chainRecord);
                        }
                        for (int j = 0; j < functionCount; j++) {
                            functions.getQuick(j).pass1(chainRecord, offset, recordChain);
                        }
                    }
                }
            }

            if (backwardUnorderedFunctions != null) {
                final int fnCount = backwardUnorderedFunctions.size();
                final ObjList<WindowMapState> backwardStates =
                        windowMapGroups != null ? windowMapGroups.getBackwardUnorderedStates() : null;
                final int backwardStateCount = backwardStates != null ? backwardStates.size() : 0;
                recordChain.toBottom();
                while (recordChain.hasPrev()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    final long rowId = chainRecord.getRowId();
                    for (int g = 0; g < backwardStateCount; g++) {
                        backwardStates.getQuick(g).computeNext(chainRecord);
                    }
                    for (int j = 0; j < fnCount; j++) {
                        backwardUnorderedFunctions.getQuick(j).pass1(chainRecord, rowId, recordChain);
                    }
                }
            }

            if (ordered2PassFunctions != null) {
                for (int i = 0, n = ordered2PassFunctions.size(); i < n; i++) {
                    final ObjList<WindowFunction> functions = ordered2PassFunctions.getQuick(i);
                    if (functions == null) {
                        continue;
                    }
                    for (int j = 0, k = functions.size(); j < k; j++) {
                        functions.getQuick(j).preparePass2();
                    }
                }
            }
            if (unordered2PassFunctions != null) {
                for (int j = 0, n = unordered2PassFunctions.size(); j < n; j++) {
                    unordered2PassFunctions.getQuick(j).preparePass2();
                }
            }

            if (ordered2PassFunctions != null) {
                for (int i = 0, n = ordered2PassFunctions.size(); i < n; i++) {
                    final ObjList<WindowFunction> functions = ordered2PassFunctions.getQuick(i);
                    if (functions == null) {
                        continue;
                    }
                    final WindowSortBuffer group = sortBuffers.getQuick(i);
                    final int functionCount = functions.size();
                    // This sort group's two-pass Map subgroups, whose accumulators pass 1 left
                    // final. Driven per row before the pass2 loop, for the same reason the
                    // pass-1 loops drive theirs first: a bound function's pass2 is the write of
                    // what the group's projection loop has just materialized.
                    final ObjList<WindowMapState> states =
                            windowMapGroups != null ? windowMapGroups.getOrderedPass2States(i) : null;
                    final int stateCount = states != null ? states.size() : 0;
                    group.toTop();
                    while (group.hasNext()) {
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        offset = group.next();
                        recordChain.recordAt(chainRecord, offset);
                        for (int g = 0; g < stateCount; g++) {
                            states.getQuick(g).projectPass2(chainRecord);
                        }
                        for (int j = 0; j < functionCount; j++) {
                            functions.getQuick(j).pass2(chainRecord, offset, recordChain);
                        }
                    }
                }
            }

            if (unordered2PassFunctions != null) {
                final int fnCount = unordered2PassFunctions.size();
                final ObjList<WindowMapState> pass2States =
                        windowMapGroups != null ? windowMapGroups.getUnorderedPass2States() : null;
                final int pass2StateCount = pass2States != null ? pass2States.size() : 0;
                recordChain.toTop();
                while (recordChain.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    final long rowId = chainRecord.getRowId();
                    for (int g = 0; g < pass2StateCount; g++) {
                        pass2States.getQuick(g).projectPass2(chainRecord);
                    }
                    for (int j = 0; j < fnCount; j++) {
                        unordered2PassFunctions.getQuick(j).pass2(chainRecord, rowId, recordChain);
                    }
                }
            }

            recordChain.toTop();
        }

        private void of(RecordCursor baseCursor, SqlExecutionContext executionContext) throws SqlException {
            this.baseCursor = baseCursor;
            isRecordChainBuilt = false;
            recordChainOffset = -1;
            circuitBreaker = executionContext.getCircuitBreaker();
            if (!isOpen) {
                isOpen = true;
                recordChain.setSymbolTableResolver(this);
                // Bind the per-query tracker on the record store, sort buffers and each
                // window function's map before their backing is allocated under it.
                final MemoryTracker memoryTracker = executionContext.getMemoryTracker();
                recordChain.setMemoryTracker(memoryTracker);
                reopenSortBuffers(memoryTracker);
                for (int i = 0, n = allFunctions.size(); i < n; i++) {
                    allFunctions.getQuick(i).setMemoryTracker(memoryTracker);
                }
                reopen(allFunctions);
                if (windowMapGroups != null) {
                    // After the functions and needing nothing from Function.init below: what
                    // this allocates is map backing, and nothing here evaluates a key. An
                    // expression-keyed group does read through compiled PARTITION BY terms,
                    // and they are a member function's own, borrowed - so the Function.init
                    // below binds them along with that function, well before the first
                    // traversal reads a row.
                    windowMapGroups.reopen(memoryTracker);
                }
            }
            Function.init(allFunctions, this, executionContext, null);
            if (orderedGroupCount > 0) {
                final long expectedRows = baseCursor.sizeEstimate();
                for (int i = 0; i < orderedGroupCount; i++) {
                    sortBuffers.getQuick(i).of(this, expectedRows);
                }
            }
        }

        private void reopen(ObjList<?> list) {
            for (int i = 0, n = list.size(); i < n; i++) {
                if (list.getQuick(i) instanceof Reopenable r) {
                    r.reopen();
                }
            }
        }

        private void reopenSortBuffers(MemoryTracker memoryTracker) {
            for (int i = 0; i < orderedGroupCount; i++) {
                final WindowSortBuffer buffer = sortBuffers.getQuick(i);
                // Bind before reopen() so the first allocation is charged to the tracker.
                buffer.setMemoryTracker(memoryTracker);
                buffer.reopen();
            }
        }
    }
}
