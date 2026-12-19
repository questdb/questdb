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

package io.questdb.griffin.engine.join;

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapMemory;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Transient;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * Nested Loop with filter join.
 * Iterates on master factory in outer loop and on slave factory in inner loop
 * and returns all row pairs matching filter plus all unmatched rows from master factory.
 * With the outer join check, the join reads the {@link RightOuterJoinRecord} of a RIGHT or FULL join, see
 * {@link RightOuterJoinRecordSource}, whose master side holds the master of this join: each row that the RIGHT or FULL
 * join NULL-extended on its master side returns once, with no slave row and without the filter evaluating. The joins
 * between the two read their masters row by row, so the record describes the master row this join reads.
 * <p>
 * With a memo, the join keys the slave rows that pass the filter with a master row by the values of the master columns
 * the filter reads, see {@link MemoizedNestedLoopLeftRecordCursor}: a later master row with the same values reads them
 * again by row id, without the filter evaluating.
 */
public class NestedLoopLeftJoinRecordCursorFactory extends AbstractJoinRecordCursorFactory {
    /**
     * The most memory a cursor's memo takes: its map of keys and the row ids of the slave rows they matched, unless the
     * budget of the light hash join's chain caps the row ids lower. The join without a memo holds no rows, while the
     * memo holds a key per master row it missed and a row id per slave row each key matched, which grows with the
     * inputs: this keeps the memo of a large join within a bounded share of memory. 64 MiB hold over five million row
     * ids, or over a million keys of eight bytes.
     */
    public static final long MEMO_MAX_HEAP_SIZE = 64L * 1_024 * 1_024;
    /**
     * The lookups after which a cursor checks, once per execution, that the master values repeat often enough for its
     * memo to pay. Until then, master values that never repeat cost at most this many inserts of a key, while values
     * that repeat after fewer than seven eighths of it, about 114,000 other values, pass the check: interleaved series
     * of thousands of devices keep their memo.
     */
    public static final int MEMO_CHECK_LOOKUPS = 131_072;
    /**
     * The fewest of the first {@link #MEMO_CHECK_LOOKUPS} lookups that hit for a cursor to keep its memo: an eighth.
     * Beyond the scan the join without a memo does too, a miss costs a lookup and the insert of the key and its row ids,
     * while a hit saves the scan of the slave, at least {@link #MEMO_MIN_SLAVE_ROWS} rows. Below an eighth of hits,
     * each hit has to save the cost of seven misses, a scan of hundreds of slave rows, for the memo to pay: the cursor
     * frees the memo and scans the slave for every row from then on, giving up its gain only over a long slave whose
     * keys rarely repeat.
     */
    public static final int MEMO_CHECK_MIN_HITS = MEMO_CHECK_LOOKUPS / 8;
    /**
     * The most memory the row ids of a cursor's memo take, unless the budget of the light hash join's chain is smaller.
     * The chain doubles as it grows, so this leaves a sixteenth of {@link #MEMO_MAX_HEAP_SIZE} for the map to double
     * into: without it, the chain's last doubling to the whole budget would never fit beside a map.
     */
    public static final long MEMO_MAX_ROW_IDS_SIZE = MEMO_MAX_HEAP_SIZE - MEMO_MAX_HEAP_SIZE / 16;
    /**
     * The fewest slave rows over which a cursor keeps its memo. A master row the memo holds costs a lookup of its key
     * and a read by row id per slave row that matched, one it misses costs the scan, the lookup and the insert of the
     * key. Below 16 slave rows, a scan that evaluates a simple comparison on each row costs about as much as the lookup
     * alone, so the memo saves little on its hits and adds to each miss, and the cursor scans the slave for every row.
     */
    public static final int MEMO_MIN_SLAVE_ROWS = 16;
    private static final ArrayColumnTypes MEMO_VALUE_TYPES = new ArrayColumnTypes();
    private final boolean isOuterJoinChecked;
    private final @Nullable IntList memoKeyIndexes;
    private NestedLoopLeftRecordCursor cursor;
    private Function filter;

    public NestedLoopLeftJoinRecordCursorFactory(
            RecordMetadata metadata,
            RecordCursorFactory masterFactory,
            RecordCursorFactory slaveFactory,
            int columnSplit,
            @NotNull Function filter,
            @NotNull Record nullRecord,
            @Nullable RightOuterJoinRecordSource outerJoin
    ) {
        this(null, metadata, masterFactory, slaveFactory, columnSplit, filter, nullRecord, outerJoin, null, null, null);
    }

    /**
     * {@code memoKeySink} writes the values of the master columns at {@code memoKeyIndexes}, which the filter reads, as
     * a key of {@code memoKeyTypes}; all three are null for a join without a memo, and {@code configuration} sizes the
     * memo. A join with a memo reads its slave back by row id, so the slave supports random access.
     */
    public NestedLoopLeftJoinRecordCursorFactory(
            @Nullable CairoConfiguration configuration,
            RecordMetadata metadata,
            RecordCursorFactory masterFactory,
            RecordCursorFactory slaveFactory,
            int columnSplit,
            @NotNull Function filter,
            @NotNull Record nullRecord,
            @Nullable RightOuterJoinRecordSource outerJoin,
            @Nullable RecordSink memoKeySink,
            @Transient @Nullable ColumnTypes memoKeyTypes,
            @Nullable IntList memoKeyIndexes
    ) {
        super(metadata, null, masterFactory, slaveFactory);
        assert (memoKeySink == null) == (memoKeyIndexes == null) && (memoKeySink == null) == (memoKeyTypes == null)
                && (memoKeySink == null || configuration != null) : "memo is partially given";
        assert memoKeySink == null || slaveFactory.recordCursorSupportsRandomAccess() : "memoized slave lacks random access";
        this.filter = filter;
        this.isOuterJoinChecked = outerJoin != null;
        this.memoKeyIndexes = memoKeyIndexes;
        try {
            this.cursor = memoKeySink == null
                    ? new NestedLoopLeftRecordCursor(columnSplit, filter, nullRecord, outerJoin)
                    : new MemoizedNestedLoopLeftRecordCursor(configuration, columnSplit, filter, nullRecord, outerJoin, memoKeySink, memoKeyTypes);
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
        }
    }

    @Override
    public boolean followedOrderByAdvice() {
        return masterFactory.followedOrderByAdvice();
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        RecordCursor masterCursor = masterFactory.getCursor(executionContext);
        RecordCursor slaveCursor = null;
        try {
            slaveCursor = slaveFactory.getCursor(executionContext);
            slaveCursor.setParquetDecodeHint(ParquetDecodeHint.SCATTERED);
            cursor.of(masterCursor, slaveCursor, executionContext);
            return cursor;
        } catch (Throwable ex) {
            Misc.free(masterCursor);
            Misc.free(slaveCursor);
            throw ex;
        }
    }

    @Override
    public int getScanDirection() {
        return masterFactory.getScanDirection();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    @Override
    public boolean supportsUpdateRowId(TableToken tableToken) {
        return masterFactory.supportsUpdateRowId(tableToken);
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Nested Loop Left Join");
        sink.attr("filter").val(filter);
        if (memoKeyIndexes != null) {
            sink.attr("memoKeys").val('[');
            for (int i = 0, n = memoKeyIndexes.size(); i < n; i++) {
                if (i > 0) {
                    sink.val(", ");
                }
                sink.putColumnName(memoKeyIndexes.getQuick(i));
            }
            sink.val(']');
        }
        if (isOuterJoinChecked) {
            sink.attr("outerJoinCheck").val(true);
        }
        sink.child(masterFactory);
        sink.child(slaveFactory);
    }

    @Override
    protected void _close() {
        final NestedLoopLeftRecordCursor cursor = this.cursor;
        this.cursor = null;
        final Function filter = this.filter;
        this.filter = null;
        Throwable failure = closeJoinOwnersBestEffort();
        // the cursor releases the filter's cursor state on close, so it closes before the filter
        failure = Misc.freeBestEffort(failure, cursor);
        failure = Misc.freeBestEffort(failure, filter);
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Keeps a memo of the slave rows that pass the filter with a master row, keyed by the values of the master columns
     * the filter reads: the slave yields the same rows at the same row ids on every rewind and the filter gives a pair
     * of rows the same answer on every evaluation, so a master row with the values of an earlier one matches the slave
     * rows that row matched. The cursor reads those again by row id, in the order the scan found them, and returns a
     * master row that matched none once with no slave row, without evaluating the filter. It scans the slave for a
     * master row the memo misses, as the join without a memo does, appends the row id of each slave row that passes to
     * {@link #memoRows}, and stores the key with the run of row ids once the scan ends.
     * <p>
     * The memo holds the rows of one execution: it stays across a rewind and empties when the cursor opens. Over a slave
     * of fewer than {@link #MEMO_MIN_SLAVE_ROWS} rows the cursor keeps no memo; when the slave cursor does not know its
     * size, the first full scan counts the rows and stores nothing. The cursor allocates the memo for the first master
     * row it looks up.
     * <p>
     * The memo holds bounded memory and fails no query:
     * <ul>
     *     <li>the map and the row ids together take at most {@link #MEMO_MAX_HEAP_SIZE}, the row ids at most
     *     {@link #MEMO_MAX_ROW_IDS_SIZE}: the cursor stores no more keys once the map's next growth, or the chain's,
     *     would pass it, and goes on reading the keys it stored. Once the row ids reach the budget, the cursor still
     *     stores the keys that match no slave row, which cost the most to scan for, while the map fits;</li>
     *     <li>a query with a memory limit keeps no memo: the memo would take memory the operators the query needs may
     *     not find under the limit, and the join scans the slave for every row, as the join without a memo does;</li>
     *     <li>when the memo fails to open or its map fails to grow, the cursor frees the memo and scans the slave for
     *     every row from then on.</li>
     * </ul>
     * Once the memo has looked up {@link #MEMO_CHECK_LOOKUPS} keys, the cursor frees it unless at least
     * {@link #MEMO_CHECK_MIN_HITS} of them hit, and scans the slave for every row from then on; it checks once per
     * execution, so master values that repeat only past the first lookups keep no memo.
     */
    private static class MemoizedNestedLoopLeftRecordCursor extends NestedLoopLeftRecordCursor {
        // The cursor counts the slave rows while it scans the slave for the first time, and stores no key.
        private static final int MEMO_COUNTING = 0;
        // The cursor scans the slave for every master row: the slave holds too few rows, the query has a memory limit,
        // or the memo was freed: it failed, or too few of its first lookups hit.
        private static final int MEMO_OFF = 2;
        // The cursor looks up the key of every master row in the memo, and stores the key of a row it misses.
        private static final int MEMO_ON = 1;
        // The slave holds enough rows, and the cursor opens the memo for the first master row.
        private static final int MEMO_UNOPENED = 3;
        // The key of a master row: the first index of its run of row ids in memoRows and their count.
        private final Map memo;
        private final RecordSink memoKeySink;
        // The row ids of the slave rows that matched, the run of each key in the order the scan found them.
        private final LongChain memoRows;
        // The most bytes memoRows grows to, see LongChain.
        private final long memoRowsMaxSize;
        // The row ids are at the budget: the cursor stores only keys that match no slave row.
        private boolean isChainFull;
        // The map is at the budget: the cursor stores no more keys.
        private boolean isMapFull;
        private boolean isRecording;
        private boolean isReplaying;
        private boolean isScanning;
        private Record masterRecord;
        // The lookups that found their key, and all lookups, since the memo opened.
        private long memoHitCount;
        private long memoLookupCount;
        // The row ids memoRows holds, and the most it holds before it grows.
        private long memoRowCapacity;
        private long memoRowCount;
        private int memoState;
        private @Nullable MemoryTracker memoryTracker;
        private long recordLo;
        private long replayHi;
        private long replayIndex;
        private long scannedRowCount;
        private Record slaveRecord;
        private Record slaveRecordB;

        private MemoizedNestedLoopLeftRecordCursor(
                CairoConfiguration configuration,
                int columnSplit,
                Function filter,
                Record nullRecord,
                @Nullable RightOuterJoinRecordSource outerJoin,
                RecordSink memoKeySink,
                @Transient ColumnTypes memoKeyTypes
        ) {
            super(columnSplit, filter, nullRecord, outerJoin);
            this.memoKeySink = memoKeySink;
            // Lazy: the memo allocates nothing until the cursor opens it, see openMemo().
            this.memo = MapFactory.createUnorderedMap(configuration, memoKeyTypes, MEMO_VALUE_TYPES, false, false);
            final long pageSize = configuration.getSqlHashJoinLightValuePageSize();
            final int maxPages = (int) Math.min(configuration.getSqlHashJoinLightValueMaxPages(), Math.max(1, MEMO_MAX_ROW_IDS_SIZE / pageSize));
            this.memoRows = new LongChain(pageSize, maxPages, true);
            this.memoRowsMaxSize = pageSize * maxPages;
        }

        @Override
        public void close() {
            try {
                super.close();
            } finally {
                freeMemo();
                memoryTracker = null;
            }
        }

        @Override
        public boolean hasNext() {
            while (true) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                if (isMasterHasNextPending) {
                    masterHasNext = masterCursor.hasNext();
                    assert !masterHasNext || outerJoin == null || outerJoinRecord != null : "master row of an unopened RIGHT or FULL join";
                    if (masterHasNext && outerJoinRecord != null) {
                        final boolean hasMaster = outerJoinRecord.hasMaster();
                        record.hasSlave(hasMaster);
                        if (!hasMaster) {
                            return true;
                        }
                    }
                    isMasterHasNextPending = false;
                    if (masterHasNext) {
                        openMasterRow();
                    }
                }

                if (!masterHasNext) {
                    return false;
                }

                if (isReplaying) {
                    if (replayIndex < replayHi) {
                        slaveCursor.recordAt(slaveRecordB, memoRows.valueAt(replayIndex++));
                        isMatch = true;
                        return true;
                    }
                } else if (isScanning) {
                    while (slaveCursor.hasNext()) {
                        circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                        scannedRowCount++;
                        if (filter.getBool(record)) {
                            if (isRecording) {
                                recordMatch();
                            }
                            isMatch = true;
                            return true;
                        }
                    }
                    closeScan();
                }

                if (!isMatch) {
                    isMatch = true;
                    record.hasSlave(false);
                    return true;
                }

                isMatch = false;
                isReplaying = false;
                isMasterHasNextPending = true;
            }
        }

        @Override
        public void toTop() {
            super.toTop();
            isReplaying = false;
            isScanning = false;
            isRecording = false;
            if (memoState == MEMO_COUNTING) {
                scannedRowCount = 0;
            }
        }

        // Frees the memo after it failed to open or grow, when the map may hold the key it was adding without its value,
        // or after too few of its first lookups hit. The cursor scans the slave for every row from then on.
        private void abandonMemo() {
            memoState = MEMO_OFF;
            freeMemo();
            MemoryTracker.publishResourceMemoryCurrentThread();
        }

        // Ends the scan of the slave for the current master row, and stores the key of a row the memo missed.
        private void closeScan() {
            isScanning = false;
            slaveCursor.toTop();
            if (memoState == MEMO_COUNTING) {
                if (scannedRowCount < MEMO_MIN_SLAVE_ROWS) {
                    memoState = MEMO_OFF;
                } else {
                    openMemo();
                }
            } else if (isRecording) {
                isRecording = false;
                storeKey();
            }
        }

        // The memo of a closed cursor allocates nothing, and freeing it again frees nothing.
        private void freeMemo() {
            Misc.free(memo);
            Misc.free(memoRows);
        }

        // Whether the memo fits its budget once the chain grows by chainGrowth bytes, keeping room for the map to
        // double: the map grows to twice its size once it fills, on the insert of a key.
        private boolean fitsBudget(long chainGrowth) {
            final long mapBytes = MapMemory.allocatedBytes(memo);
            return memoRows.getHeapSize() + chainGrowth + 2 * mapBytes <= MEMO_MAX_HEAP_SIZE;
        }

        // Looks up the key of the master row, and returns whether the memo holds it.
        private boolean lookUpKey() {
            memoLookupCount++;
            try {
                final MapKey key = memo.withKey();
                key.put(masterRecord, memoKeySink);
                final MapValue value = key.findValue();
                if (value != null) {
                    memoHitCount++;
                    replayIndex = value.getLong(0);
                    replayHi = replayIndex + value.getLong(1);
                    return true;
                }
                isRecording = !isMapFull;
                recordLo = memoRowCount;
                return false;
            } catch (CairoException e) {
                // a key the map writes to its heap may not fit the memory the process may use
                abandonMemo();
                return false;
            }
        }

        // Looks up the key of the master row: reads the slave rows the key matched again, or scans the slave.
        private void openMasterRow() {
            if (memoState == MEMO_UNOPENED) {
                openMemo();
            }
            if (memoState == MEMO_ON && memoLookupCount == MEMO_CHECK_LOOKUPS && memoHitCount < MEMO_CHECK_MIN_HITS) {
                abandonMemo();
            }
            if (memoState == MEMO_ON && lookUpKey()) {
                isReplaying = true;
                record.of(masterRecord, slaveRecordB);
                return;
            }
            isScanning = true;
            record.of(masterRecord, slaveRecord);
        }

        private void openMemo() {
            try {
                memo.setMemoryTracker(memoryTracker);
                memoRows.setMemoryTracker(memoryTracker);
                memo.reopen();
                memoRows.reopen();
                memoRowCount = 0;
                memoHitCount = 0;
                memoLookupCount = 0;
                memoRowCapacity = memoRows.getHeapSize() / LongChain.CHAIN_VALUE_SIZE;
                memoState = MEMO_ON;
            } catch (CairoException e) {
                abandonMemo();
                return;
            }
            if (!fitsBudget(0)) {
                // the configured first page of the chain leaves the map no room
                abandonMemo();
            }
        }

        // Appends the row id of the slave row that passed, unless the row ids are at their budget: the cursor then
        // stores only keys that match no slave row.
        private void recordMatch() {
            if (isChainFull) {
                isRecording = false;
                return;
            }
            if (memoRowCount == memoRowCapacity) {
                // the chain doubles, or grows to its own budget
                final long heapSize = memoRows.getHeapSize();
                final long growth = Math.min(heapSize << 1, memoRowsMaxSize) - heapSize;
                if (growth <= 0 || !fitsBudget(growth)) {
                    isRecording = false;
                    isChainFull = true;
                    return;
                }
            }
            try {
                memoRows.put(slaveRecord.getRowId(), -1);
                if (++memoRowCount > memoRowCapacity) {
                    memoRowCapacity = memoRows.getHeapSize() / LongChain.CHAIN_VALUE_SIZE;
                }
            } catch (CairoException e) {
                // the chain failed to grow, and holds the row ids it held
                isRecording = false;
                isChainFull = true;
            }
        }

        private void storeKey() {
            final long count = memoRowCount - recordLo;
            try {
                final MapKey key = memo.withKey();
                key.put(masterRecord, memoKeySink);
                final MapValue value = key.createValue();
                // the lookup missed the key when the scan began, and only the end of a scan stores one
                assert value.isNew() : "memo key stored twice";
                value.putLong(0, recordLo);
                value.putLong(1, count);
                if (!fitsBudget(0)) {
                    isMapFull = true;
                }
            } catch (CairoException e) {
                abandonMemo();
            }
        }

        @Override
        void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext executionContext) throws SqlException {
            // the memo of an earlier execution, held under the tracker of that execution
            freeMemo();
            memoryTracker = executionContext.getMemoryTracker();
            if (memoryTracker != null && memoryTracker.getLimit() > 0) {
                memoState = MEMO_OFF;
            } else {
                final long slaveSize = slaveCursor.size();
                memoState = slaveSize < 0 ? MEMO_COUNTING : slaveSize < MEMO_MIN_SLAVE_ROWS ? MEMO_OFF : MEMO_UNOPENED;
            }
            isChainFull = false;
            isMapFull = false;
            isRecording = false;
            isReplaying = false;
            isScanning = false;
            scannedRowCount = 0;
            masterRecord = masterCursor.getRecord();
            slaveRecord = slaveCursor.getRecord();
            slaveRecordB = slaveCursor.getRecordB();
            super.of(masterCursor, slaveCursor, executionContext);
        }
    }

    private static class NestedLoopLeftRecordCursor extends AbstractJoinCursor {
        final Function filter;
        final @Nullable RightOuterJoinRecordSource outerJoin;
        final OuterJoinRecord record;
        private final JoinSymbolTableSource filterSymbolTableSource;
        SqlExecutionCircuitBreaker circuitBreaker;
        boolean isMasterHasNextPending;
        boolean isMatch;
        boolean masterHasNext;
        @Nullable RightOuterJoinRecord outerJoinRecord;

        public NestedLoopLeftRecordCursor(int columnSplit, Function filter, Record nullRecord, @Nullable RightOuterJoinRecordSource outerJoin) {
            super(columnSplit);
            this.outerJoin = outerJoin;
            this.record = new OuterJoinRecord(columnSplit, nullRecord);
            this.filter = filter;
            this.filterSymbolTableSource = new JoinSymbolTableSource(columnSplit);
            this.isMatch = false;
        }

        @Override
        public void close() {
            try {
                super.close();
            } finally {
                filter.cursorClosed();
            }
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        protected boolean isSlaveNullExtended() {
            return true;
        }

        @Override
        public boolean hasNext() {
            while (true) {
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                if (isMasterHasNextPending) {
                    masterHasNext = masterCursor.hasNext();
                    assert !masterHasNext || outerJoin == null || outerJoinRecord != null : "master row of an unopened RIGHT or FULL join";
                    if (masterHasNext && outerJoinRecord != null) {
                        final boolean hasMaster = outerJoinRecord.hasMaster();
                        record.hasSlave(hasMaster);
                        if (!hasMaster) {
                            return true;
                        }
                    }
                    isMasterHasNextPending = false;
                }

                if (!masterHasNext) {
                    return false;
                }

                while (slaveCursor.hasNext()) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                    if (filter.getBool(record)) {
                        isMatch = true;
                        return true;
                    }
                }

                if (!isMatch) {
                    isMatch = true;
                    record.hasSlave(false);
                    return true;
                }

                isMatch = false;
                slaveCursor.toTop();
                record.hasSlave(true);
                isMasterHasNextPending = true;
            }
        }

        @Override
        public boolean isKnownEmpty() {
            return masterCursor.isKnownEmpty();
        }

        @Override
        public long preComputedStateSize() {
            return masterCursor.preComputedStateSize() + slaveCursor.preComputedStateSize();
        }

        @Override
        public long size() {
            return -1;
        }

        @Override
        public void toTop() {
            masterCursor.toTop();
            slaveCursor.toTop();
            filter.toTop();
            isMatch = false;
            isMasterHasNextPending = true;
            record.hasSlave(true);
        }

        void of(RecordCursor masterCursor, RecordCursor slaveCursor, SqlExecutionContext executionContext) throws SqlException {
            // filter.init() resolves symbols through a source over the master/slave cursors. Adopt the
            // cursors last so an init() throw leaves them unset: the getCursor() catch closes them, and
            // close() must not close them again after the child factories freed their functions.
            filterSymbolTableSource.of(masterCursor, slaveCursor);
            filter.init(filterSymbolTableSource, executionContext);
            record.of(masterCursor.getRecord(), slaveCursor.getRecord());
            isMasterHasNextPending = true;
            isMatch = false;
            circuitBreaker = executionContext.getCircuitBreaker();
            // the master cursor is open, so the RIGHT or FULL join under it opened its cursor unless a gate between the
            // two holds no row, see RightOuterJoinRecordSource
            outerJoinRecord = outerJoin != null ? outerJoin.getRightOuterJoinRecord() : null;
            this.masterCursor = masterCursor;
            this.slaveCursor = slaveCursor;
        }
    }

    static {
        MEMO_VALUE_TYPES.add(ColumnType.LONG);
        MEMO_VALUE_TYPES.add(ColumnType.LONG);
    }
}
