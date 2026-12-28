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

package io.questdb.legacy.griffin.engine.groupby;

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.IndexFrameCursor;
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.SymbolMapReaderImpl;
import io.questdb.cairo.idx.IndexFrame;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SingleSymbolFilter;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.EmptyTableRecordCursor;
import io.questdb.griffin.engine.groupby.LongNullUtils;
import io.questdb.griffin.engine.groupby.TimestampSampler;
import io.questdb.legacy.griffin.SqlKeywords;
import io.questdb.legacy.griffin.SqlUtil;
import io.questdb.legacy.griffin.model.ExpressionNode;
import io.questdb.legacy.griffin.model.QueryColumn;
import io.questdb.std.BitmapIndexUtilsNative;
import io.questdb.std.Decimals;
import io.questdb.std.DirectLongList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.NotNull;

import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_ASC;

public class SampleByFirstLastRecordCursorFactory extends AbstractRecordCursorFactory {
    private static final int FIRST_OUT_INDEX = 0;
    private static final int ITEMS_PER_OUT_ARRAY_SHIFT = 2;
    private static final int LAST_OUT_INDEX = 1;
    private static final int TIMESTAMP_OUT_INDEX = 2;
    private final LongList crossFrameRow;
    private final int[] firstLastIndexByCol;
    private final int groupBySymbolColIndex;
    private final boolean[] isKeyColumn;
    private final int maxSamplePeriodSize;
    private final int pageSize;
    private final int[] queryToFrameColumnMapping;
    private final SingleSymbolFilter symbolFilter;
    private final int timestampIndex;
    private RecordCursorFactory base;
    private SampleByFirstLastRecordCursor cursor;
    private int groupByTimestampIndex = -1;
    private Function offsetFunc;
    private DirectLongList rowIdOutAddress;
    private Function sampleFromFunc;
    private DirectLongList samplePeriodAddress;
    private Function sampleToFunc;
    private Function timezoneNameFunc;

    public SampleByFirstLastRecordCursorFactory(
            @NotNull CairoConfiguration configuration,
            RecordCursorFactory base,
            TimestampSampler timestampSampler,
            GenericRecordMetadata groupByMetadata,
            ObjList<QueryColumn> columns,
            RecordMetadata metadata,
            Function timezoneNameFunc,
            int timezoneNameFuncPos,
            Function offsetFunc,
            int offsetFuncPos,
            int timestampIndex,
            SingleSymbolFilter symbolFilter,
            int configPageSize,
            Function sampleFromFunc,
            int sampleFromFuncPos,
            Function sampleToFunc,
            int sampleToFuncPos
    ) throws SqlException {
        super(groupByMetadata);
        try {
            this.base = base;
            // adopt the temporal parameter functions first, so close() reaches them if the
            // remainder of the construction throws
            this.timezoneNameFunc = timezoneNameFunc;
            this.offsetFunc = offsetFunc;
            this.sampleFromFunc = sampleFromFunc;
            this.sampleToFunc = sampleToFunc;
            groupBySymbolColIndex = symbolFilter.getColumnIndex();
            queryToFrameColumnMapping = new int[columns.size()];
            firstLastIndexByCol = new int[columns.size()];
            isKeyColumn = new boolean[columns.size()];
            crossFrameRow = new LongList(columns.size());
            crossFrameRow.setPos(columns.size());
            this.timestampIndex = timestampIndex;
            buildFirstLastIndex(firstLastIndexByCol, queryToFrameColumnMapping, metadata, columns, timestampIndex, isKeyColumn);
            int blockSize = metadata.getIndexValueBlockCapacity(groupBySymbolColIndex);
            pageSize = configPageSize < 16 ? Math.max(blockSize, 16) : configPageSize;
            maxSamplePeriodSize = pageSize * 4;
            // Fixed-size scratch (samplePeriodAddress reset per frame), so global-counter only;
            // the frame memory pool, which scales with the data, carries the per-query tracker.
            int outSize = pageSize << ITEMS_PER_OUT_ARRAY_SHIFT;
            rowIdOutAddress = new DirectLongList(outSize, MemoryTag.NATIVE_SAMPLE_BY_LONG_LIST);
            rowIdOutAddress.setPos(outSize);
            samplePeriodAddress = new DirectLongList(pageSize, MemoryTag.NATIVE_SAMPLE_BY_LONG_LIST);
            this.symbolFilter = symbolFilter;
            cursor = new SampleByFirstLastRecordCursor(
                    configuration,
                    timestampSampler,
                    metadata.getColumnType(timestampIndex),
                    timezoneNameFunc,
                    timezoneNameFuncPos,
                    offsetFunc,
                    offsetFuncPos,
                    sampleFromFunc,
                    sampleFromFuncPos,
                    sampleToFunc,
                    sampleToFuncPos
            );
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
        }
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    @Override
    public boolean hasNonNullTimestamp() {
        return getMetadata().getTimestampIndex() >= 0 && base.hasNonNullTimestamp();
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        // Consult the breaker at open, so even the empty paths below (no matching symbol key, or a
        // base scan that yields no rows) still observe cancellation and stay cancellable.
        executionContext.getCircuitBreaker().statefulThrowExceptionIfTrippedTimeThrottledOrYield();
        // pageFrameCursor must be acquired before the groupByIndexKey lookup
        final PageFrameCursor pageFrameCursor = base.getPageFrameCursor(executionContext, ORDER_ASC);
        final int groupByIndexKey = symbolFilter.getSymbolFilterKey();
        if (groupByIndexKey == SymbolMapReader.VALUE_NOT_FOUND) {
            Misc.free(pageFrameCursor);
            return EmptyTableRecordCursor.INSTANCE;
        }

        try {
            cursor.of(
                    base.getMetadata(),
                    pageFrameCursor,
                    groupByIndexKey,
                    executionContext
            );
            return cursor;
        } catch (Throwable e) {
            Misc.free(pageFrameCursor);
            throw e;
        }
    }

    @Override
    public boolean isStableAcrossRewinds() {
        return RecordCursorFactory.isFunctionStableWithinExecution(timezoneNameFunc)
                && RecordCursorFactory.isFunctionStableWithinExecution(offsetFunc)
                && RecordCursorFactory.isFunctionStableWithinExecution(sampleFromFunc)
                && RecordCursorFactory.isFunctionStableWithinExecution(sampleToFunc)
                && base.isStableAcrossRewinds();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return false;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("SampleByFirstLast");
        sink.attr("keys");
        boolean first = true;
        sink.val('[');
        for (int i = 0; i < isKeyColumn.length; i++) {
            if (isKeyColumn[i]) {
                if (first) {
                    first = false;
                } else {
                    sink.val(", ");
                }
                sink.putBaseColumnName(queryToFrameColumnMapping[i]);
            }
        }
        sink.val(']');
        sink.attr("values");
        first = true;
        sink.val('[');
        for (int i = 0; i < isKeyColumn.length; i++) {
            if (!isKeyColumn[i]) {
                if (first) {
                    first = false;
                } else {
                    sink.val(", ");
                }
                sink.val(firstLastIndexByCol[i] == LAST_OUT_INDEX ? "last" : "first").val('(');
                sink.putBaseColumnName(queryToFrameColumnMapping[i]);
                sink.val(')');
            }
        }
        sink.val(']');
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

    private static long findSafeIndexFrameSize(IndexFrame indexFrame, long partitionFrameHi) {
        long frameAddress = indexFrame.getAddress();
        if (frameAddress == 0) {
            return indexFrame.getSize();
        }
        long safeFrameSize = indexFrame.getSize();
        for (long p = frameAddress + (indexFrame.getSize() - 1) * Long.BYTES; p >= frameAddress; p -= Long.BYTES) {
            if (Unsafe.getLong(p) < partitionFrameHi) {
                break;
            }
            safeFrameSize--;
        }
        return safeFrameSize;
    }

    private void buildFirstLastIndex(
            int[] firstLastIndex,
            int[] queryToFrameColumnMapping,
            RecordMetadata metadata,
            ObjList<QueryColumn> columns,
            int timestampIndex,
            boolean[] isKeyColumn
    ) throws SqlException {
        for (int i = 0, n = firstLastIndex.length; i < n; i++) {
            QueryColumn column = columns.getQuick(i);
            ExpressionNode ast = column.getAst();
            int resultSetColumnType = getMetadata().getColumnType(i);
            if (ast.rhs != null) {
                if (SqlKeywords.isLastKeyword(ast.token)) {
                    firstLastIndex[i] = LAST_OUT_INDEX;
                } else if (SqlKeywords.isFirstKeyword(ast.token)) {
                    firstLastIndex[i] = FIRST_OUT_INDEX;
                } else {
                    throw SqlException.$(ast.position, "expected first() or last() functions but got ").put(ast.token);
                }
                // Defensive uniformity, not reachable with a protected token: ast.rhs.token names a
                // physical page-frame column here, which arrives unquoted, so getColumnIndex's
                // protected-alias strip-retry never fires - no test drives it through this path.
                int underlyingColIndex = SqlUtil.getColumnIndex(metadata, ast.rhs.token);
                queryToFrameColumnMapping[i] = underlyingColIndex;

                int underlyingType = metadata.getColumnType(underlyingColIndex);
                int pow2 = ColumnType.pow2SizeOf(resultSetColumnType);
                if (underlyingType != resultSetColumnType || pow2 < 0 || pow2 > 3) {
                    throw SqlException.$(ast.position, "column \"")
                            .put(metadata.getColumnName(underlyingColIndex))
                            .put("\": first(), last() is not supported on data type ")
                            .put(ColumnType.nameOf(underlyingType))
                            .put(" ");
                }
            } else {
                int underlyingColIndex = SqlUtil.getColumnIndex(metadata, ast.token);
                isKeyColumn[i] = true;
                queryToFrameColumnMapping[i] = underlyingColIndex;
                if (underlyingColIndex == timestampIndex) {
                    groupByTimestampIndex = i;
                }
            }
        }
    }

    @Override
    protected void _close() {
        final RecordCursorFactory base = this.base;
        this.base = null;
        final SampleByFirstLastRecordCursor cursor = this.cursor;
        this.cursor = null;
        final Function offsetFunc = this.offsetFunc;
        this.offsetFunc = null;
        final DirectLongList rowIdOutAddress = this.rowIdOutAddress;
        this.rowIdOutAddress = null;
        final Function sampleFromFunc = this.sampleFromFunc;
        this.sampleFromFunc = null;
        final DirectLongList samplePeriodAddress = this.samplePeriodAddress;
        this.samplePeriodAddress = null;
        final Function sampleToFunc = this.sampleToFunc;
        this.sampleToFunc = null;
        final Function timezoneNameFunc = this.timezoneNameFunc;
        this.timezoneNameFunc = null;

        Throwable failure = Misc.freeBestEffort(null, cursor);
        failure = Misc.freeBestEffort(failure, base);
        failure = Misc.freeBestEffort(failure, rowIdOutAddress);
        failure = Misc.freeBestEffort(failure, samplePeriodAddress);
        // The factory is the lifetime owner of the temporal parameter functions (timezone,
        // offset, FROM, TO); the cursor only borrows them across the executions of this cached
        // factory. The generator accepts runtime-constant expressions here, which may own child
        // functions, so they must be closed exactly once.
        failure = Misc.freeBestEffort(failure, timezoneNameFunc);
        if (offsetFunc != timezoneNameFunc) {
            failure = Misc.freeBestEffort(failure, offsetFunc);
        }
        if (sampleFromFunc != timezoneNameFunc && sampleFromFunc != offsetFunc) {
            failure = Misc.freeBestEffort(failure, sampleFromFunc);
        }
        if (sampleToFunc != timezoneNameFunc && sampleToFunc != offsetFunc && sampleToFunc != sampleFromFunc) {
            failure = Misc.freeBestEffort(failure, sampleToFunc);
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    private class SampleByFirstLastRecordCursor extends AbstractSampleByCursor {
        private final static int CROSS_ROW_STATE_REFS_UPDATED = 2;
        private final static int CROSS_ROW_STATE_SAVED = 1;
        private final static int NONE = 0;
        private final static int STATE_DONE = 7;
        private final static int STATE_FETCH_NEXT_DATA_FRAME = 1;
        private final static int STATE_FETCH_NEXT_INDEX_FRAME = 3;
        private final static int STATE_OUT_BUFFER_FULL = 4;
        private final static int STATE_RETURN_LAST_ROW = 6;
        private final static int STATE_SEARCH = 5;
        private final static int STATE_START = 0;
        private final PageFrameAddressCache frameAddressCache;
        // Delta readers may have to materialize index hits. This cursor consumes one index frame
        // at a time, so one query-scoped buffer can be reused across all scanned partitions.
        private final DirectLongList indexFrameRows = new DirectLongList(64, MemoryTag.NATIVE_INDEX_READER, true);
        private final SampleByFirstLastRecord record = new SampleByFirstLastRecord();
        private final ObjList<SymbolTable> symbolTables = new ObjList<>();
        private SqlExecutionCircuitBreaker circuitBreaker;
        private int crossRowState;
        private long currentRow;
        private int frameCount = 0;
        private PageFrameCursor frameCursor;
        private long frameHi = -1;
        private long frameLo = -1;
        private PageFrameMemory frameMemory;
        private PageFrameMemoryPool frameMemoryPool;
        private long frameNextRowId = -1;
        private int groupBySymbolKey;
        private IndexFrameCursor indexCursor;
        private IndexFrame indexFrame;
        private int indexFramePosition = -1;
        private boolean initialized;
        private MemoryTracker memoryTracker;
        private long prevSamplePeriodOffset = 0;
        private int rowsFound;
        private long samplePeriodIndexOffset = 0;
        private long samplePeriodStart;
        private int state;

        public SampleByFirstLastRecordCursor(
                @NotNull CairoConfiguration configuration,
                TimestampSampler timestampSampler,
                int timestampType,
                Function timezoneNameFunc,
                int timezoneNameFuncPos,
                Function offsetFunc,
                int offsetFuncPos,
                Function sampleFromFunc,
                int sampleFromFuncPos,
                Function sampleToFunc,
                int sampleToFuncPos
        ) {
            super(
                    timestampSampler,
                    timestampType,
                    timezoneNameFunc,
                    timezoneNameFuncPos,
                    offsetFunc,
                    offsetFuncPos,
                    sampleFromFunc,
                    sampleFromFuncPos,
                    sampleToFunc,
                    sampleToFuncPos
            );
            frameAddressCache = new PageFrameAddressCache();
            frameMemoryPool = new PageFrameMemoryPool(configuration, 0L);
        }

        @Override
        public void close() {
            indexFrameRows.close();
            indexFrameRows.setMemoryTracker(null);
            Misc.free(frameMemoryPool);
            Misc.free(frameAddressCache);
            // symbolTables keeps its views, which hold no resources: of() reuses each one while its
            // column stays on the same reader.
            frameMemory = null;
            frameCursor = Misc.free(frameCursor);
            memoryTracker = null;
        }

        public long getNextTimestamp() {
            long lastTimestampLocUtc = localEpoch - tzOffset;
            long nextLastTimestampLoc = timestampSampler.nextTimestamp(localEpoch);
            if (nextLastTimestampLoc - tzOffset >= nextDstUtc) {
                tzOffset = rules.getOffset(nextLastTimestampLoc - tzOffset);
                nextDstUtc = rules.getNextDST(nextLastTimestampLoc - tzOffset);
                while (nextLastTimestampLoc - tzOffset <= lastTimestampLocUtc) {
                    nextLastTimestampLoc = timestampSampler.nextTimestamp(nextLastTimestampLoc);
                }
            }
            localEpoch = nextLastTimestampLoc;
            return localEpoch - tzOffset;
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            final SymbolTable symbolTable = symbolTables.getQuiet(columnIndex);
            return symbolTable != null ? symbolTable : frameCursor.getSymbolTable(queryToFrameColumnMapping[columnIndex]);
        }

        @Override
        public boolean hasNext() {
            // This loop never returns last found sample by row.
            // The reason is that last row() value can be changed on next page frame pass.
            // That's why the last row values are buffered (not only row id stored
            // but all the values needed) in crossFrameRow. Buffering values are unavoidable
            // since row ids of last() and first() are from different page frames.
            if (++currentRow < rowsFound - 1) {
                record.of(currentRow);
                return true;
            }

            return hasNext0();
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return frameCursor.newSymbolTable(queryToFrameColumnMapping[columnIndex]);
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public long size() {
            return -1;
        }

        public long startFrom(long timestamp) {
            // Skip initialization if timestamp is the same as last returned
            if (!initialized || timestamp != localEpoch - tzOffset) {
                // null rules means the timezone does not have daylight time changes
                if (rules != null) {
                    tzOffset = rules.getOffset(timestamp);
                    // we really need UTC timestamp to get offset correctly
                    // this will converge to UTC timestamp
                    tzOffset = rules.getOffset(timestamp + tzOffset);
                    nextDstUtc = rules.getNextDST(timestamp + tzOffset);
                }
                if (fixedOffset != Long.MIN_VALUE) {
                    localEpoch = timestampSampler.round(timestamp + tzOffset - fixedOffset) + fixedOffset;
                } else {
                    localEpoch = timestamp + tzOffset;
                }
                initialized = true;
            }
            return localEpoch - tzOffset;
        }

        @Override
        public void toTop() {
            frameCount = 0;
            currentRow = rowsFound = 0;
            frameNextRowId = frameLo = frameHi = -1;
            state = STATE_START;
            crossRowState = NONE;
            frameCursor.toTop();
            frameAddressCache.clear();
            frameMemoryPool.setMemoryTracker(memoryTracker);
            frameMemoryPool.of(frameAddressCache);
            frameMemory = null;
        }

        private void checkCrossRowAfterFoundBufferIterated() {
            if (crossRowState != NONE && rowsFound > 1) {
                // Copy last set of first(), last() RowIds from bottom of the previous output to the top
                long lastFoundIndex = (long) (rowsFound - 1) << ITEMS_PER_OUT_ARRAY_SHIFT;
                rowIdOutAddress.set(FIRST_OUT_INDEX, rowIdOutAddress.get(lastFoundIndex + FIRST_OUT_INDEX));
                rowIdOutAddress.set(LAST_OUT_INDEX, rowIdOutAddress.get(lastFoundIndex + LAST_OUT_INDEX));
                rowIdOutAddress.set(TIMESTAMP_OUT_INDEX, rowIdOutAddress.get(lastFoundIndex + TIMESTAMP_OUT_INDEX));
                crossRowState = CROSS_ROW_STATE_REFS_UPDATED;
            }

            if (crossRowState == CROSS_ROW_STATE_REFS_UPDATED) {
                saveFirstLastValuesToCrossFrameRowBuffer();
                crossRowState = CROSS_ROW_STATE_SAVED;
            }
        }

        private void checkSaveLastValues(boolean zeroRowLastIdUpdated) {
            if (crossRowState != NONE) {
                if (zeroRowLastIdUpdated) {
                    saveLastValuesToBuffer();
                    crossRowState = CROSS_ROW_STATE_SAVED;
                }
            } else if (rowsFound > 0) {
                saveFirstLastValuesToCrossFrameRowBuffer();
                crossRowState = CROSS_ROW_STATE_SAVED;
            }
        }

        private int fillSamplePeriodsUntil(long lastInDataTimestamp) {
            long nextTs = samplePeriodStart;
            long currentTs = Long.MIN_VALUE;
            nextTs = startFrom(nextTs);

            samplePeriodAddress.clear();
            for (int i = 0; i < maxSamplePeriodSize && currentTs <= lastInDataTimestamp; i++) {
                currentTs = nextTs;
                nextTs = getNextTimestamp();
                assert nextTs != currentTs : "uh-oh, we may have got into an infinite loop with ts " + nextTs;
                samplePeriodAddress.add(currentTs);
            }
            return (int) samplePeriodAddress.size();
        }

        // This method evaluates RecordCursor state
        // by using state machine.
        // Possible important states are:
        // - START
        // - FETCH_NEXT_DATA_FRAME
        // - FETCH_NEXT_INDEX_FRAME
        // - SEARCH
        // - RETURN_LAST_ROW
        // - DONE
        // State machine can switch states non-linear until DONE reached.
        private int getNextState(int state) {
            // This method should not change this.state field
            // but instead produce next state given incoming state parameter.
            // This way the method is enforced to change state and less the caller to loop forever.
            switch (state) {
                case STATE_START:
                    prevSamplePeriodOffset = samplePeriodIndexOffset = 0;
                    crossRowState = NONE;
                    samplePeriodStart = Numbers.LONG_NULL;
                    // Fall through to STATE_FETCH_NEXT_DATA_FRAME;

                case STATE_FETCH_NEXT_DATA_FRAME:
                    final PageFrame frame = frameCursor.next();
                    if (frame != null) {
                        frameAddressCache.add(frameCount, frame);
                        frameMemory = frameMemoryPool.navigateTo(frameCount++);
                        record.switchFrame();

                        // Switch to new page frame. Index rows are file rows (see PageFrame#getIndexRowLo()); the frame
                        // holds the rows it decoded, which a frame that resolves duplicates on read has fewer of than
                        // its index span.
                        frameNextRowId = frameLo = frame.getIndexRowLo();
                        frameHi = frameLo + frameMemory.getRowCount();
                        if (frameHi == frameLo) {
                            // The frame decoded no rows: nothing to search, and its pages hold nothing to read.
                            return STATE_FETCH_NEXT_DATA_FRAME;
                        }

                        // Re-fetch index cursor to correctly position it to frameNextRowId
                        IndexReader symbolIndexReader = frame.getIndexReader(groupBySymbolColIndex, IndexReader.DIR_FORWARD);
                        indexCursor = symbolIndexReader.getFrameCursor(
                                groupBySymbolKey,
                                frameLo,
                                frame.getIndexRowHi() - 1,
                                frameMemory.getSourceRowResolver(),
                                indexFrameRows
                        );

                        // Fall through to STATE_FETCH_NEXT_INDEX_FRAME;
                    } else {
                        return STATE_RETURN_LAST_ROW;
                    }

                case STATE_FETCH_NEXT_INDEX_FRAME:
                    indexFrame = indexCursor.nextIndexFrame();
                    indexFramePosition = 0;

                    long indexFrameAddress = indexFrame.getAddress();
                    if (indexFrame.getSize() == 0) {
                        // No rows in index for this page frame left, go to next page frame
                        frameNextRowId = frameHi;
                        // Jump back to fetch next page frame
                        return STATE_FETCH_NEXT_DATA_FRAME;
                    } else if (indexFrameAddress > 0 && Unsafe.getLong(indexFrameAddress) >= frameHi) {
                        // The index frame does not stop at the page frame's last row: its hits are sorted, and the
                        // first one already belongs to a later page frame. A page frame decoded from a parquet row
                        // group holds its own rows only, so the timestamp of that hit must not be read from it.
                        frameNextRowId = frameHi;
                        return STATE_FETCH_NEXT_DATA_FRAME;
                    }

                    if (samplePeriodStart == Numbers.LONG_NULL) {
                        long rowId = indexFrameAddress > 0 ? Unsafe.getLong(indexFrameAddress) : frameLo;
                        long offsetTimestampColumnAddress = frameMemory.getPageAddress(timestampIndex) - frameLo * Long.BYTES;
                        samplePeriodStart = Unsafe.getLong(offsetTimestampColumnAddress + rowId * Long.BYTES);
                        startFrom(samplePeriodStart);
                    }
                    // Fall to STATE_SEARCH;

                case STATE_OUT_BUFFER_FULL:
                case STATE_SEARCH:
                    int outPosition = crossRowState == NONE ? 0 : 1;
                    long offsetTimestampColumnAddress = frameMemory.getPageAddress(timestampIndex) - frameLo * Long.BYTES;
                    long iFrameAddress = indexFrame.getAddress();
                    long iFrameSize = findSafeIndexFrameSize(indexFrame, frameHi);
                    long lastIndexRowId = iFrameAddress > 0
                            ? Unsafe.getLong(iFrameAddress + (iFrameSize - 1) * Long.BYTES)
                            : Long.MAX_VALUE;
                    long lastInDataRowId = Math.min(lastIndexRowId, frameHi - 1);
                    long lastInDataTimestamp = Unsafe.getLong(offsetTimestampColumnAddress + lastInDataRowId * Long.BYTES);
                    int samplePeriodCount = fillSamplePeriodsUntil(lastInDataTimestamp);

                    rowsFound = BitmapIndexUtilsNative.findFirstLastInFrame(
                            outPosition,
                            frameNextRowId,
                            frameHi,
                            offsetTimestampColumnAddress,
                            frameLo,
                            iFrameAddress,
                            iFrameSize,
                            indexFramePosition,
                            samplePeriodAddress.getAddress(),
                            samplePeriodCount,
                            samplePeriodIndexOffset,
                            rowIdOutAddress.getAddress(),
                            pageSize
                    );

                    boolean firstRowLastRowIdUpdated = rowsFound < 0;
                    rowsFound = Math.abs(rowsFound);

                    // If first row last() RowId is updated
                    // re-copy last values to crossFrameRow
                    checkSaveLastValues(firstRowLastRowIdUpdated);

                    int lastOutIndex = rowsFound << ITEMS_PER_OUT_ARRAY_SHIFT;
                    prevSamplePeriodOffset = samplePeriodIndexOffset;
                    indexFramePosition = (int) rowIdOutAddress.get(lastOutIndex + FIRST_OUT_INDEX);
                    frameNextRowId = rowIdOutAddress.get(lastOutIndex + LAST_OUT_INDEX);
                    samplePeriodIndexOffset = rowIdOutAddress.get(lastOutIndex + TIMESTAMP_OUT_INDEX);
                    samplePeriodStart = samplePeriodAddress.get(samplePeriodIndexOffset - prevSamplePeriodOffset);

                    // decide what to do next
                    int newState;
                    if (frameNextRowId >= frameHi) {
                        // Page frame exhausted. Next time start from fetching new page frame
                        newState = STATE_FETCH_NEXT_DATA_FRAME;
                    } else if (indexFramePosition >= iFrameSize) {
                        // Index frame exhausted. Next time start from fetching new index frame
                        newState = iFrameAddress > 0 ? STATE_FETCH_NEXT_INDEX_FRAME : STATE_FETCH_NEXT_DATA_FRAME;
                    } else if (rowsFound == pageSize - 1) {
                        // output rows filled the output buffers or
                        newState = STATE_OUT_BUFFER_FULL;
                    } else if (samplePeriodIndexOffset - prevSamplePeriodOffset == maxSamplePeriodSize - 1) {
                        //  search came to the end of sample by periods
                        // re-fill periods and search again
                        newState = STATE_SEARCH;
                    } else {
                        // Page frame exhausted. Next time start from fetching new page frame
                        newState = STATE_FETCH_NEXT_DATA_FRAME;
                    }

                    if (rowsFound > 1) {
                        record.of(currentRow = 0);
                        newState = -newState;
                    }

                    // No rows to iterate, return where to continue from (fetching next data or index frame)
                    return newState;

                case STATE_RETURN_LAST_ROW:
                    if (crossRowState != NONE) {
                        record.of(currentRow = 0);
                        // Signal there is a row by returning negative value
                        return -STATE_DONE;
                    }
                    // Fall through to STATE_DONE;

                case STATE_DONE:
                    return STATE_DONE;

                default:
                    throw new UnsupportedOperationException("Invalid state " + state);
            }
        }

        private boolean hasNext0() {
            // Check if values from the last found sample by row have to be saved in crossFrameRow
            checkCrossRowAfterFoundBufferIterated();
            rowsFound = 0;

            while (state != STATE_DONE) {
                // The state machine fetches/searches page frames here; observe the breaker on every
                // transition so a long scan stays cancellable (a cold-open-only check would not).
                circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                state = getNextState(state);
                if (state < 0) {
                    state = -state;
                    return true;
                }
            }

            return false;
        }

        private void saveFirstLastValuesToCrossFrameRowBuffer() {
            // Copies column values of all columns to cross frame row buffer for found row with index 0
            for (int i = 0, length = firstLastIndexByCol.length; i < length; i++) {
                if (i == groupByTimestampIndex) {
                    long tsIndex = rowIdOutAddress.get(TIMESTAMP_OUT_INDEX) - prevSamplePeriodOffset;
                    crossFrameRow.set(i, samplePeriodAddress.get(tsIndex));
                } else {
                    long rowId = rowIdOutAddress.get(firstLastIndexByCol[i]);
                    saveRowIdValueToCrossRow(rowId, i);
                }
            }
        }

        private void saveFixedColToBufferWithLongAlignment(int index, LongList crossFrameRow, int columnType, long pageAddress, long rowId) {
            switch (ColumnType.pow2SizeOf(columnType)) {
                case 3:
                    crossFrameRow.set(index, Unsafe.getLong(pageAddress + (rowId << 3)));
                    break;
                case 2:
                    crossFrameRow.set(index, Unsafe.getInt(pageAddress + (rowId << 2)));
                    break;
                case 1:
                    crossFrameRow.set(index, Unsafe.getShort(pageAddress + (rowId << 1)));
                    break;
                case 0:
                    crossFrameRow.set(index, Unsafe.getByte(pageAddress + rowId));
                    break;
                default:
                    throw new CairoException().put("first(), last() cannot be used with column type ").put(ColumnType.nameOf(columnType));
            }
        }

        private void saveLastValuesToBuffer() {
            // Copies only last() column values of all columns to cross frame row buffer for found row with index 0
            for (int columnIndex = 0, length = firstLastIndexByCol.length; columnIndex < length; columnIndex++) {
                if (firstLastIndexByCol[columnIndex] == LAST_OUT_INDEX) {
                    // last() values only
                    saveRowIdValueToCrossRow(rowIdOutAddress.get(LAST_OUT_INDEX), columnIndex);
                }
            }
        }

        private void saveRowIdValueToCrossRow(long rowId, int columnIndex) {
            int columnType = getMetadata().getColumnType(columnIndex);
            int frameColIndex = queryToFrameColumnMapping[columnIndex];
            long pageAddress = frameMemory.getPageAddress(frameColIndex);
            if (pageAddress > 0) {
                saveFixedColToBufferWithLongAlignment(columnIndex, crossFrameRow, columnType, pageAddress, rowId);
            } else {
                crossFrameRow.set(columnIndex, LongNullUtils.getLongNull(columnType));
            }
        }

        void of(
                RecordMetadata metadata,
                PageFrameCursor frameCursor,
                int groupBySymbolKey,
                SqlExecutionContext sqlExecutionContext
        ) throws SqlException {
            this.frameCursor = frameCursor;
            this.groupBySymbolKey = groupBySymbolKey;
            this.circuitBreaker = sqlExecutionContext.getCircuitBreaker();
            this.memoryTracker = sqlExecutionContext.getMemoryTracker();
            indexFrameRows.close();
            indexFrameRows.setMemoryTracker(memoryTracker);
            final RecordMetadata outMetadata = SampleByFirstLastRecordCursorFactory.this.getMetadata();
            for (int i = 0, n = queryToFrameColumnMapping.length; i < n; i++) {
                final int frameColumnIndex = queryToFrameColumnMapping[i];
                if (ColumnType.isSymbol(outMetadata.getColumnType(i))
                        && !SymbolMapReaderImpl.isViewOfSameReader(symbolTables.getQuiet(i), frameCursor.getSymbolTable(frameColumnIndex))) {
                    final SymbolTable symbolTable = frameCursor.newSymbolTable(frameColumnIndex);
                    // Only table page frames reach this factory, and their symbol tables are reader views,
                    // so close() can keep them without freeing anything.
                    assert SymbolMapReaderImpl.getViewedReader(symbolTable) != null;
                    symbolTables.extendAndSet(i, symbolTable);
                }
            }
            frameAddressCache.of(metadata, frameCursor);
            toTop();
            parseParams(this, sqlExecutionContext);
            initialized = false;
        }

        private class SampleByFirstLastRecord implements Record {
            private final SampleByCrossRecord crossRecord = new SampleByCrossRecord();
            private final SampleByDataRecord dataRecord = new SampleByDataRecord();

            private Record currentRecord;

            @Override
            public byte getByte(int col) {
                return currentRecord.getByte(col);
            }

            @Override
            public char getChar(int col) {
                return currentRecord.getChar(col);
            }

            @Override
            public short getDecimal16(int col) {
                return currentRecord.getDecimal16(col);
            }

            @Override
            public int getDecimal32(int col) {
                return currentRecord.getDecimal32(col);
            }

            @Override
            public long getDecimal64(int col) {
                return currentRecord.getDecimal64(col);
            }

            @Override
            public byte getDecimal8(int col) {
                return currentRecord.getDecimal8(col);
            }

            @Override
            public double getDouble(int col) {
                return currentRecord.getDouble(col);
            }

            @Override
            public float getFloat(int col) {
                return currentRecord.getFloat(col);
            }

            @Override
            public byte getGeoByte(int col) {
                return currentRecord.getGeoByte(col);
            }

            @Override
            public int getGeoInt(int col) {
                return currentRecord.getGeoInt(col);
            }

            @Override
            public long getGeoLong(int col) {
                return currentRecord.getGeoLong(col);
            }

            @Override
            public short getGeoShort(int col) {
                return currentRecord.getGeoShort(col);
            }

            @Override
            public int getInt(int col) {
                return currentRecord.getInt(col);
            }

            @Override
            public long getLong(int col) {
                return currentRecord.getLong(col);
            }

            @Override
            public short getShort(int col) {
                return currentRecord.getShort(col);
            }

            @Override
            public CharSequence getSymA(int col) {
                return currentRecord.getSymA(col);
            }

            @Override
            public CharSequence getSymB(int col) {
                return currentRecord.getSymB(col);
            }

            @Override
            public long getTimestamp(int col) {
                return currentRecord.getTimestamp(col);
            }

            public void of(long index) {
                if (index == 0) {
                    currentRecord = crossRecord;
                } else {
                    currentRecord = dataRecord.of(currentRow);
                }
            }

            public void switchFrame() {
                dataRecord.switchFrame();
            }

            private class SampleByCrossRecord implements Record {
                @Override
                public byte getByte(int col) {
                    return (byte) crossFrameRow.getQuick(col);
                }

                @Override
                public char getChar(int col) {
                    return (char) crossFrameRow.getQuick(col);
                }

                @Override
                public short getDecimal16(int col) {
                    return (short) crossFrameRow.getQuick(col);
                }

                @Override
                public int getDecimal32(int col) {
                    return (int) crossFrameRow.getQuick(col);
                }

                @Override
                public long getDecimal64(int col) {
                    return crossFrameRow.getQuick(col);
                }

                @Override
                public byte getDecimal8(int col) {
                    return (byte) crossFrameRow.getQuick(col);
                }

                @Override
                public double getDouble(int col) {
                    return Double.longBitsToDouble(crossFrameRow.getQuick(col));
                }

                @Override
                public float getFloat(int col) {
                    return Float.intBitsToFloat((int) crossFrameRow.getQuick(col));
                }

                @Override
                public byte getGeoByte(int col) {
                    return getByte(col);
                }

                @Override
                public int getGeoInt(int col) {
                    return getInt(col);
                }

                @Override
                public long getGeoLong(int col) {
                    return getLong(col);
                }

                @Override
                public short getGeoShort(int col) {
                    return getShort(col);
                }

                @Override
                public int getInt(int col) {
                    return (int) crossFrameRow.getQuick(col);
                }

                @Override
                public long getLong(int col) {
                    return crossFrameRow.getQuick(col);
                }

                @Override
                public short getShort(int col) {
                    return (short) crossFrameRow.getQuick(col);
                }

                @Override
                public CharSequence getSymA(int col) {
                    return symbolTables.getQuick(col).valueOf((int) crossFrameRow.getQuick(col));
                }

                @Override
                public CharSequence getSymB(int col) {
                    return symbolTables.getQuick(col).valueBOf((int) crossFrameRow.getQuick(col));
                }

                @Override
                public long getTimestamp(int col) {
                    return getLong(col);
                }
            }

            private class SampleByDataRecord implements Record {
                private final long[] pageAddresses = new long[queryToFrameColumnMapping.length];
                private long currentRow;

                @Override
                public byte getByte(int col) {
                    long pageAddress = pageAddresses[col];
                    if (pageAddress > 0) {
                        return Unsafe.getByte(pageAddress + getRowId(firstLastIndexByCol[col]));
                    } else {
                        return 0;
                    }
                }

                @Override
                public char getChar(int col) {
                    long pageAddress = pageAddresses[col];
                    if (pageAddress > 0) {
                        return Unsafe.getChar(pageAddress + (getRowId(firstLastIndexByCol[col]) << 1));
                    } else {
                        return 0;
                    }
                }

                @Override
                public short getDecimal16(int col) {
                    long pageAddress = pageAddresses[col];
                    if (pageAddress > 0) {
                        return Unsafe.getShort(pageAddress + (getRowId(firstLastIndexByCol[col]) << 1));
                    } else {
                        return Decimals.DECIMAL16_NULL;
                    }
                }

                @Override
                public int getDecimal32(int col) {
                    long pageAddress = pageAddresses[col];
                    if (pageAddress > 0) {
                        return Unsafe.getInt(pageAddress + (getRowId(firstLastIndexByCol[col]) << 2));
                    } else {
                        return Decimals.DECIMAL32_NULL;
                    }
                }

                @Override
                public long getDecimal64(int col) {
                    long pageAddress = pageAddresses[col];
                    if (pageAddress > 0) {
                        return Unsafe.getLong(pageAddress + (getRowId(firstLastIndexByCol[col]) << 3));
                    } else {
                        return Decimals.DECIMAL64_NULL;
                    }
                }

                @Override
                public byte getDecimal8(int col) {
                    long pageAddress = pageAddresses[col];
                    if (pageAddress > 0) {
                        return Unsafe.getByte(pageAddress + getRowId(firstLastIndexByCol[col]));
                    } else {
                        return Decimals.DECIMAL8_NULL;
                    }
                }

                @Override
                public double getDouble(int col) {
                    long pageAddress = pageAddresses[col];
                    if (pageAddress > 0) {
                        return Unsafe.getDouble(pageAddress + (getRowId(firstLastIndexByCol[col]) << 3));
                    } else {
                        return Double.NaN;
                    }
                }

                @Override
                public float getFloat(int col) {
                    long pageAddress = pageAddresses[col];
                    if (pageAddress > 0) {
                        return Unsafe.getFloat(pageAddress + (getRowId(firstLastIndexByCol[col]) << 2));
                    } else {
                        return Float.NaN;
                    }
                }

                @Override
                public byte getGeoByte(int col) {
                    long pageAddress = pageAddresses[col];
                    if (pageAddress > 0) {
                        return Unsafe.getByte(pageAddress + getRowId(firstLastIndexByCol[col]));
                    } else {
                        return GeoHashes.BYTE_NULL;
                    }
                }

                @Override
                public int getGeoInt(int col) {
                    long pageAddress = pageAddresses[col];
                    if (pageAddress > 0) {
                        return Unsafe.getInt(pageAddress + (getRowId(firstLastIndexByCol[col]) << 2));
                    } else {
                        return GeoHashes.INT_NULL;
                    }
                }

                @Override
                public long getGeoLong(int col) {
                    long pageAddress = pageAddresses[col];
                    if (pageAddress > 0) {
                        return Unsafe.getLong(pageAddress + (getRowId(firstLastIndexByCol[col]) << 3));
                    } else {
                        return GeoHashes.NULL;
                    }
                }

                @Override
                public short getGeoShort(int col) {
                    long pageAddress = pageAddresses[col];
                    if (pageAddress > 0) {
                        return Unsafe.getShort(pageAddress + (getRowId(firstLastIndexByCol[col]) << 1));
                    } else {
                        return GeoHashes.SHORT_NULL;
                    }
                }

                @Override
                public int getIPv4(int col) {
                    long pageAddress = pageAddresses[col];
                    if (pageAddress > 0) {
                        return Unsafe.getInt(pageAddress + (getRowId(firstLastIndexByCol[col]) << 2));
                    } else {
                        return Numbers.IPv4_NULL;
                    }
                }

                @Override
                public int getInt(int col) {
                    long pageAddress = pageAddresses[col];
                    if (pageAddress > 0) {
                        return Unsafe.getInt(pageAddress + (getRowId(firstLastIndexByCol[col]) << 2));
                    } else {
                        return Numbers.INT_NULL;
                    }
                }

                @Override
                public long getLong(int col) {
                    long pageAddress = pageAddresses[col];
                    if (pageAddress > 0) {
                        if (col != groupByTimestampIndex) {
                            return Unsafe.getLong(pageAddress + (getRowId(firstLastIndexByCol[col]) << 3));
                        }
                        // Special case - the projected designated timestamp the sample by runs on.
                        // Take it from the sample period buffer instead of the column, so it reports
                        // the value of the beginning of the group, not where the first row was found.
                        // groupByTimestampIndex is the projection-space index of that column (-1 when
                        // it is not projected); comparing against the base-table timestampIndex would
                        // alias an unrelated projected column whenever the two index spaces disagree.
                        return samplePeriodAddress.get(getRowId(TIMESTAMP_OUT_INDEX) - prevSamplePeriodOffset);
                    } else {
                        return Numbers.LONG_NULL;
                    }
                }

                @Override
                public short getShort(int col) {
                    long pageAddress = pageAddresses[col];
                    if (pageAddress > 0) {
                        return Unsafe.getShort(pageAddress + (getRowId(firstLastIndexByCol[col]) << 1));
                    } else {
                        return 0;
                    }
                }

                @Override
                public CharSequence getSymA(int col) {
                    return symbolTables.getQuick(col).valueOf(getInt(col));
                }

                @Override
                public CharSequence getSymB(int col) {
                    return symbolTables.getQuick(col).valueBOf(getInt(col));
                }

                @Override
                public long getTimestamp(int col) {
                    return getLong(col);
                }

                public SampleByDataRecord of(long currentRow) {
                    this.currentRow = currentRow;
                    return this;
                }

                public void switchFrame() {
                    for (int i = 0, length = pageAddresses.length; i < length; i++) {
                        pageAddresses[i] = frameMemory.getPageAddress(queryToFrameColumnMapping[i]);
                    }
                }

                private long getRowId(int col) {
                    return rowIdOutAddress.get((currentRow << ITEMS_PER_OUT_ARRAY_SHIFT) + col);
                }
            }
        }
    }
}
