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

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapRecord;
import io.questdb.cairo.map.MapRecordCursor;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.engine.functions.cast.CastStrToSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.constants.NullConstant;
import io.questdb.griffin.engine.groupby.InterpolationUtil;
import io.questdb.griffin.engine.groupby.SampleByFillGrid;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The FILL of a SAMPLE BY: emits each bucket of the grid, the input's rows of the bucket and a fill row for every key
 * the bucket lacks. The input is aggregated rows in bucket order, which the fill keeps in owned chunks: a keyed fill
 * keeps every row, since the first bucket needs every key, and a LINEAR one, whose gaps read the rows after them; a
 * keyless fill emits its buckets as the rows arrive and keeps only the rows it did not emit and the last data row, which
 * its fill rows read. Keys take the order of their first rows. Within a bucket, the fill emits the data rows, then
 * the missing keys, or with {@code isKeyOrder} every key in key order, as a data row or a fill row.
 * <p>
 * The grid is a FILL's own, or, without one, the buckets a {@link BatchSampleByBucket} anchored, from the first row's
 * to the last row's. A LINEAR column of a fill row takes the line through the key's rows around the bucket, as
 * legacy's interpolating cursor does: before the first row through the first two rows, after the last row through the
 * last row and the bucket before it, NULL for a key of one row.
 */
public final class BatchFill implements BatchOperator {
    static final int FILL_CONSTANT = -1;
    static final int FILL_KEY = -2;
    static final int FILL_LINEAR = -5;
    static final int FILL_PREV = -3;
    static final int FILL_TIMESTAMP = -4;
    private static final int CHUNK_ROW_COUNT = BatchRows.CHUNK_ROW_COUNT;
    private static final int PHASE_DATA = 1;
    private static final int PHASE_DONE = 4;
    private static final int PHASE_FILL = 2;
    private static final int PHASE_KEYS = 3;
    private static final int PHASE_START = 0;
    private static final int SLOT_PRESENT_BUCKET = 1;
    // LINEAR only: the bucket before the one of the key's latest row; while the keys are discovered, the key's latest row
    private static final int SLOT_PREVIOUS_BUCKET = 2;
    // the key's latest row, or -1 - its first row before the key's first bucket
    private static final int SLOT_ROW = 0;
    private final BucketTimestamp bucketTimestamp;
    private final ObjList<ColumnBuffer> buffers = new ObjList<>();
    private final @Nullable BatchSampleByBucket buckets;
    private final DirectIntList chunkPins = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final int columnCount;
    private final ObjList<Function> columns;
    private final ObjList<Function> constants;
    private final BatchRecord dataRecord = new BatchRecord();
    private final @Nullable SampleByFillGrid grid;
    private final ObjList<Function> gridFunctions;
    private final @Nullable BatchInterpolation interpolation;
    private final ObjList<Function> startedFunctions = new ObjList<>();
    private final boolean isKeyOrder;
    private final boolean isLinear;
    private final boolean isOpenWaiting;
    // the fill emits its buckets as the rows arrive, see the class
    private final boolean isStreaming;
    private final BatchRecord keyRecord = new BatchRecord();
    private final @Nullable RecordSink keySink;
    private final @Nullable Map keys;
    private final BatchRecord lineRecordA = new BatchRecord();
    private final BatchRecord lineRecordB = new BatchRecord();
    private final BatchRecord lineValueRecord = new BatchRecord();
    private final DirectLongList lineValues = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final BatchView lineValueView;
    private final RecordMetadata metadata;
    private final IntList modes;
    private final BatchRows.FixedWidthState rowLinks = new BatchRows.FixedWidthState(2);
    private final BatchRecord prevRecord = new BatchRecord();
    private final ObjList<SymbolTable> symbolTables = new ObjList<>();
    private final int timestampIndex;
    private long bucket;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private long dataHi;
    private long dataLo;
    private int consumedChunks;
    private boolean hasExplicitTo;
    private SymbolTableSource input;
    // every input row arrived
    private boolean isInputDone;
    // the rows of the input of the call that comes again, which the fill keeps
    private boolean isInputKept;
    private boolean isOpen;
    private boolean isPrepared;
    private MapRecordCursor keyCursor;
    private long keyCount;
    private long lastRow;
    private long maxTimestamp;
    private int phase;
    private long presentCount;
    private long previousBucket;
    private long rowCount;
    private long rowCursor;
    private BatchRows rows;
    // streaming only: the rows a compaction moves the kept rows to, see compact
    private @Nullable BatchRows spareRows;

    /**
     * {@code modes} gives each column its fill: {@link #FILL_TIMESTAMP}, {@link #FILL_KEY}, {@link #FILL_CONSTANT}
     * with the function of {@code constants}, {@link #FILL_PREV}, {@link #FILL_LINEAR}, or the index of the column
     * whose latest value it repeats; the key columns make the fill keyed. The grid is {@code grid}, or the buckets of
     * {@code buckets} without it. {@code interpolation}, which the aggregate under the fill appends its groups to,
     * holds the values a linear fill interpolates between, or is null. Owns the constants, the functions of the grid,
     * {@code gridFunctions}, and the interpolation. {@code isOpenWaiting}: a function of the grid can wait for WAL
     * progress as the fill opens, see {@link #waitsAtOpen}.
     */
    BatchFill(
            CairoConfiguration configuration,
            BytecodeAssembler asm,
            RecordMetadata metadata,
            IntList modes,
            ObjList<Function> constants,
            @Nullable SampleByFillGrid grid,
            ObjList<Function> gridFunctions,
            @Nullable BatchSampleByBucket buckets,
            @Nullable BatchInterpolation interpolation,
            boolean isKeyOrder,
            boolean isOpenWaiting
    ) throws SqlException {
        assert (grid == null) != (buckets == null);
        this.isOpenWaiting = isOpenWaiting;
        this.modes = modes;
        this.constants = constants;
        this.grid = grid;
        this.gridFunctions = gridFunctions;
        this.buckets = buckets;
        this.interpolation = interpolation;
        this.isKeyOrder = isKeyOrder;
        this.columnCount = metadata.getColumnCount();
        this.timestampIndex = metadata.getTimestampIndex();
        this.bucketTimestamp = new BucketTimestamp(metadata.getColumnType(timestampIndex));
        this.columns = new ObjList<>(columnCount);
        GenericRecordMetadata filled = null;
        for (int i = 0; i < columnCount; i++) {
            columns.add(FunctionResolver.createColumn(0, i, metadata));
            final Function constant = constants.getQuick(i);
            if (ColumnType.isSymbol(metadata.getColumnType(i)) && constant != null && constant != NullConstant.NULL) {
                constants.setQuick(i, new FillSymbol(constant));
                if (filled == null) {
                    filled = GenericRecordMetadata.copyOfNew(metadata, i);
                    filled.setTimestampIndex(timestampIndex);
                }
                filled.add(new TableColumnMetadata(metadata.getColumnName(i), ColumnType.SYMBOL, IndexType.NONE, 0, false, null));
            } else if (filled != null) {
                filled.add(metadata.getColumnMetadata(i));
            }
        }
        this.metadata = filled == null ? metadata : filled;
        this.isLinear = modes.contains(FILL_LINEAR);
        this.lineValueView = new BatchView(columnCount);
        boolean isKeyed = false;
        for (int i = 0; i < columnCount; i++) {
            isKeyed |= modes.getQuick(i) == FILL_KEY;
        }
        this.isStreaming = !isKeyed && !isLinear;
        // a streaming fill holds the rows of one input batch at most
        this.rows = isStreaming ? BatchRows.ofFewRows(metadata) : new BatchRows(metadata);
        this.spareRows = isStreaming ? BatchRows.ofFewRows(metadata) : null;
        buffers.setPos(columnCount);
        symbolTables.setPos(columnCount);
        final ArrayColumnTypes keyTypes = new ArrayColumnTypes();
        final ListColumnFilter keyColumns = new ListColumnFilter();
        for (int i = 0; i < columnCount; i++) {
            if (modes.getQuick(i) == FILL_KEY) {
                final int type = metadata.getColumnType(i);
                keyTypes.add(ColumnType.isSymbol(type) ? ColumnType.INT : type);
                keyColumns.add(i + 1);
            }
        }
        if (keyColumns.getColumnCount() > 0) {
            this.keySink = RecordSinkFactory.getInstance(configuration, asm, metadata, keyColumns);
            final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
            for (int i = 0, n = isLinear ? SLOT_PREVIOUS_BUCKET + 1 : SLOT_PREVIOUS_BUCKET; i < n; i++) {
                valueTypes.add(ColumnType.LONG);
            }
            // last, so that no failure leaves it to free
            this.keys = MapFactory.createOrderedMap(configuration, keyTypes, valueTypes, false);
        } else {
            this.keySink = null;
            this.keys = null;
        }
    }

    @Override
    public boolean waitsAtOpen() {
        return isOpenWaiting;
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, rows);
        failure = Misc.freeBestEffort(failure, spareRows);
        failure = Misc.freeObjListBestEffort(failure, columns);
        failure = Misc.freeObjListBestEffort(failure, constants);
        failure = Misc.freeObjListBestEffort(failure, gridFunctions);
        failure = Misc.freeBestEffort(failure, keys);
        failure = Misc.freeBestEffort(failure, dataRecord);
        failure = Misc.freeBestEffort(failure, keyRecord);
        failure = Misc.freeBestEffort(failure, prevRecord);
        failure = Misc.freeBestEffort(failure, lineRecordA);
        failure = Misc.freeBestEffort(failure, lineRecordB);
        failure = Misc.freeBestEffort(failure, lineValueRecord);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, lineValueView));
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        if (phase == PHASE_DONE) {
            // past the grid: no row changes the output
            output.setRowCount(0);
            return Progress.NEED_INPUT;
        }
        if (!isInputKept) {
            rows.append(input, 0, input.getRowCount());
            isInputKept = true;
        }
        if (!isStreaming || rows.size() == 0) {
            output.setRowCount(0);
        } else if (emit(output)) {
            return Progress.HAVE_MORE_OUTPUT;
        } else if (phase != PHASE_DONE) {
            compact();
        }
        isInputKept = false;
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        isInputDone = true;
        return emit(output) ? Progress.HAVE_MORE_OUTPUT : Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return columnCount;
    }

    RecordMetadata getMetadata() {
        return metadata;
    }

    /**
     * Emits the next rows of the grid to {@code output}, up to a batch, and returns whether more remain to emit now: it
     * stops at the end of the grid, or, before every input row arrived, at a bucket the next rows decide.
     */
    private boolean emit(BatchView output) {
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        rowCount = rows.size();
        while (chunkPins.size() < rows.chunkCount()) {
            chunkPins.add(0);
        }
        if (!isPrepared) {
            prepare();
            isPrepared = true;
        }
        for (int i = 0; i < columnCount; i++) {
            final ColumnBuffer buffer = output.getBuffer(i, metadata.getColumnType(i));
            buffer.clear();
            buffers.setQuick(i, buffer);
        }
        int count = 0;
        boolean isWaiting = false;
        while (count < CHUNK_ROW_COUNT && phase != PHASE_DONE && !isWaiting) {
            switch (phase) {
                case PHASE_START -> isWaiting = !startBucket();
                case PHASE_DATA -> {
                    if (dataLo < dataHi) {
                        appendData(dataLo++);
                        count++;
                    } else if (keys != null && presentCount < keyCount) {
                        keyCursor = keys.getCursor();
                        phase = PHASE_FILL;
                    } else {
                        nextBucket();
                    }
                }
                case PHASE_FILL -> {
                    if (keys == null) {
                        appendFill(lastRow, Numbers.LONG_NULL);
                        count++;
                        nextBucket();
                    } else if (keyCursor.hasNext()) {
                        final MapRecord key = keyCursor.getRecord();
                        if (key.getLong(SLOT_PRESENT_BUCKET) != bucket) {
                            appendFill(key);
                            count++;
                        }
                        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    } else {
                        nextBucket();
                    }
                }
                default -> {
                    assert phase == PHASE_KEYS;
                    if (keyCursor.hasNext()) {
                        final MapRecord key = keyCursor.getRecord();
                        if (key.getLong(SLOT_PRESENT_BUCKET) == bucket) {
                            appendData(key.getLong(SLOT_ROW));
                        } else {
                            appendFill(key);
                        }
                        count++;
                    } else {
                        nextBucket();
                    }
                }
            }
        }
        for (int i = 0; i < columnCount; i++) {
            buffers.getQuick(i).publish(output.getColumn(i), symbolTables.getQuick(i));
        }
        output.setRowCount(count);
        return phase != PHASE_DONE && !isWaiting;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        final Function constant = constants.getQuick(columnIndex);
        return constant instanceof FillSymbol symbols ? symbols : input.getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        final Function constant = constants.getQuick(columnIndex);
        return constant instanceof FillSymbol symbols ? symbols.newSymbolTable() : input.newSymbolTable(columnIndex);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen batchOpen) throws SqlException {
        final SqlExecutionContext executionContext = batchOpen.getExecutionContext();
        isOpen = true;
        this.input = input;
        circuitBreaker = executionContext.getCircuitBreaker();
        final MemoryTracker memoryTracker = executionContext.getMemoryTracker();
        rows.open(memoryTracker);
        if (spareRows != null) {
            spareRows.open(memoryTracker);
        }
        chunkPins.setMemoryTracker(memoryTracker);
        if (interpolation != null) {
            interpolation.open(memoryTracker);
        }
        if (keys != null) {
            keys.setMemoryTracker(memoryTracker);
            keys.reopen();
        }
        if (isLinear) {
            rowLinks.open(memoryTracker);
            lineValues.setMemoryTracker(memoryTracker);
            lineValues.setCapacity(columnCount);
            for (int i = 0; i < columnCount; i++) {
                final ColumnView column = lineValueView.getColumn(i);
                column.of(ColumnView.LAYOUT_FIXED, lineValues.getAddress() + (long) i * Long.BYTES, Long.BYTES, 0, 0, null);
                column.mapIdentity(0);
            }
            lineValueRecord.of(lineValueView);
        }
        for (int i = 0; i < columnCount; i++) {
            final Function constant = constants.getQuick(i);
            if (constant != null) {
                Function.initTracked(startedFunctions, constant, input, executionContext);
            }
        }
        if (grid != null) {
            grid.of(input, executionContext, startedFunctions);
        }
        for (int i = 0; i < columnCount; i++) {
            symbolTables.setQuick(i, ColumnType.isSymbol(metadata.getColumnType(i)) ? getSymbolTable(i) : null);
        }
        reset();
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        failure = rows.release(failure);
        if (spareRows != null) {
            failure = spareRows.release(failure);
        }
        failure = Misc.freeBestEffort(failure, chunkPins);
        failure = Misc.freeBestEffort(failure, interpolation);
        if (isOpen) {
            isOpen = false;
            failure = Misc.freeBestEffort(failure, keys);
            failure = Function.cursorClosed(failure, startedFunctions);
            startedFunctions.clear();
        }
        failure = Misc.freeBestEffort(failure, rowLinks);
        failure = Misc.freeBestEffort(failure, lineValues);
        symbolTables.setAll(columnCount, null);
        keyCursor = null;
        input = null;
        return failure;
    }

    private void appendData(long row) {
        rows.position(dataRecord, row);
        for (int i = 0; i < columnCount; i++) {
            final ColumnBuffer buffer = buffers.getQuick(i);
            if (interpolation != null && interpolation.handles(i)) {
                interpolation.data(buffer, i, row);
            } else if (constants.getQuick(i) instanceof FillSymbol symbols) {
                buffer.appendSymbolKey(symbols.translate(dataRecord.getSymbolTable(i), dataRecord.getInt(i)));
            } else {
                buffer.append(columns.getQuick(i), dataRecord);
            }
        }
    }

    private void appendFill(MapRecord key) {
        appendFill(key.getLong(SLOT_ROW), isLinear ? key.getLong(SLOT_PREVIOUS_BUCKET) : Numbers.LONG_NULL);
    }

    /**
     * Appends the fill row of the key whose latest row is {@code prevRow}, or -1 - its first row before its first
     * bucket, and whose latest row came in the bucket after {@code previousBucket}.
     */
    private void appendFill(long prevRow, long previousBucket) {
        final long keyRow = prevRow >= 0 ? prevRow : -prevRow - 1;
        if (keys != null) {
            rows.position(keyRecord, keyRow);
        }
        if (prevRow >= 0) {
            rows.position(prevRecord, prevRow);
        }
        bucketTimestamp.value = bucket;
        long lineRowA = -1;
        long lineRowB = -1;
        long lineAnchor = Numbers.LONG_NULL;
        if (isLinear) {
            if (prevRow < 0) {
                lineRowB = keys != null ? nextRow(keyRow) : -1;
                lineRowA = lineRowB >= 0 ? keyRow : -1;
            } else if ((lineRowB = nextRow(prevRow)) >= 0) {
                lineRowA = prevRow;
            } else if (keys != null && (lineRowA = previousRow(prevRow)) >= 0) {
                lineRowB = prevRow;
                lineAnchor = previousBucket;
            }
            if (lineRowA >= 0) {
                rows.position(lineRecordA, lineRowA);
                rows.position(lineRecordB, lineRowB);
            }
        }
        for (int i = 0; i < columnCount; i++) {
            final ColumnBuffer buffer = buffers.getQuick(i);
            final int mode = modes.getQuick(i);
            switch (mode) {
                case FILL_TIMESTAMP -> buffer.append(bucketTimestamp, null);
                case FILL_KEY -> buffer.append(columns.getQuick(i), keyRecord);
                case FILL_CONSTANT -> {
                    final Function constant = constants.getQuick(i);
                    if (constant instanceof FillSymbol symbols) {
                        buffer.appendSymbolKey(symbols.fillKey());
                    } else {
                        buffer.append(constant, null);
                    }
                }
                case FILL_PREV -> buffer.append(prevRow >= 0 ? columns.getQuick(i) : NullConstant.NULL, prevRecord);
                case FILL_LINEAR -> {
                    if (interpolation != null && interpolation.handles(i)) {
                        final long anchorWidth = lineAnchor != Numbers.LONG_NULL && lineAnchor != lineRecordA.getTimestamp(timestampIndex)
                                ? buckets.nextBucket(lineAnchor) - lineAnchor : 0;
                        interpolation.gap(buffer, i, lineRowA, lineRowB, buckets.nextBucket(bucket) - bucket, anchorWidth);
                    } else if (lineRowA < 0) {
                        buffer.append(prevRow >= 0 && keys == null ? columns.getQuick(i) : NullConstant.NULL, prevRecord);
                    } else {
                        appendLine(buffer, i, lineAnchor);
                    }
                }
                default -> buffer.append(prevRow >= 0 ? columns.getQuick(mode) : NullConstant.NULL, prevRecord);
            }
        }
    }

    /**
     * Appends the value of {@code column} at the bucket on the line through the rows of the line records, or, with an
     * anchor bucket other than the first row's, through the value at the anchor on that line and the second row.
     */
    private void appendLine(ColumnBuffer buffer, int column, long anchor) {
        final long address = lineValues.getAddress() + (long) column * Long.BYTES;
        final long x1 = lineRecordA.getTimestamp(timestampIndex);
        final long x2 = lineRecordB.getTimestamp(timestampIndex);
        if (anchor == Numbers.LONG_NULL || anchor == x1) {
            putLine(address, column, bucket, x1, lineRecordA, x2);
        } else {
            putLine(address, column, anchor, x1, lineRecordA, x2);
            putLine(address, column, bucket, anchor, lineValueRecord, x2);
        }
        buffer.append(columns.getQuick(column), lineValueRecord);
    }

    private void nextBucket() {
        // the last chunk takes the rows that still arrive
        final int completeChunks = isInputDone ? BatchRows.chunkIndex(rowCursor) : Math.min(BatchRows.chunkIndex(rowCursor), rows.chunkCount() - 1);
        while (consumedChunks < completeChunks) {
            final int chunk = consumedChunks++;
            if (chunkPins.get(chunk) == 0) {
                releaseChunk(chunk);
            }
        }
        previousBucket = bucket;
        bucket = grid != null ? grid.nextBucket(bucket) : buckets.nextBucket(bucket);
        phase = PHASE_START;
    }

    /**
     * Drops the rows a streaming fill emitted: the rows it keeps, the last data row, which the fill rows after it read,
     * and the rows it did not emit yet, move to the spare rows, which take the place of the rows. The fill then holds
     * the rows of one input batch at most.
     */
    private void compact() {
        assert spareRows != null && lastRow < rowCursor;
        final BatchRows kept = spareRows;
        kept.clear();
        if (lastRow >= 0) {
            appendRows(kept, lastRow, lastRow + 1);
        }
        appendRows(kept, rowCursor, rowCount);
        spareRows = rows;
        spareRows.clear();
        rows = kept;
        rowCursor = lastRow >= 0 ? 1 : 0;
        lastRow = lastRow >= 0 ? 0 : -1;
        rowCount = rows.size();
        consumedChunks = 0;
        chunkPins.clear();
        for (int i = 0, n = rows.chunkCount(); i < n; i++) {
            chunkPins.add(i == 0 && lastRow == 0 ? 1 : 0);
        }
    }

    /**
     * Appends the rows {@code [lo, hi)} of the rows to {@code target}.
     */
    private void appendRows(BatchRows target, long lo, long hi) {
        while (lo < hi) {
            final int rowInChunk = (int) (lo % CHUNK_ROW_COUNT);
            final int count = (int) Math.min(hi - lo, CHUNK_ROW_COUNT - rowInChunk);
            target.append(rows.chunk(BatchRows.chunkIndex(lo)), rowInChunk, rowInChunk + count);
            lo += count;
        }
    }

    private void moveRowPin(long from, long to) {
        final int oldChunk = from < 0 ? -1 : BatchRows.chunkIndex(from);
        final int newChunk = BatchRows.chunkIndex(to);
        if (oldChunk != newChunk) {
            chunkPins.set(newChunk, chunkPins.get(newChunk) + 1);
            if (oldChunk >= 0) {
                final int pins = chunkPins.get(oldChunk) - 1;
                assert pins >= 0;
                chunkPins.set(oldChunk, pins);
                if (pins == 0 && oldChunk < consumedChunks) {
                    releaseChunk(oldChunk);
                }
            }
        }
    }

    private void releaseChunk(int chunk) {
        rows.chunk(chunk).release();
        if (keys != null && isLinear) {
            rowLinks.releaseChunk(chunk);
        }
        if (interpolation != null) {
            interpolation.releaseChunk(chunk);
        }
    }

    private long nextRow(long row) {
        if (keys != null) {
            return Unsafe.getLong(rowLinks.address(row));
        }
        return row + 1 < rowCount ? row + 1 : -1;
    }

    /**
     * Discovers the keys in the order of their first rows and links the rows of each key, then anchors the grid at the
     * first row's bucket.
     */
    private void prepare() {
        if (keys != null) {
            for (long row = 0; row < rowCount; row++) {
                if (row % CHUNK_ROW_COUNT == 0) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
                rows.position(dataRecord, row);
                final MapKey key = keys.withKey();
                keySink.copy(dataRecord, key);
                final MapValue value = key.createValue();
                long previous = -1;
                if (value.isNew()) {
                    value.putLong(SLOT_ROW, -row - 1);
                    value.putLong(SLOT_PRESENT_BUCKET, Numbers.LONG_NULL);
                } else if (isLinear) {
                    previous = value.getLong(SLOT_PREVIOUS_BUCKET);
                }
                if (isLinear) {
                    value.putLong(SLOT_PREVIOUS_BUCKET, row);
                    final long links = rowLinks.append();
                    Unsafe.putLong(links, -1);
                    Unsafe.putLong(links + Long.BYTES, previous);
                    if (previous >= 0) {
                        Unsafe.putLong(rowLinks.address(previous), row);
                    }
                }
            }
            keyCount = keys.size();
            if (keyCount == 0) {
                phase = PHASE_DONE;
                return;
            }
        }
        // rows with a NULL timestamp come first, and a filled grid has no place for them
        if (rowCount > 0 && timestampAt(0) == Numbers.LONG_NULL) {
            throw CairoException.nonCritical().put("SAMPLE BY designated timestamp cannot be NULL");
        }
        if (grid != null) {
            grid.resolveBounds();
            hasExplicitTo = grid.hasExplicitTo();
            if (rowCount > 0) {
                bucket = grid.firstBucket(timestampAt(0));
            } else {
                bucket = grid.firstBucketWithoutRows();
            }
            maxTimestamp = grid.getMaxTimestamp();
        } else {
            bucket = rowCount > 0 ? buckets.getFirstBucket() : Long.MAX_VALUE;
            maxTimestamp = buckets.getTo();
            hasExplicitTo = maxTimestamp != Long.MAX_VALUE;
        }
        if (interpolation != null) {
            for (long row = 0; row < rowCount && timestampAt(row) == bucket; row++) {
                for (long a = row, b = nextRow(a); b >= 0; a = b, b = nextRow(b)) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    interpolation.boundary(a, b, buckets.nextBucket(timestampAt(a)), timestampAt(b));
                }
            }
        }
        previousBucket = bucket;
        rowCursor = 0;
    }

    private long previousRow(long row) {
        assert keys != null : "a keyless gap has a row after it";
        return Unsafe.getLong(rowLinks.address(row) + Long.BYTES);
    }

    /**
     * Puts at {@code address} the value of {@code column} at {@code x} on the line through the value of {@code a} at
     * {@code x1} and that of the second line record at {@code x2}, as legacy interpolates the column's type.
     */
    private void putLine(long address, int column, long x, long x1, BatchRecord a, long x2) {
        final BatchRecord b = lineRecordB;
        switch (ColumnType.tagOf(metadata.getColumnType(column))) {
            case ColumnType.BYTE -> Unsafe.putByte(address, (byte) InterpolationUtil.interpolate(x, x1, a.getByte(column), x2, b.getByte(column)));
            case ColumnType.SHORT -> Unsafe.putShort(address, (short) InterpolationUtil.interpolate(x, x1, a.getShort(column), x2, b.getShort(column)));
            case ColumnType.CHAR -> Unsafe.putChar(address, InterpolationUtil.interpolateChar(x, x1, a.getChar(column), x2, b.getChar(column)));
            case ColumnType.INT -> Unsafe.putInt(address, InterpolationUtil.interpolateInt(x, x1, a.getInt(column), x2, b.getInt(column)));
            case ColumnType.LONG -> Unsafe.putLong(address, InterpolationUtil.interpolateLong(x, x1, a.getLong(column), x2, b.getLong(column)));
            case ColumnType.FLOAT -> Unsafe.putFloat(address, (float) InterpolationUtil.interpolate(x, x1, a.getFloat(column), x2, b.getFloat(column)));
            default -> {
                assert ColumnType.tagOf(metadata.getColumnType(column)) == ColumnType.DOUBLE;
                Unsafe.putDouble(address, InterpolationUtil.interpolate(x, x1, a.getDouble(column), x2, b.getDouble(column)));
            }
        }
    }

    /**
     * Takes the bucket's data rows and marks their keys present, or ends the fill: past the grid, or past the last row
     * without a TO. Returns false, and takes nothing, when rows that have not arrived yet decide the bucket: its rows,
     * or whether it has any.
     */
    private boolean startBucket() {
        if (bucket >= maxTimestamp || rowCursor == rowCount && !hasExplicitTo && isInputDone) {
            rows.release();
            rowLinks.close();
            Misc.free(interpolation);
            phase = PHASE_DONE;
            return true;
        }
        if (rowCursor == rowCount && !isInputDone) {
            return false;
        }
        dataLo = rowCursor;
        while (rowCursor < rowCount) {
            final long timestamp = timestampAt(rowCursor);
            if (timestamp != bucket) {
                if (timestamp < bucket) {
                    throw SampleByFillGrid.dataRowBeforeBucket(timestamp, bucket);
                }
                break;
            }
            rowCursor++;
        }
        dataHi = rowCursor;
        if (keys == null) {
            if (dataHi == rowCount && !isInputDone) {
                // the bucket's rows may go on in the rows that arrive next
                rowCursor = dataLo;
                return false;
            }
            if (dataHi > dataLo) {
                moveRowPin(lastRow, dataHi - 1);
                lastRow = dataHi - 1;
                phase = PHASE_DATA;
            } else {
                phase = PHASE_FILL;
            }
            return true;
        }
        presentCount = dataHi - dataLo;
        for (long row = dataLo; row < dataHi; row++) {
            rows.position(dataRecord, row);
            final MapKey key = keys.withKey();
            keySink.copy(dataRecord, key);
            final MapValue value = key.findValue();
            // aggregated rows: one per key and bucket
            assert value != null && value.getLong(SLOT_PRESENT_BUCKET) != bucket;
            // Extrapolation beyond a key's final row still reads its preceding endpoint.
            moveRowPin(isLinear && nextRow(row) < 0 ? -1 : value.getLong(SLOT_ROW), row);
            value.putLong(SLOT_PRESENT_BUCKET, bucket);
            value.putLong(SLOT_ROW, row);
            if (isLinear) {
                value.putLong(SLOT_PREVIOUS_BUCKET, previousBucket);
            }
        }
        if (isKeyOrder) {
            keyCursor = keys.getCursor();
            phase = PHASE_KEYS;
        } else {
            phase = PHASE_DATA;
        }
        return true;
    }

    private long timestampAt(long row) {
        rows.position(dataRecord, row);
        return dataRecord.getTimestamp(timestampIndex);
    }

    private static final class BucketTimestamp extends TimestampFunction {
        private long value;

        private BucketTimestamp(int type) {
            super(type);
        }

        @Override
        public long getTimestamp(Record rec) {
            return value;
        }
    }

    private static final class FillSymbol extends CastStrToSymbolFunctionFactory.Func {
        private int fillKey;

        private FillSymbol(Function constant) {
            super(constant);
        }

        @Override
        public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            super.init(symbolTableSource, executionContext);
            fillKey = SymbolTable.VALUE_NOT_FOUND;
        }

        private int fillKey() {
            if (fillKey == SymbolTable.VALUE_NOT_FOUND) {
                fillKey = intern(getArg().getStrA(null));
            }
            return fillKey;
        }
    }

    private void reset() {
        rows.clear();
        chunkPins.clear();
        consumedChunks = 0;
        if (keys != null) {
            keys.clear();
        }
        keyCursor = null;
        isInputDone = false;
        isInputKept = false;
        isPrepared = false;
        phase = PHASE_START;
        lastRow = -1;
    }
}
