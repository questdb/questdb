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

package io.questdb.griffin.batch.agg;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptBlock;
import io.questdb.griffin.batch.PipelineSink;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.scan.ScanAccess;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * Single-group aggregate whose calls all read endpoints or counts of an ordered, non-null designated timestamp column
 * ({@code min(ts)}, {@code max(ts)}, {@code first(ts)}, {@code last(ts)}, {@code first_not_null(ts)},
 * {@code last_not_null(ts)}, {@code count(*)}, {@code count(ts)}), see {@link GroupSpec#isTimestampEndpoints()}.
 * <p>
 * Over an unfiltered mapped {@link TableScan} or explicit-IO {@code IoTableScan}, answers directly in {@link #beginOpen}
 * from partition/frame endpoints (O(1) on full scans, O(frames) on interval scans) without launching drivers or scanning
 * interior rows. Otherwise falls back to reading only the first and last timestamp of each ordered input batch.
 */
final class TimestampEndpoints implements BatchOperator {
    private static final byte KIND_COUNT = 6;
    private static final byte KIND_COUNT_STAR = 7;
    private static final byte KIND_FIRST = 2;
    private static final byte KIND_FIRST_NOT_NULL = 4;
    private static final byte KIND_LAST = 3;
    private static final byte KIND_LAST_NOT_NULL = 5;
    private static final byte KIND_MAX = 1;
    private static final byte KIND_MIN = 0;

    private final int columnCount;
    private final long[] directOut = new long[4];
    private final byte[] kinds;
    private final KeptBlock result;
    private final @Nullable DriverSegment segment;
    private final Sink sink;
    private final TableScan.ParquetSliceScratch sliceScratch = new TableScan.ParquetSliceScratch();
    private final int tsColumn;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private boolean hasDirectResult;
    private boolean isFinished;
    private boolean isInputNeeded;
    private int serialOrdinal;
    private @Nullable MemoryTracker tracker;

    TimestampEndpoints(GroupSpec spec, @Nullable DriverSegment segment, @Nullable ExecutionMemory memory) {
        final ObjList<FunctionExpression> calls = spec.getCalls();
        this.columnCount = calls.size();
        this.kinds = new byte[columnCount];
        for (int i = 0; i < columnCount; i++) {
            final AggregateLowering.Family family = calls.getQuick(i).getOverload().getAggregateLowering();
            assert family != null;
            this.kinds[i] = switch (family) {
                case MIN -> KIND_MIN;
                case MAX -> KIND_MAX;
                case FIRST -> KIND_FIRST;
                case LAST -> KIND_LAST;
                case FIRST_NOT_NULL -> KIND_FIRST_NOT_NULL;
                case LAST_NOT_NULL -> KIND_LAST_NOT_NULL;
                case COUNT -> KIND_COUNT;
                case COUNT_STAR -> KIND_COUNT_STAR;
                default -> throw new AssertionError("unexpected timestamp endpoint family: " + family);
            };
        }
        this.tsColumn = spec.getTimestampEndpointColumn();
        this.segment = segment;
        this.result = new KeptBlock(memory);
        this.sink = new Sink(tsColumn);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        circuitBreaker = open.getExecutionContext().getCircuitBreaker();
        tracker = open.getExecutionContext().getMemoryTracker();
        isFinished = false;
        hasDirectResult = false;
        serialOrdinal = 0;
        final PlanAnalysis analysis = PlanAnalysis.of(open.getExecutionContext());
        final ScanAccess access = open.getInputScanAccess();
        final ScanAccess endpointAccess = segment != null ? segment : access;
        if (endpointAccess != null) {
            final boolean isDirect;
            try {
                isDirect = endpointAccess.tryReadTimestampEndpoints(directOut, sliceScratch, circuitBreaker, tracker);
            } finally {
                sliceScratch.release();
            }
            if (isDirect) {
                hasDirectResult = true;
                isInputNeeded = false;
                if (analysis != null) {
                    analysis.addRows(sink, 1);
                }
                return;
            }
        }
        isInputNeeded = true;
        final int driverCount = segment != null ? segment.getActiveDriverCount() : 1;
        sink.open(analysis, driverCount);
        if (segment != null) {
            segment.deliverLocally(sink);
        }
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        result.destroy();
        failure = Misc.freeBestEffort(failure, sliceScratch);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        assert segment == null : "the drivers of a segment push directly into the sink";
        sink.push(0, serialOrdinal++, input);
        output.setRowCount(0);
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        output.setRowCount(isFinished ? 0 : 1);
        if (!isFinished) {
            isFinished = true;
            final long totalRows;
            final long nonNullRows;
            final long minTs;
            final long maxTs;
            final long firstAny;
            final long lastAny;
            final long firstNonNull;
            final long lastNonNull;
            if (hasDirectResult) {
                totalRows = directOut[0];
                nonNullRows = totalRows;
                minTs = directOut[1];
                maxTs = directOut[2];
                final boolean isScanBackward = directOut[3] != 0L;
                firstAny = isScanBackward ? maxTs : minTs;
                lastAny = isScanBackward ? minTs : maxTs;
                firstNonNull = firstAny;
                lastNonNull = lastAny;
            } else {
                if (segment == null) {
                    sink.combine();
                }
                totalRows = sink.totalRows;
                nonNullRows = sink.nonNullRows;
                minTs = sink.minTs;
                maxTs = sink.maxTs;
                firstAny = sink.firstAny;
                lastAny = sink.lastAny;
                firstNonNull = sink.firstNonNull;
                lastNonNull = sink.lastNonNull;
            }
            final long address = result.get((long) columnCount * Long.BYTES, tracker);
            for (int i = 0; i < columnCount; i++) {
                final long value = switch (kinds[i]) {
                    case KIND_MIN -> minTs;
                    case KIND_MAX -> maxTs;
                    case KIND_FIRST -> firstAny;
                    case KIND_LAST -> lastAny;
                    case KIND_FIRST_NOT_NULL -> firstNonNull;
                    case KIND_LAST_NOT_NULL -> lastNonNull;
                    case KIND_COUNT -> nonNullRows;
                    case KIND_COUNT_STAR -> totalRows;
                    default -> throw new AssertionError();
                };
                final long colAddr = address + (long) i * Long.BYTES;
                Unsafe.putLong(colAddr, value);
                final ColumnView column = output.getColumn(i);
                column.of(ColumnView.LAYOUT_FIXED, colAddr, Long.BYTES, 0, 0, null);
                column.mapIdentity(0);
            }
            output.clearRowIds();
        }
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return columnCount;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return null;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return null;
    }

    @Override
    public boolean prepareInput() {
        return isInputNeeded;
    }

    @Override
    public boolean readsLongBatches() {
        return true;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        result.release();
        failure = Misc.freeBestEffort(failure, sliceScratch);
        tracker = null;
        return segment != null ? segment.release(failure) : failure;
    }

    @Override
    public long reportedSize(long inputSize) {
        return 1;
    }

    @Override
    public long rowBound(long inputBound) {
        return 1;
    }

    @Override
    public BatchTraits traits() {
        return RowCount.TRAITS;
    }

    Sink getSink() {
        return sink;
    }

    static final class Sink implements PipelineSink {
        private static final int FIELD_FIRST_ANY = 2;
        private static final int FIELD_FIRST_NON_NULL = 6;
        private static final int FIELD_LAST_ANY = 4;
        private static final int FIELD_LAST_NON_NULL = 8;
        private static final int FIELD_MAX_NON_NULL_ORD = 9;
        private static final int FIELD_MAX_ORD = 5;
        private static final int FIELD_MAX_TS = 11;
        private static final int FIELD_MIN_NON_NULL_ORD = 7;
        private static final int FIELD_MIN_ORD = 3;
        private static final int FIELD_MIN_TS = 10;
        private static final int FIELD_NON_NULL_ROWS = 1;
        private static final int FIELD_TOTAL_ROWS = 0;
        // 16 longs = 128 bytes per driver so drivers write to distinct cache lines.
        private static final int STRIDE = 16;

        private final int tsColumn;
        private @Nullable PlanAnalysis analysis;
        private int driverCount;
        private long firstAny;
        private long firstNonNull;
        private long lastAny;
        private long lastNonNull;
        private long maxTs;
        private long minTs;
        private long nonNullRows;
        private long[] state = new long[STRIDE];
        private long totalRows;

        Sink(int tsColumn) {
            this.tsColumn = tsColumn;
        }

        @Override
        public boolean finish(int driver) {
            if (analysis != null) {
                analysis.addRows(this, state[driver * STRIDE + FIELD_TOTAL_ROWS] > 0 ? 1 : 0);
            }
            return true;
        }

        @Override
        public void push(int driver, int ordinal, BatchView batch) {
            final int rowCount = batch.getRowCount();
            if (rowCount <= 0) {
                return;
            }
            final int base = driver * STRIDE;
            final long[] s = state;
            final ColumnView view = batch.getColumn(tsColumn);
            final int layout = view.getLayout();
            long batchFirstAny;
            long batchLastAny;
            long batchFirstNonNull;
            long batchLastNonNull;
            long batchMin;
            long batchMax;
            long batchNonNull;
            if (layout == ColumnView.LAYOUT_UNREAD) {
                throw ColumnView.unreadColumnError();
            }
            if (layout == ColumnView.LAYOUT_ABSENT) {
                batchFirstAny = Numbers.LONG_NULL;
                batchLastAny = Numbers.LONG_NULL;
                batchFirstNonNull = Numbers.LONG_NULL;
                batchLastNonNull = Numbers.LONG_NULL;
                batchMin = Long.MAX_VALUE;
                batchMax = Long.MIN_VALUE;
                batchNonNull = 0;
            } else if (view.isConstant()) {
                final long v = Unsafe.getLong(view.getDataAddress() + (view.mappedRow(0) << 3));
                batchFirstAny = v;
                batchLastAny = v;
                if (v != Numbers.LONG_NULL) {
                    batchFirstNonNull = v;
                    batchLastNonNull = v;
                    batchMin = v;
                    batchMax = v;
                    batchNonNull = rowCount;
                } else {
                    batchFirstNonNull = Numbers.LONG_NULL;
                    batchLastNonNull = Numbers.LONG_NULL;
                    batchMin = Long.MAX_VALUE;
                    batchMax = Long.MIN_VALUE;
                    batchNonNull = 0;
                }
            } else {
                final long contig = view.contiguousAddress(3);
                if (contig != 0) {
                    batchFirstAny = Unsafe.getLong(contig);
                    batchLastAny = Unsafe.getLong(contig + ((long) (rowCount - 1) << 3));
                } else {
                    final long dataAddr = view.getDataAddress();
                    batchFirstAny = Unsafe.getLong(dataAddr + (view.physicalRow(0) << 3));
                    batchLastAny = Unsafe.getLong(dataAddr + (view.physicalRow(rowCount - 1) << 3));
                }
                if (batchFirstAny != Numbers.LONG_NULL && batchLastAny != Numbers.LONG_NULL) {
                    batchFirstNonNull = batchFirstAny;
                    batchLastNonNull = batchLastAny;
                    batchMin = Math.min(batchFirstAny, batchLastAny);
                    batchMax = Math.max(batchFirstAny, batchLastAny);
                    batchNonNull = rowCount;
                } else {
                    // Defensive scan if a NULL ever appears at an endpoint.
                    batchFirstNonNull = Numbers.LONG_NULL;
                    batchLastNonNull = Numbers.LONG_NULL;
                    batchMin = Long.MAX_VALUE;
                    batchMax = Long.MIN_VALUE;
                    batchNonNull = 0;
                    final long dataAddr = view.getDataAddress();
                    for (int i = 0; i < rowCount; i++) {
                        final long v = contig != 0
                                ? Unsafe.getLong(contig + ((long) i << 3))
                                : Unsafe.getLong(dataAddr + (view.physicalRow(i) << 3));
                        if (v != Numbers.LONG_NULL) {
                            if (batchFirstNonNull == Numbers.LONG_NULL) {
                                batchFirstNonNull = v;
                            }
                            batchLastNonNull = v;
                            if (v < batchMin) {
                                batchMin = v;
                            }
                            if (v > batchMax) {
                                batchMax = v;
                            }
                            batchNonNull++;
                        }
                    }
                }
            }

            final boolean hasRows = s[base + FIELD_TOTAL_ROWS] > 0;
            s[base + FIELD_TOTAL_ROWS] += rowCount;
            if (!hasRows || ordinal < s[base + FIELD_MIN_ORD]) {
                s[base + FIELD_MIN_ORD] = ordinal;
                s[base + FIELD_FIRST_ANY] = batchFirstAny;
            }
            if (!hasRows || ordinal >= s[base + FIELD_MAX_ORD]) {
                s[base + FIELD_MAX_ORD] = ordinal;
                s[base + FIELD_LAST_ANY] = batchLastAny;
            }
            if (batchNonNull > 0) {
                final boolean hasNonNull = s[base + FIELD_NON_NULL_ROWS] > 0;
                s[base + FIELD_NON_NULL_ROWS] += batchNonNull;
                if (!hasNonNull || ordinal < s[base + FIELD_MIN_NON_NULL_ORD]) {
                    s[base + FIELD_MIN_NON_NULL_ORD] = ordinal;
                    s[base + FIELD_FIRST_NON_NULL] = batchFirstNonNull;
                }
                if (!hasNonNull || ordinal >= s[base + FIELD_MAX_NON_NULL_ORD]) {
                    s[base + FIELD_MAX_NON_NULL_ORD] = ordinal;
                    s[base + FIELD_LAST_NON_NULL] = batchLastNonNull;
                }
                if (!hasNonNull || batchMin < s[base + FIELD_MIN_TS]) {
                    s[base + FIELD_MIN_TS] = batchMin;
                }
                if (!hasNonNull || batchMax > s[base + FIELD_MAX_TS]) {
                    s[base + FIELD_MAX_TS] = batchMax;
                }
            }
        }

        @Override
        public boolean readsLongBatches() {
            return true;
        }

        @Override
        public int combine() {
            totalRows = 0;
            nonNullRows = 0;
            minTs = Numbers.LONG_NULL;
            maxTs = Numbers.LONG_NULL;
            firstAny = Numbers.LONG_NULL;
            lastAny = Numbers.LONG_NULL;
            firstNonNull = Numbers.LONG_NULL;
            lastNonNull = Numbers.LONG_NULL;
            long minOrd = Long.MAX_VALUE;
            long maxOrd = Long.MIN_VALUE;
            long minNonNullOrd = Long.MAX_VALUE;
            long maxNonNullOrd = Long.MIN_VALUE;
            final long[] s = state;
            for (int d = 0; d < driverCount; d++) {
                final int base = d * STRIDE;
                final long rows = s[base + FIELD_TOTAL_ROWS];
                if (rows > 0) {
                    totalRows += rows;
                    final long dMinOrd = s[base + FIELD_MIN_ORD];
                    if (dMinOrd < minOrd) {
                        minOrd = dMinOrd;
                        firstAny = s[base + FIELD_FIRST_ANY];
                    }
                    final long dMaxOrd = s[base + FIELD_MAX_ORD];
                    if (dMaxOrd > maxOrd) {
                        maxOrd = dMaxOrd;
                        lastAny = s[base + FIELD_LAST_ANY];
                    }
                }
                final long nn = s[base + FIELD_NON_NULL_ROWS];
                if (nn > 0) {
                    if (nonNullRows == 0) {
                        minTs = s[base + FIELD_MIN_TS];
                        maxTs = s[base + FIELD_MAX_TS];
                    } else {
                        if (s[base + FIELD_MIN_TS] < minTs) {
                            minTs = s[base + FIELD_MIN_TS];
                        }
                        if (s[base + FIELD_MAX_TS] > maxTs) {
                            maxTs = s[base + FIELD_MAX_TS];
                        }
                    }
                    nonNullRows += nn;
                    final long dMinNNOrd = s[base + FIELD_MIN_NON_NULL_ORD];
                    if (dMinNNOrd < minNonNullOrd) {
                        minNonNullOrd = dMinNNOrd;
                        firstNonNull = s[base + FIELD_FIRST_NON_NULL];
                    }
                    final long dMaxNNOrd = s[base + FIELD_MAX_NON_NULL_ORD];
                    if (dMaxNNOrd > maxNonNullOrd) {
                        maxNonNullOrd = dMaxNNOrd;
                        lastNonNull = s[base + FIELD_LAST_NON_NULL];
                    }
                }
            }
            return 0;
        }

        void open(@Nullable PlanAnalysis analysis, int driverCount) {
            this.analysis = analysis;
            this.driverCount = driverCount;
            final int needed = driverCount * STRIDE;
            if (state.length < needed) {
                state = new long[needed];
            }
            for (int d = 0; d < driverCount; d++) {
                final int base = d * STRIDE;
                state[base + FIELD_TOTAL_ROWS] = 0;
                state[base + FIELD_NON_NULL_ROWS] = 0;
                state[base + FIELD_FIRST_ANY] = Numbers.LONG_NULL;
                state[base + FIELD_MIN_ORD] = Long.MAX_VALUE;
                state[base + FIELD_LAST_ANY] = Numbers.LONG_NULL;
                state[base + FIELD_MAX_ORD] = Long.MIN_VALUE;
                state[base + FIELD_FIRST_NON_NULL] = Numbers.LONG_NULL;
                state[base + FIELD_MIN_NON_NULL_ORD] = Long.MAX_VALUE;
                state[base + FIELD_LAST_NON_NULL] = Numbers.LONG_NULL;
                state[base + FIELD_MAX_NON_NULL_ORD] = Long.MIN_VALUE;
                state[base + FIELD_MIN_TS] = Long.MAX_VALUE;
                state[base + FIELD_MAX_TS] = Long.MIN_VALUE;
            }
        }
    }
}
