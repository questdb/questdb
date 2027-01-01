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
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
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
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;

/**
 * Single-group {@code count_distinct(sym)} over one or more static {@code SYMBOL} input columns, see
 * {@link GroupSpec#isSymbolDistinctCount()}. Tracks observed non-null symbol keys in a reusable L1-resident
 * bitset per driver (falling back to a reusable {@link IntHashSet} for huge dictionaries) and stops scanning
 * as soon as every known dictionary symbol has been observed, matching legacy's early exit while scaling
 * across parallel workers when early exit is not reached.
 */
final class CountDistinctSymbol implements BatchOperator {
    static final BatchTraits TRAITS = BatchTraits.BLOCKING.earlyEnd();
    // Up to 262,144 symbols -> 32 KB bitset per active driver; larger dictionaries fall back to IntHashSet.
    private static final int MAX_BITSET_KEYS = 1 << 18;
    private static final int UNINIT_SYMBOL_COUNT = -2;
    private static final int UNKNOWN_SYMBOL_COUNT = -1;

    private final int[] argColumns;
    private final int columnCount;
    private final BatchOpen.Step resolveSymbolCountsStep = ignored -> resolveSymbolCounts();
    private final KeptBlock result;
    private final @Nullable DriverSegment segment;
    private final Sink sink;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private @Nullable SymbolTableSource inputSource;
    private boolean isFinished;
    private @Nullable MemoryTracker tracker;

    CountDistinctSymbol(GroupSpec spec, @Nullable DriverSegment segment, @Nullable ExecutionMemory memory) {
        final IntList args = spec.getArgumentColumns();
        this.columnCount = args.size();
        this.argColumns = new int[columnCount];
        for (int i = 0; i < columnCount; i++) {
            this.argColumns[i] = args.getQuick(i);
        }
        this.segment = segment;
        this.result = new KeptBlock(memory);
        this.sink = new Sink();
    }

    private static boolean hasNoNonNullKeys(ColumnView view, int rowCount) {
        final long contig = view.contiguousAddress(2);
        if (contig != 0) {
            for (int i = 0; i < rowCount; i++) {
                if (Unsafe.getInt(contig + ((long) i << 2)) >= 0) {
                    return false;
                }
            }
            return true;
        }
        if (view.isConstant()) {
            return Unsafe.getInt(view.getDataAddress() + (view.mappedRow(0) << 2)) < 0;
        }
        final long dataAddr = view.getDataAddress();
        for (int i = 0; i < rowCount; i++) {
            if (Unsafe.getInt(dataAddr + (view.physicalRow(i) << 2)) >= 0) {
                return false;
            }
        }
        return true;
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        circuitBreaker = open.getExecutionContext().getCircuitBreaker();
        tracker = open.getExecutionContext().getMemoryTracker();
        inputSource = input;
        isFinished = false;
        final int driverCount = segment != null ? segment.getActiveDriverCount() : 1;
        sink.open(PlanAnalysis.of(open.getExecutionContext()), driverCount);
        resolveSymbolCounts();
        if (!sink.hasResolvedSymbolCounts()) {
            open.then(resolveSymbolCountsStep);
        }
        if (segment != null) {
            segment.deliverLocally(sink);
        }
    }

    @Override
    public boolean canEndInput() {
        return true;
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(release(null));
        result.destroy();
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        assert segment == null : "the drivers of a segment push directly into the sink";
        sink.push(0, 0, input);
        output.setRowCount(0);
        return sink.isDone() ? Progress.INPUT_DONE : Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        output.setRowCount(isFinished ? 0 : 1);
        if (!isFinished) {
            isFinished = true;
            if (segment == null) {
                sink.combine();
            }
            final long address = result.get((long) columnCount * Long.BYTES, tracker);
            for (int i = 0; i < columnCount; i++) {
                final long colAddr = address + (long) i * Long.BYTES;
                Unsafe.putLong(colAddr, sink.finalCounts[i]);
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
    public boolean hasEnoughInput() {
        return sink.isDone();
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return null;
    }

    @Override
    public boolean readsLongBatches() {
        // Keep standard 2,048-row batches so early exit stops after minimal scanning/decoding.
        return false;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        result.release();
        tracker = null;
        inputSource = null;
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
        return TRAITS;
    }

    Sink getSink() {
        return sink;
    }

    private void resolveSymbolCounts() {
        if (inputSource == null) {
            return;
        }
        for (int i = 0; i < columnCount; i++) {
            if (sink.knownCounts.get(i) == UNINIT_SYMBOL_COUNT) {
                final SymbolTable table = inputSource.getSymbolTable(argColumns[i]);
                if (table != null) {
                    final StaticSymbolTable staticTable = table.getStaticSymbolTable();
                    sink.knownCounts.set(i, staticTable != null ? staticTable.getSymbolCount() : UNKNOWN_SYMBOL_COUNT);
                }
            }
        }
    }

    private static final class ColumnState {
        private long @Nullable [] bits;
        private int bitsetLimit;
        private @Nullable IntHashSet fallback;
        private boolean isUsingFallback;
        private int seen;
        private int wordCount;

        boolean addBatch(ColumnView view, int rowCount, int knownCount) {
            if (rowCount == 0) {
                return false;
            }
            final int layout = view.getLayout();
            if (layout == ColumnView.LAYOUT_UNREAD) {
                throw ColumnView.unreadColumnError();
            }
            if (layout == ColumnView.LAYOUT_ABSENT) {
                return knownCount == 0 && !view.hasRowErrors();
            }
            // Under the StaticSymbolTable contract, symbolCount == 0 implies every row is NULL.
            if (knownCount == 0 && !view.hasRowErrors()) {
                assert hasNoNonNullKeys(view, rowCount) : "static symbol table reported 0 symbols but batch has non-null key";
                return true;
            }
            if (!isUsingFallback && wordCount == 0) {
                if (knownCount > 0 && knownCount <= MAX_BITSET_KEYS) {
                    initBitset(knownCount);
                } else {
                    initFallback();
                }
            }
            if (isUsingFallback) {
                return addBatchFallbackFrom(view, 0, rowCount, knownCount);
            }
            final long contig = view.contiguousAddress(2);
            if (contig != 0) {
                final long[] b = this.bits;
                assert b != null;
                final int limit = this.bitsetLimit;
                int s = this.seen;
                for (int i = 0; i < rowCount; i++) {
                    final int key = Unsafe.getInt(contig + ((long) i << 2));
                    if (key >= 0) {
                        assert key < limit : "static symbol key out of bounds: key=" + key + ", limit=" + limit;
                        if (key < limit) {
                            final int wi = key >>> 6;
                            final long mask = 1L << key;
                            final long w = b[wi];
                            if ((w & mask) == 0) {
                                b[wi] = w | mask;
                                if (++s == knownCount) {
                                    this.seen = s;
                                    return true;
                                }
                            }
                        } else {
                            this.seen = s;
                            promoteToFallback();
                            return addBatchFallbackFrom(view, i, rowCount, UNKNOWN_SYMBOL_COUNT);
                        }
                    }
                }
                this.seen = s;
                return false;
            }
            if (view.isConstant() && !view.hasRowErrors()) {
                final int key = Unsafe.getInt(view.getDataAddress() + (view.mappedRow(0) << 2));
                if (key < 0) {
                    return false;
                }
                return addSingleBitset(key, knownCount);
            }
            final long dataAddr = view.getDataAddress();
            final long[] b = this.bits;
            assert b != null;
            final int limit = this.bitsetLimit;
            int s = this.seen;
            for (int i = 0; i < rowCount; i++) {
                final long phys = view.physicalRow(i);
                final int key = Unsafe.getInt(dataAddr + (phys << 2));
                if (key >= 0) {
                    assert key < limit : "static symbol key out of bounds: key=" + key + ", limit=" + limit;
                    if (key < limit) {
                        final int wi = key >>> 6;
                        final long mask = 1L << key;
                        final long w = b[wi];
                        if ((w & mask) == 0) {
                            b[wi] = w | mask;
                            if (++s == knownCount) {
                                this.seen = s;
                                return true;
                            }
                        }
                    } else {
                        this.seen = s;
                        promoteToFallback();
                        return addBatchFallbackFrom(view, i, rowCount, UNKNOWN_SYMBOL_COUNT);
                    }
                }
            }
            this.seen = s;
            return false;
        }

        int count() {
            return seen;
        }

        void reset() {
            if (bits != null && wordCount > 0) {
                Arrays.fill(bits, 0, wordCount, 0L);
            }
            wordCount = 0;
            bitsetLimit = 0;
            if (isUsingFallback) {
                assert fallback != null;
                fallback.clear();
                isUsingFallback = false;
            }
            seen = 0;
        }

        private boolean addBatchFallbackFrom(ColumnView view, int from, int rowCount, int knownCount) {
            final IntHashSet set = this.fallback;
            assert set != null;
            int known = knownCount;
            final long contig = view.contiguousAddress(2);
            if (contig != 0) {
                for (int i = from; i < rowCount; i++) {
                    final int key = Unsafe.getInt(contig + ((long) i << 2));
                    if (key >= 0) {
                        assert known < 0 || key < known : "static symbol key out of bounds: key=" + key + ", limit=" + known;
                        if (known >= 0 && key >= known) {
                            known = UNKNOWN_SYMBOL_COUNT;
                        }
                        if (set.add(key)) {
                            seen++;
                            if (known >= 0 && seen == known) {
                                return true;
                            }
                        }
                    }
                }
                return false;
            }
            if (view.isConstant() && !view.hasRowErrors()) {
                final int key = Unsafe.getInt(view.getDataAddress() + (view.mappedRow(0) << 2));
                if (key >= 0) {
                    assert known < 0 || key < known : "static symbol key out of bounds: key=" + key + ", limit=" + known;
                    if (known >= 0 && key >= known) {
                        known = UNKNOWN_SYMBOL_COUNT;
                    }
                    if (set.add(key)) {
                        seen++;
                        return known >= 0 && seen == known;
                    }
                }
                return false;
            }
            final long dataAddr = view.getDataAddress();
            for (int i = from; i < rowCount; i++) {
                final long phys = view.physicalRow(i);
                final int key = Unsafe.getInt(dataAddr + (phys << 2));
                if (key >= 0) {
                    assert known < 0 || key < known : "static symbol key out of bounds: key=" + key + ", limit=" + known;
                    if (known >= 0 && key >= known) {
                        known = UNKNOWN_SYMBOL_COUNT;
                    }
                    if (set.add(key)) {
                        seen++;
                        if (known >= 0 && seen == known) {
                            return true;
                        }
                    }
                }
            }
            return false;
        }

        private boolean addSingleBitset(int key, int knownCount) {
            final long[] b = this.bits;
            assert b != null;
            assert key < bitsetLimit : "static symbol key out of bounds: key=" + key + ", limit=" + bitsetLimit;
            if (key < bitsetLimit) {
                final int wi = key >>> 6;
                final long mask = 1L << key;
                final long w = b[wi];
                if ((w & mask) == 0) {
                    b[wi] = w | mask;
                    return ++seen == knownCount;
                }
                return false;
            }
            promoteToFallback();
            if (fallback.add(key)) {
                seen++;
            }
            return false;
        }

        private void initBitset(int knownCount) {
            final int words = (knownCount + 63) >>> 6;
            if (bits == null || bits.length < words) {
                bits = new long[words];
            } else {
                Arrays.fill(bits, 0, words, 0L);
            }
            wordCount = words;
            bitsetLimit = knownCount;
        }

        private void initFallback() {
            if (fallback == null) {
                fallback = new IntHashSet();
            } else {
                fallback.clear();
            }
            isUsingFallback = true;
        }

        private void promoteToFallback() {
            if (fallback == null) {
                fallback = new IntHashSet(Math.max(16, seen * 2));
            } else {
                fallback.clear();
            }
            if (bits != null) {
                for (int w = 0; w < wordCount; w++) {
                    long word = bits[w];
                    while (word != 0) {
                        final int bit = Long.numberOfTrailingZeros(word);
                        fallback.add((w << 6) + bit);
                        word &= word - 1;
                    }
                }
                Arrays.fill(bits, 0, wordCount, 0L);
            }
            wordCount = 0;
            bitsetLimit = 0;
            isUsingFallback = true;
        }
    }

    private static final class DriverState {
        private final ObjList<ColumnState> cols;
        private boolean hasPushed;

        private DriverState(int columnCount) {
            this.cols = new ObjList<>(columnCount);
            for (int i = 0; i < columnCount; i++) {
                this.cols.add(new ColumnState());
            }
        }

        private void reset() {
            hasPushed = false;
            for (int i = 0, n = cols.size(); i < n; i++) {
                cols.getQuick(i).reset();
            }
        }
    }

    final class Sink implements PipelineSink {
        private final AtomicIntegerArray columnDone;
        private final ObjList<DriverState> drivers = new ObjList<>();
        private final long[] finalCounts;
        private final AtomicIntegerArray knownCounts;
        private final ObjList<long @Nullable []> mergedBits;
        private final ObjList<@Nullable IntHashSet> mergedFallbacks;
        private final AtomicInteger remainingColumns = new AtomicInteger();
        private int activeDrivers;
        private @Nullable PlanAnalysis analysis;

        private Sink() {
            this.knownCounts = new AtomicIntegerArray(columnCount);
            this.finalCounts = new long[columnCount];
            this.columnDone = new AtomicIntegerArray(columnCount);
            this.mergedBits = new ObjList<>(columnCount);
            this.mergedFallbacks = new ObjList<>(columnCount);
            for (int i = 0; i < columnCount; i++) {
                this.knownCounts.set(i, UNINIT_SYMBOL_COUNT);
                this.mergedBits.add(null);
                this.mergedFallbacks.add(null);
            }
        }

        @Override
        public boolean canEndInput() {
            return true;
        }

        @Override
        public int combine() {
            for (int c = 0; c < columnCount; c++) {
                if (columnDone.get(c) != 0) {
                    finalCounts[c] = knownCounts.get(c);
                    continue;
                }
                int pushedDrivers = 0;
                DriverState first = null;
                boolean hasFallback = false;
                int maxWords = 0;
                for (int d = 0; d < activeDrivers; d++) {
                    final DriverState ds = drivers.getQuick(d);
                    if (!ds.hasPushed) {
                        continue;
                    }
                    pushedDrivers++;
                    if (first == null) {
                        first = ds;
                    }
                    final ColumnState cs = ds.cols.getQuick(c);
                    if (cs.isUsingFallback) {
                        hasFallback = true;
                    }
                    if (cs.wordCount > maxWords) {
                        maxWords = cs.wordCount;
                    }
                }
                if (pushedDrivers == 0) {
                    finalCounts[c] = 0;
                } else if (pushedDrivers == 1) {
                    finalCounts[c] = first.cols.getQuick(c).count();
                } else if (!hasFallback) {
                    if (maxWords == 0) {
                        finalCounts[c] = 0;
                    } else {
                        long[] acc = mergedBits.getQuick(c);
                        if (acc == null || acc.length < maxWords) {
                            acc = new long[maxWords];
                            mergedBits.setQuick(c, acc);
                        } else {
                            Arrays.fill(acc, 0, maxWords, 0L);
                        }
                        for (int d = 0; d < activeDrivers; d++) {
                            final DriverState ds = drivers.getQuick(d);
                            if (!ds.hasPushed) {
                                continue;
                            }
                            final ColumnState cs = ds.cols.getQuick(c);
                            if (cs.bits != null) {
                                for (int w = 0; w < cs.wordCount; w++) {
                                    acc[w] |= cs.bits[w];
                                }
                            }
                        }
                        long total = 0;
                        for (int w = 0; w < maxWords; w++) {
                            total += Long.bitCount(acc[w]);
                        }
                        finalCounts[c] = total;
                    }
                } else {
                    IntHashSet merged = mergedFallbacks.getQuick(c);
                    if (merged == null) {
                        merged = new IntHashSet();
                        mergedFallbacks.setQuick(c, merged);
                    } else {
                        merged.clear();
                    }
                    for (int d = 0; d < activeDrivers; d++) {
                        final DriverState ds = drivers.getQuick(d);
                        if (!ds.hasPushed) {
                            continue;
                        }
                        final ColumnState cs = ds.cols.getQuick(c);
                        if (cs.isUsingFallback) {
                            assert cs.fallback != null;
                            for (int k = 0, m = cs.fallback.size(); k < m; k++) {
                                merged.add(cs.fallback.get(k));
                            }
                        } else if (cs.bits != null) {
                            for (int w = 0; w < cs.wordCount; w++) {
                                long word = cs.bits[w];
                                while (word != 0) {
                                    final int bit = Long.numberOfTrailingZeros(word);
                                    merged.add((w << 6) + bit);
                                    word &= word - 1;
                                }
                            }
                        }
                    }
                    finalCounts[c] = merged.size();
                }
            }
            return 0;
        }

        @Override
        public boolean finish(int driver) {
            if (analysis != null) {
                analysis.addRows(this, drivers.getQuick(driver).hasPushed ? 1 : 0);
            }
            return true;
        }

        @Override
        public void push(int driver, int ordinal, BatchView batch) {
            if (remainingColumns.get() == 0) {
                return;
            }
            final int rowCount = batch.getRowCount();
            final DriverState ds = drivers.getQuick(driver);
            ds.hasPushed = true;
            for (int c = 0; c < columnCount; c++) {
                if (columnDone.get(c) != 0) {
                    continue;
                }
                final ColumnView view = batch.getColumn(argColumns[c]);
                int known = knownCounts.get(c);
                if (known == UNINIT_SYMBOL_COUNT) {
                    // Never resolve UNKNOWN from an empty or absent-column batch; wait for a real column batch.
                    final int viewLayout = view.getLayout();
                    if (rowCount > 0 && viewLayout == ColumnView.LAYOUT_UNREAD) {
                        throw ColumnView.unreadColumnError();
                    }
                    if (rowCount > 0 && viewLayout != ColumnView.LAYOUT_ABSENT) {
                        final SymbolTable st = view.getSymbolTable();
                        final StaticSymbolTable staticTable = st != null ? st.getStaticSymbolTable() : null;
                        known = staticTable != null ? staticTable.getSymbolCount() : UNKNOWN_SYMBOL_COUNT;
                        knownCounts.compareAndSet(c, UNINIT_SYMBOL_COUNT, known);
                        known = knownCounts.get(c);
                    } else {
                        known = UNKNOWN_SYMBOL_COUNT;
                    }
                }
                final boolean hasReachedAll = ds.cols.getQuick(c).addBatch(view, rowCount, known);
                if (hasReachedAll && columnDone.compareAndSet(c, 0, 1)) {
                    if (remainingColumns.decrementAndGet() == 0) {
                        if (segment != null) {
                            segment.endInput();
                        }
                        return;
                    }
                }
            }
        }

        @Override
        public boolean readsLongBatches() {
            return false;
        }

        private boolean hasResolvedSymbolCounts() {
            for (int i = 0; i < columnCount; i++) {
                if (knownCounts.get(i) == UNINIT_SYMBOL_COUNT) {
                    return false;
                }
            }
            return true;
        }

        private boolean isDone() {
            return remainingColumns.get() == 0;
        }

        private void open(@Nullable PlanAnalysis analysis, int driverCount) {
            this.analysis = analysis;
            this.activeDrivers = driverCount;
            while (drivers.size() < driverCount) {
                drivers.add(new DriverState(columnCount));
            }
            for (int i = 0; i < driverCount; i++) {
                drivers.getQuick(i).reset();
            }
            remainingColumns.set(columnCount);
            for (int i = 0; i < columnCount; i++) {
                knownCounts.set(i, UNINIT_SYMBOL_COUNT);
                finalCounts[i] = 0;
                columnDone.set(i, 0);
            }
        }
    }
}
