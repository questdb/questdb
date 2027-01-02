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
import io.questdb.griffin.batch.BatchDriver;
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
 * flat bitset per driver for dictionaries up to 262,144 symbols and a lazy paged {@code long[][]} bitset
 * (8 KiB pages = 65,536 bits/page) for larger or unbounded dictionaries, combining via bitwise OR and
 * hardware {@code Long.bitCount} (in parallel across active drivers when multiple pages are active) and
 * stopping as soon as every known dictionary symbol has been observed.
 */
final class CountDistinctSymbol implements BatchOperator {
    static final BatchTraits TRAITS = BatchTraits.BLOCKING.earlyEnd();
    // Up to 262,144 symbols -> 32 KiB flat bitset per active driver (exact multiple of PAGE_BITS).
    private static final int MAX_FLAT_BITSET_KEYS = 1 << 18;
    // Lazy paged bitset: 65,536 bits = 1,024 longs = 8 KiB per page; 32,768 pages cover [0, Integer.MAX_VALUE].
    private static final int PAGE_BITS_SHIFT = 16;
    private static final int PAGE_WORDS_SHIFT = PAGE_BITS_SHIFT - 6;
    private static final int PAGE_WORDS = 1 << PAGE_WORDS_SHIFT;
    private static final int PAGE_WORD_MASK = PAGE_WORDS - 1;
    private static final int MAX_PAGES = 1 << (Integer.SIZE - 1 - PAGE_BITS_SHIFT);
    // Active page mask: 32,768 bits = 512 longs = 4 KiB.
    private static final int PAGE_MASK_WORDS = MAX_PAGES >>> 6;
    // Retain up to 16 pages (128 KiB = 1M symbols) per driver across query reuse; drop larger allocations on release.
    private static final int MAX_POOLED_PAGES = 16;
    private static final int MAX_RETAINED_PAGE_DIR = 512;
    // Dispatch parallel merge tasks when at least 4 pages (262K+ symbol span) are active across multiple drivers.
    private static final int PARALLEL_MERGE_MIN_PAGES = 4;
    // 128-byte stride between per-task merge totals to prevent false sharing.
    private static final int MERGE_RESULT_STRIDE = 128 / Long.BYTES;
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
        failure = segment != null ? segment.release(failure) : failure;
        sink.release();
        return failure;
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
        private final ObjList<long[]> pagePool = new ObjList<>();
        private final IntList touchedPages = new IntList();
        private long @Nullable [] bits;
        private int bitsetLimit;
        private boolean hasOutOfBoundsKey;
        private boolean isPaged;
        private long @Nullable [] @Nullable [] pages;
        private long seen;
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
            final int effectiveKnown = hasOutOfBoundsKey ? UNKNOWN_SYMBOL_COUNT : knownCount;
            if (!isPaged && wordCount == 0) {
                if (effectiveKnown > 0 && effectiveKnown <= MAX_FLAT_BITSET_KEYS) {
                    initFlatBitset(effectiveKnown);
                } else {
                    initPagedBitset(effectiveKnown);
                }
            }
            if (isPaged) {
                return addBatchPagedFrom(view, 0, rowCount, effectiveKnown);
            }
            final long contig = view.contiguousAddress(2);
            if (contig != 0) {
                final long[] b = this.bits;
                assert b != null;
                final int limit = this.bitsetLimit;
                long s = this.seen;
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
                                if (++s == effectiveKnown) {
                                    this.seen = s;
                                    return true;
                                }
                            }
                        } else {
                            this.seen = s;
                            this.hasOutOfBoundsKey = true;
                            promoteToPaged();
                            return addBatchPagedFrom(view, i, rowCount, UNKNOWN_SYMBOL_COUNT);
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
                return addSingleFlatBitset(key, effectiveKnown);
            }
            final long dataAddr = view.getDataAddress();
            final long[] b = this.bits;
            assert b != null;
            final int limit = this.bitsetLimit;
            long s = this.seen;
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
                            if (++s == effectiveKnown) {
                                this.seen = s;
                                return true;
                            }
                        }
                    } else {
                        this.seen = s;
                        this.hasOutOfBoundsKey = true;
                        promoteToPaged();
                        return addBatchPagedFrom(view, i, rowCount, UNKNOWN_SYMBOL_COUNT);
                    }
                }
            }
            this.seen = s;
            return false;
        }

        long count() {
            return seen;
        }

        void reset(boolean trimExcess) {
            if (bits != null && wordCount > 0) {
                Arrays.fill(bits, 0, wordCount, 0L);
            }
            wordCount = 0;
            bitsetLimit = 0;
            if (pages != null) {
                for (int i = 0, n = touchedPages.size(); i < n; i++) {
                    final int pageIdx = touchedPages.getQuick(i);
                    final long[] page = pages[pageIdx];
                    pages[pageIdx] = null;
                    if (page != null && pagePool.size() < MAX_POOLED_PAGES) {
                        Arrays.fill(page, 0L);
                        pagePool.add(page);
                    }
                }
                touchedPages.clear();
                if (trimExcess && pages.length > MAX_RETAINED_PAGE_DIR) {
                    pages = null;
                }
            }
            isPaged = false;
            hasOutOfBoundsKey = false;
            seen = 0;
        }

        private boolean addBatchPagedFrom(ColumnView view, int from, int rowCount, int knownCount) {
            long[][] p = this.pages;
            assert p != null;
            int known = knownCount;
            long s = this.seen;
            final long contig = view.contiguousAddress(2);
            if (contig != 0) {
                for (int i = from; i < rowCount; i++) {
                    final int key = Unsafe.getInt(contig + ((long) i << 2));
                    if (key >= 0) {
                        assert known < 0 || key < known : "static symbol key out of bounds: key=" + key + ", limit=" + known;
                        if (known >= 0 && key >= known) {
                            known = UNKNOWN_SYMBOL_COUNT;
                            hasOutOfBoundsKey = true;
                        }
                        final int pageIdx = key >>> PAGE_BITS_SHIFT;
                        long[] page = pageIdx < p.length ? p[pageIdx] : null;
                        if (page == null) {
                            page = ensurePage(pageIdx);
                            p = this.pages;
                        }
                        final int wi = (key >>> 6) & PAGE_WORD_MASK;
                        final long mask = 1L << key;
                        final long w = page[wi];
                        if ((w & mask) == 0) {
                            page[wi] = w | mask;
                            if (++s == known) {
                                this.seen = s;
                                return true;
                            }
                        }
                    }
                }
                this.seen = s;
                return false;
            }
            if (view.isConstant() && !view.hasRowErrors()) {
                final int key = Unsafe.getInt(view.getDataAddress() + (view.mappedRow(0) << 2));
                if (key >= 0) {
                    assert known < 0 || key < known : "static symbol key out of bounds: key=" + key + ", limit=" + known;
                    if (known >= 0 && key >= known) {
                        known = UNKNOWN_SYMBOL_COUNT;
                        hasOutOfBoundsKey = true;
                    }
                    final int pageIdx = key >>> PAGE_BITS_SHIFT;
                    long[] page = pageIdx < p.length ? p[pageIdx] : null;
                    if (page == null) {
                        page = ensurePage(pageIdx);
                    }
                    final int wi = (key >>> 6) & PAGE_WORD_MASK;
                    final long mask = 1L << key;
                    final long w = page[wi];
                    if ((w & mask) == 0) {
                        page[wi] = w | mask;
                        this.seen = ++s;
                        return s == known;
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
                        hasOutOfBoundsKey = true;
                    }
                    final int pageIdx = key >>> PAGE_BITS_SHIFT;
                    long[] page = pageIdx < p.length ? p[pageIdx] : null;
                    if (page == null) {
                        page = ensurePage(pageIdx);
                        p = this.pages;
                    }
                    final int wi = (key >>> 6) & PAGE_WORD_MASK;
                    final long mask = 1L << key;
                    final long w = page[wi];
                    if ((w & mask) == 0) {
                        page[wi] = w | mask;
                        if (++s == known) {
                            this.seen = s;
                            return true;
                        }
                    }
                }
            }
            this.seen = s;
            return false;
        }

        private boolean addSingleFlatBitset(int key, int knownCount) {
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
            hasOutOfBoundsKey = true;
            promoteToPaged();
            final int pageIdx = key >>> PAGE_BITS_SHIFT;
            final long[] page = ensurePage(pageIdx);
            final int wi = (key >>> 6) & PAGE_WORD_MASK;
            final long mask = 1L << key;
            final long w = page[wi];
            if ((w & mask) == 0) {
                page[wi] = w | mask;
                seen++;
            }
            return false;
        }

        private long[] ensurePage(int pageIdx) {
            if (pages == null) {
                pages = new long[Math.min(MAX_PAGES, Math.max(4, pageIdx + 1))][];
            } else if (pageIdx >= pages.length) {
                final int grown = Math.min(MAX_PAGES, Math.max(pageIdx + 1, pages.length << 1));
                pages = Arrays.copyOf(pages, grown);
            }
            long[] page = pages[pageIdx];
            if (page == null) {
                page = pagePool.size() > 0 ? pagePool.popLast() : new long[PAGE_WORDS];
                touchedPages.add(pageIdx);
                pages[pageIdx] = page;
            }
            return page;
        }

        private void initFlatBitset(int knownCount) {
            final int words = (knownCount + 63) >>> 6;
            if (bits == null || bits.length < words) {
                bits = new long[words];
            } else {
                Arrays.fill(bits, 0, words, 0L);
            }
            wordCount = words;
            bitsetLimit = knownCount;
        }

        private void initPagedBitset(int knownCount) {
            final int neededPages = knownCount > 0 ? ((knownCount - 1) >>> PAGE_BITS_SHIFT) + 1 : 4;
            if (pages == null || pages.length < neededPages) {
                pages = new long[neededPages][];
            }
            isPaged = true;
        }

        private void promoteToPaged() {
            final int existingWords = wordCount;
            final int existingPages = existingWords > 0 ? ((existingWords - 1) >>> PAGE_WORDS_SHIFT) + 1 : 0;
            initPagedBitset(UNKNOWN_SYMBOL_COUNT);
            if (bits != null && existingPages > 0) {
                for (int pg = 0; pg < existingPages; pg++) {
                    final int base = pg << PAGE_WORDS_SHIFT;
                    final int len = Math.min(PAGE_WORDS, existingWords - base);
                    boolean hasBits = false;
                    for (int w = 0; w < len; w++) {
                        if (bits[base + w] != 0L) {
                            hasBits = true;
                            break;
                        }
                    }
                    if (hasBits) {
                        final long[] page = ensurePage(pg);
                        System.arraycopy(bits, base, page, 0, len);
                    }
                }
                Arrays.fill(bits, 0, existingWords, 0L);
            }
            wordCount = 0;
            bitsetLimit = 0;
        }
    }

    private static final class DriverState {
        private final ObjList<ColumnState> cols;
        private boolean hasPushed;
        private long @Nullable [] mergeScratch;

        private DriverState(int columnCount) {
            this.cols = new ObjList<>(columnCount);
            for (int i = 0; i < columnCount; i++) {
                this.cols.add(new ColumnState());
            }
        }

        private long[] ensureMergeScratch() {
            if (mergeScratch == null) {
                mergeScratch = new long[PAGE_WORDS];
            }
            return mergeScratch;
        }

        private void reset(boolean trimExcess) {
            hasPushed = false;
            for (int i = 0, n = cols.size(); i < n; i++) {
                cols.getQuick(i).reset(trimExcess);
            }
        }
    }

    final class Sink implements PipelineSink {
        private final AtomicIntegerArray columnDone;
        private final ObjList<DriverState> drivers = new ObjList<>();
        private final long[] finalCounts;
        private final AtomicIntegerArray knownCounts;
        private final IntList mergePages = new IntList();
        private final IntList mergeTaskCols = new IntList();
        private final IntList mergeTaskLengths = new IntList();
        private final IntList mergeTaskOffsets = new IntList();
        private final ObjList<long @Nullable []> mergedBits;
        private final IntList pushedDriverIndices = new IntList();
        private final AtomicInteger remainingColumns = new AtomicInteger();
        private long @Nullable [] activePageMask;
        private int activeDrivers;
        private @Nullable PlanAnalysis analysis;
        private boolean isMergePhase;
        private int mergeTaskCount;
        private long @Nullable [] mergeTaskResults;

        private Sink() {
            this.knownCounts = new AtomicIntegerArray(columnCount);
            this.finalCounts = new long[columnCount];
            this.columnDone = new AtomicIntegerArray(columnCount);
            this.mergedBits = new ObjList<>(columnCount);
            for (int i = 0; i < columnCount; i++) {
                this.knownCounts.set(i, UNINIT_SYMBOL_COUNT);
                this.mergedBits.add(null);
            }
        }

        @Override
        public boolean canEndInput() {
            return true;
        }

        @Override
        public int combine() {
            if (isMergePhase) {
                assert mergeTaskResults != null;
                for (int p = 0; p < mergeTaskCount; p++) {
                    finalCounts[mergeTaskCols.getQuick(p)] += mergeTaskResults[p * MERGE_RESULT_STRIDE];
                }
                isMergePhase = false;
                mergeTaskCount = 0;
                mergePages.clear();
                mergeTaskCols.clear();
                mergeTaskOffsets.clear();
                mergeTaskLengths.clear();
                return 0;
            }

            pushedDriverIndices.clear();
            for (int d = 0; d < activeDrivers; d++) {
                if (drivers.getQuick(d).hasPushed) {
                    pushedDriverIndices.add(d);
                }
            }
            final int pushedDrivers = pushedDriverIndices.size();
            mergePages.clear();
            mergeTaskCols.clear();
            mergeTaskOffsets.clear();
            mergeTaskLengths.clear();

            for (int c = 0; c < columnCount; c++) {
                final int known = knownCounts.get(c);
                if (columnDone.get(c) != 0 && known >= 0) {
                    finalCounts[c] = known;
                    continue;
                }
                if (pushedDrivers == 0) {
                    finalCounts[c] = 0;
                    continue;
                }
                if (pushedDrivers == 1) {
                    finalCounts[c] = drivers.getQuick(pushedDriverIndices.getQuick(0)).cols.getQuick(c).count();
                    continue;
                }
                boolean hasPaged = false;
                int maxWords = 0;
                for (int idx = 0; idx < pushedDrivers; idx++) {
                    final ColumnState cs = drivers.getQuick(pushedDriverIndices.getQuick(idx)).cols.getQuick(c);
                    if (cs.isPaged) {
                        hasPaged = true;
                    }
                    if (cs.wordCount > maxWords) {
                        maxWords = cs.wordCount;
                    }
                }
                if (!hasPaged) {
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
                        for (int idx = 0; idx < pushedDrivers; idx++) {
                            final ColumnState cs = drivers.getQuick(pushedDriverIndices.getQuick(idx)).cols.getQuick(c);
                            if (cs.bits != null) {
                                final long[] src = cs.bits;
                                for (int w = 0, wc = cs.wordCount; w < wc; w++) {
                                    acc[w] |= src[w];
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
                    if (activePageMask == null) {
                        activePageMask = new long[PAGE_MASK_WORDS];
                    }
                    final long[] mask = activePageMask;
                    final int colPagesStart = mergePages.size();
                    for (int idx = 0; idx < pushedDrivers; idx++) {
                        final ColumnState cs = drivers.getQuick(pushedDriverIndices.getQuick(idx)).cols.getQuick(c);
                        if (cs.isPaged) {
                            final IntList touched = cs.touchedPages;
                            for (int i = 0, n = touched.size(); i < n; i++) {
                                final int pg = touched.getQuick(i);
                                final int mw = pg >>> 6;
                                final long mb = 1L << pg;
                                if ((mask[mw] & mb) == 0) {
                                    mask[mw] |= mb;
                                    mergePages.add(pg);
                                }
                            }
                        } else if (cs.bits != null && cs.wordCount > 0) {
                            final int flatPages = ((cs.wordCount - 1) >>> PAGE_WORDS_SHIFT) + 1;
                            for (int pg = 0; pg < flatPages; pg++) {
                                final int mw = pg >>> 6;
                                final long mb = 1L << pg;
                                if ((mask[mw] & mb) == 0) {
                                    mask[mw] |= mb;
                                    mergePages.add(pg);
                                }
                            }
                        }
                    }
                    final int colPagesEnd = mergePages.size();
                    for (int i = colPagesStart; i < colPagesEnd; i++) {
                        mask[mergePages.getQuick(i) >>> 6] = 0L;
                    }
                    final int colPageCount = colPagesEnd - colPagesStart;
                    if (colPageCount == 0) {
                        finalCounts[c] = 0;
                    } else if (segment != null && activeDrivers > 1 && colPageCount >= PARALLEL_MERGE_MIN_PAGES) {
                        finalCounts[c] = 0;
                        final int tasks = Math.min(colPageCount, activeDrivers * 2);
                        int pos = colPagesStart;
                        for (int t = 0; t < tasks; t++) {
                            final int remainingPages = colPagesEnd - pos;
                            final int remainingTasks = tasks - t;
                            final int len = (remainingPages + remainingTasks - 1) / remainingTasks;
                            mergeTaskCols.add(c);
                            mergeTaskOffsets.add(pos);
                            mergeTaskLengths.add(len);
                            pos += len;
                        }
                    } else {
                        final long[] scratch = drivers.getQuick(0).ensureMergeScratch();
                        long total = 0;
                        for (int i = colPagesStart; i < colPagesEnd; i++) {
                            total += mergePage(c, mergePages.getQuick(i), scratch);
                        }
                        finalCounts[c] = total;
                        mergePages.setPos(colPagesStart);
                    }
                }
            }

            mergeTaskCount = mergeTaskCols.size();
            if (mergeTaskCount > 0) {
                final int needed = mergeTaskCount * MERGE_RESULT_STRIDE;
                if (mergeTaskResults == null || mergeTaskResults.length < needed) {
                    mergeTaskResults = new long[needed];
                }
                for (int d = 0; d < activeDrivers; d++) {
                    drivers.getQuick(d).ensureMergeScratch();
                }
                isMergePhase = true;
                return mergeTaskCount;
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
        public boolean merge(int part, int driver) {
            final int col = mergeTaskCols.getQuick(part);
            final int from = mergeTaskOffsets.getQuick(part);
            final int to = from + mergeTaskLengths.getQuick(part);
            final long[] scratch = drivers.getQuick(driver).mergeScratch;
            assert scratch != null;
            assert mergeTaskResults != null;
            long total = 0;
            for (int i = from; i < to; i++) {
                if (i > from && ((i - from) & 15) == 0) {
                    BatchDriver.throwIfCancelled(circuitBreaker);
                }
                total += mergePage(col, mergePages.getQuick(i), scratch);
            }
            mergeTaskResults[part * MERGE_RESULT_STRIDE] = total;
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
                final ColumnState cs = ds.cols.getQuick(c);
                final boolean hasReachedAll = cs.addBatch(view, rowCount, known);
                if (cs.hasOutOfBoundsKey) {
                    knownCounts.set(c, UNKNOWN_SYMBOL_COUNT);
                } else if (hasReachedAll && columnDone.compareAndSet(c, 0, 1)) {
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

        private long mergePage(int col, int pageIdx, long[] scratch) {
            long[] firstPage = null;
            int firstLen = 0;
            boolean hasCopied = false;
            final int flatBase = pageIdx << PAGE_WORDS_SHIFT;
            for (int idx = 0, n = pushedDriverIndices.size(); idx < n; idx++) {
                final ColumnState cs = drivers.getQuick(pushedDriverIndices.getQuick(idx)).cols.getQuick(col);
                final long[] src;
                final int srcOffset;
                final int srcLen;
                if (cs.isPaged) {
                    if (cs.pages == null || pageIdx >= cs.pages.length) {
                        continue;
                    }
                    src = cs.pages[pageIdx];
                    if (src == null) {
                        continue;
                    }
                    srcOffset = 0;
                    srcLen = PAGE_WORDS;
                } else {
                    if (cs.bits == null || flatBase >= cs.wordCount) {
                        continue;
                    }
                    src = cs.bits;
                    srcOffset = flatBase;
                    srcLen = Math.min(PAGE_WORDS, cs.wordCount - flatBase);
                }
                if (firstPage == null) {
                    firstPage = src;
                    firstLen = srcLen;
                    if (srcOffset != 0) {
                        System.arraycopy(src, srcOffset, scratch, 0, srcLen);
                        if (srcLen < PAGE_WORDS) {
                            Arrays.fill(scratch, srcLen, PAGE_WORDS, 0L);
                        }
                        hasCopied = true;
                    }
                } else {
                    if (!hasCopied) {
                        System.arraycopy(firstPage, 0, scratch, 0, firstLen);
                        if (firstLen < PAGE_WORDS) {
                            Arrays.fill(scratch, firstLen, PAGE_WORDS, 0L);
                        }
                        hasCopied = true;
                    }
                    if (srcOffset == 0 && srcLen == PAGE_WORDS) {
                        for (int w = 0; w < PAGE_WORDS; w++) {
                            scratch[w] |= src[w];
                        }
                    } else {
                        for (int w = 0; w < srcLen; w++) {
                            scratch[w] |= src[srcOffset + w];
                        }
                    }
                }
            }
            if (firstPage == null) {
                return 0;
            }
            final long[] target = hasCopied ? scratch : firstPage;
            final int len = hasCopied ? PAGE_WORDS : firstLen;
            long count = 0;
            for (int w = 0; w < len; w++) {
                count += Long.bitCount(target[w]);
            }
            return count;
        }

        private void open(@Nullable PlanAnalysis analysis, int driverCount) {
            this.analysis = analysis;
            this.activeDrivers = driverCount;
            this.isMergePhase = false;
            this.mergeTaskCount = 0;
            while (drivers.size() < driverCount) {
                drivers.add(new DriverState(columnCount));
            }
            for (int i = 0; i < driverCount; i++) {
                drivers.getQuick(i).reset(false);
            }
            remainingColumns.set(columnCount);
            for (int i = 0; i < columnCount; i++) {
                knownCounts.set(i, UNINIT_SYMBOL_COUNT);
                finalCounts[i] = 0;
                columnDone.set(i, 0);
            }
        }

        private void release() {
            isMergePhase = false;
            mergeTaskCount = 0;
            mergePages.clear();
            mergeTaskCols.clear();
            mergeTaskOffsets.clear();
            mergeTaskLengths.clear();
            pushedDriverIndices.clear();
            for (int i = 0, n = drivers.size(); i < n; i++) {
                drivers.getQuick(i).reset(true);
            }
            analysis = null;
        }
    }
}
