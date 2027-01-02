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
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLongArray;

/**
 * Single-group {@code count_distinct(sym)} over one or more static {@code SYMBOL} input columns, see
 * {@link GroupSpec#isSymbolDistinctCount()}. Tracks observed non-null symbol keys in a native off-heap
 * flat bitset per driver for dictionaries up to 262,144 symbols and a lazy paged native bitset
 * (8 KiB pages = 65,536 bits/page) for larger or unbounded dictionaries -- all strictly tracked against
 * the query {@link MemoryTracker} -- combining via bitwise OR and hardware {@code Long.bitCount}
 * (in parallel across active drivers when multiple pages are active) and stopping as soon as every known
 * dictionary symbol has been observed.
 */
final class CountDistinctSymbol implements BatchOperator {
    static final BatchTraits TRAITS = BatchTraits.BLOCKING.earlyEnd();
    // Up to 262,144 symbols -> 32 KiB flat bitset per active driver (exact multiple of PAGE_BITS).
    private static final int MAX_FLAT_BITSET_KEYS = 1 << 18;
    // Lazy paged bitset: 65,536 bits = 1,024 longs = 8 KiB per page; 32,768 pages cover [0, Integer.MAX_VALUE].
    private static final int PAGE_BITS_SHIFT = 16;
    private static final int PAGE_WORDS_SHIFT = PAGE_BITS_SHIFT - 6;
    private static final int PAGE_WORDS = 1 << PAGE_WORDS_SHIFT;
    private static final long PAGE_BYTES = (long) PAGE_WORDS * Long.BYTES;
    private static final int PAGE_WORD_MASK = PAGE_WORDS - 1;
    private static final int MAX_PAGES = 1 << (Integer.SIZE - 1 - PAGE_BITS_SHIFT);
    // Active page mask: 32,768 bits = 512 longs = 4 KiB.
    private static final int PAGE_MASK_WORDS = MAX_PAGES >>> 6;
    private static final long PAGE_MASK_BYTES = (long) PAGE_MASK_WORDS * Long.BYTES;
    // Dispatch parallel merge tasks when at least 4 pages (262K+ symbol span) are active across multiple drivers.
    private static final int PARALLEL_MERGE_MIN_PAGES = 4;
    // 128-byte stride between per-task merge totals to prevent false sharing.
    private static final int MERGE_RESULT_STRIDE = 128 / Long.BYTES;
    // Single atomic state per column:
    //   UNINIT (-2): not yet resolved
    //   UNKNOWN (-1): unbounded / invalidated by an out-of-bounds key (sticky; disables early exit)
    //   0..Integer.MAX_VALUE: known symbol count k, actively scanning
    //   DONE_BIT | k: a driver observed all k symbols [0, k)
    private static final long UNINIT_SYMBOL_COUNT = -2L;
    private static final long UNKNOWN_SYMBOL_COUNT = -1L;
    private static final long DONE_BIT = 1L << 32;
    private static final long KNOWN_MASK = 0xFFFF_FFFFL;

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

    private static void checkRowErrors(ColumnView view, int from, int rowCount) {
        for (int i = from; i < rowCount; i++) {
            final long err = view.errorAddress(i);
            if (err != 0) {
                throw NativeExpressions.cellError(err);
            }
        }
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
        sink.open(PlanAnalysis.of(open.getExecutionContext()), driverCount, tracker);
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
        inputSource = null;
        failure = segment != null ? segment.release(failure) : failure;
        sink.release();
        tracker = null;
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
            if (sink.columnState.get(i) == UNINIT_SYMBOL_COUNT) {
                final SymbolTable table = inputSource.getSymbolTable(argColumns[i]);
                if (table != null) {
                    final StaticSymbolTable staticTable = table.getStaticSymbolTable();
                    final long resolved = staticTable != null ? staticTable.getSymbolCount() : UNKNOWN_SYMBOL_COUNT;
                    sink.columnState.compareAndSet(i, UNINIT_SYMBOL_COUNT, resolved);
                }
            }
        }
    }

    private static final class ColumnState {
        private final IntList touchedPages = new IntList();
        private long bitsAddr;
        private int bitsWordCap;
        private int bitsetLimit;
        private boolean hasOutOfBoundsKey;
        private boolean isPaged;
        private long pagesAddr;
        private int pagesCap;
        private long seen;
        private int wordCount;

        boolean addBatch(ColumnView view, int rowCount, int knownCount, @Nullable MemoryTracker tracker) {
            if (rowCount == 0) {
                return false;
            }
            final int layout = view.getLayout();
            if (layout == ColumnView.LAYOUT_UNREAD) {
                throw ColumnView.unreadColumnError();
            }
            final boolean hasErrors = view.hasRowErrors();
            if (layout == ColumnView.LAYOUT_ABSENT) {
                if (hasErrors) {
                    checkRowErrors(view, 0, rowCount);
                }
                return knownCount == 0;
            }
            if (knownCount == 0 && !hasOutOfBoundsKey) {
                if (hasErrors) {
                    checkRowErrors(view, 0, rowCount);
                }
                if (hasNoNonNullKeys(view, rowCount)) {
                    return true;
                }
                hasOutOfBoundsKey = true;
            }
            final int effectiveKnown = hasOutOfBoundsKey ? (int) UNKNOWN_SYMBOL_COUNT : knownCount;
            if (!isPaged && wordCount == 0) {
                if (effectiveKnown > 0 && effectiveKnown <= MAX_FLAT_BITSET_KEYS) {
                    initFlatBitset(effectiveKnown, tracker);
                } else {
                    initPagedBitset(effectiveKnown, tracker);
                }
            }
            if (isPaged) {
                return addBatchPagedFrom(view, 0, rowCount, effectiveKnown, tracker);
            }
            final long contig = view.contiguousAddress(2);
            if (contig != 0) {
                final long bAddr = this.bitsAddr;
                assert bAddr != 0;
                final int limit = this.bitsetLimit;
                long s = this.seen;
                for (int i = 0; i < rowCount; i++) {
                    if (hasErrors) {
                        final long err = view.errorAddress(i);
                        if (err != 0) {
                            throw NativeExpressions.cellError(err);
                        }
                    }
                    final int key = Unsafe.getInt(contig + ((long) i << 2));
                    if (key >= 0) {
                        if (key < limit) {
                            final long wordAddr = bAddr + ((long) (key >>> 6) << 3);
                            final long mask = 1L << key;
                            final long w = Unsafe.getLong(wordAddr);
                            if ((w & mask) == 0) {
                                Unsafe.putLong(wordAddr, w | mask);
                                if (++s == effectiveKnown && !hasErrors) {
                                    this.seen = s;
                                    return true;
                                }
                            }
                        } else {
                            this.seen = s;
                            this.hasOutOfBoundsKey = true;
                            promoteToPaged(tracker);
                            return addBatchPagedFrom(view, i, rowCount, (int) UNKNOWN_SYMBOL_COUNT, tracker);
                        }
                    }
                }
                this.seen = s;
                return effectiveKnown >= 0 && s == effectiveKnown;
            }
            if (view.isConstant() && !hasErrors) {
                final int key = Unsafe.getInt(view.getDataAddress() + (view.mappedRow(0) << 2));
                if (key < 0) {
                    return false;
                }
                return addSingleFlatBitset(key, effectiveKnown, tracker);
            }
            final long dataAddr = view.getDataAddress();
            final long bAddr = this.bitsAddr;
            assert bAddr != 0;
            final int limit = this.bitsetLimit;
            long s = this.seen;
            for (int i = 0; i < rowCount; i++) {
                if (hasErrors) {
                    final long err = view.errorAddress(i);
                    if (err != 0) {
                        throw NativeExpressions.cellError(err);
                    }
                }
                final long phys = view.physicalRow(i);
                final int key = Unsafe.getInt(dataAddr + (phys << 2));
                if (key >= 0) {
                    if (key < limit) {
                        final long wordAddr = bAddr + ((long) (key >>> 6) << 3);
                        final long mask = 1L << key;
                        final long w = Unsafe.getLong(wordAddr);
                        if ((w & mask) == 0) {
                            Unsafe.putLong(wordAddr, w | mask);
                            if (++s == effectiveKnown && !hasErrors) {
                                this.seen = s;
                                return true;
                            }
                        }
                    } else {
                        this.seen = s;
                        this.hasOutOfBoundsKey = true;
                        promoteToPaged(tracker);
                        return addBatchPagedFrom(view, i, rowCount, (int) UNKNOWN_SYMBOL_COUNT, tracker);
                    }
                }
            }
            this.seen = s;
            return effectiveKnown >= 0 && s == effectiveKnown;
        }

        long count() {
            return seen;
        }

        void freeAll(@Nullable MemoryTracker tracker) {
            if (bitsAddr != 0) {
                bitsAddr = Unsafe.free(bitsAddr, (long) bitsWordCap * Long.BYTES, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
                bitsWordCap = 0;
            }
            wordCount = 0;
            bitsetLimit = 0;
            if (pagesAddr != 0) {
                for (int i = 0, n = touchedPages.size(); i < n; i++) {
                    final int pageIdx = touchedPages.getQuick(i);
                    final long slotAddr = pagesAddr + ((long) pageIdx << 3);
                    final long page = Unsafe.getLong(slotAddr);
                    if (page != 0) {
                        Unsafe.free(page, PAGE_BYTES, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
                        Unsafe.putLong(slotAddr, 0L);
                    }
                }
                touchedPages.clear();
                pagesAddr = Unsafe.free(pagesAddr, (long) pagesCap * Long.BYTES, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
                pagesCap = 0;
            } else {
                touchedPages.clear();
            }
            isPaged = false;
            hasOutOfBoundsKey = false;
            seen = 0;
        }

        private boolean addBatchPagedFrom(ColumnView view, int from, int rowCount, int knownCount, @Nullable MemoryTracker tracker) {
            int known = knownCount;
            long s = this.seen;
            final boolean hasErrors = view.hasRowErrors();
            final long contig = view.contiguousAddress(2);
            if (contig != 0) {
                for (int i = from; i < rowCount; i++) {
                    if (hasErrors) {
                        final long err = view.errorAddress(i);
                        if (err != 0) {
                            throw NativeExpressions.cellError(err);
                        }
                    }
                    final int key = Unsafe.getInt(contig + ((long) i << 2));
                    if (key >= 0) {
                        if (known >= 0 && key >= known) {
                            known = (int) UNKNOWN_SYMBOL_COUNT;
                            hasOutOfBoundsKey = true;
                        }
                        final int pageIdx = key >>> PAGE_BITS_SHIFT;
                        long page = pageIdx < pagesCap ? Unsafe.getLong(pagesAddr + ((long) pageIdx << 3)) : 0;
                        if (page == 0) {
                            page = ensurePage(pageIdx, tracker);
                        }
                        final long wordAddr = page + ((long) ((key >>> 6) & PAGE_WORD_MASK) << 3);
                        final long mask = 1L << key;
                        final long w = Unsafe.getLong(wordAddr);
                        if ((w & mask) == 0) {
                            Unsafe.putLong(wordAddr, w | mask);
                            if (++s == known && !hasErrors) {
                                this.seen = s;
                                return true;
                            }
                        }
                    }
                }
                this.seen = s;
                return known >= 0 && s == known;
            }
            if (view.isConstant() && !hasErrors) {
                final int key = Unsafe.getInt(view.getDataAddress() + (view.mappedRow(0) << 2));
                if (key >= 0) {
                    if (known >= 0 && key >= known) {
                        known = (int) UNKNOWN_SYMBOL_COUNT;
                        hasOutOfBoundsKey = true;
                    }
                    final int pageIdx = key >>> PAGE_BITS_SHIFT;
                    long page = pageIdx < pagesCap ? Unsafe.getLong(pagesAddr + ((long) pageIdx << 3)) : 0;
                    if (page == 0) {
                        page = ensurePage(pageIdx, tracker);
                    }
                    final long wordAddr = page + ((long) ((key >>> 6) & PAGE_WORD_MASK) << 3);
                    final long mask = 1L << key;
                    final long w = Unsafe.getLong(wordAddr);
                    if ((w & mask) == 0) {
                        Unsafe.putLong(wordAddr, w | mask);
                        this.seen = ++s;
                        return known >= 0 && s == known;
                    }
                }
                return false;
            }
            final long dataAddr = view.getDataAddress();
            for (int i = from; i < rowCount; i++) {
                if (hasErrors) {
                    final long err = view.errorAddress(i);
                    if (err != 0) {
                        throw NativeExpressions.cellError(err);
                    }
                }
                final long phys = view.physicalRow(i);
                final int key = Unsafe.getInt(dataAddr + (phys << 2));
                if (key >= 0) {
                    if (known >= 0 && key >= known) {
                        known = (int) UNKNOWN_SYMBOL_COUNT;
                        hasOutOfBoundsKey = true;
                    }
                    final int pageIdx = key >>> PAGE_BITS_SHIFT;
                    long page = pageIdx < pagesCap ? Unsafe.getLong(pagesAddr + ((long) pageIdx << 3)) : 0;
                    if (page == 0) {
                        page = ensurePage(pageIdx, tracker);
                    }
                    final long wordAddr = page + ((long) ((key >>> 6) & PAGE_WORD_MASK) << 3);
                    final long mask = 1L << key;
                    final long w = Unsafe.getLong(wordAddr);
                    if ((w & mask) == 0) {
                        Unsafe.putLong(wordAddr, w | mask);
                        if (++s == known && !hasErrors) {
                            this.seen = s;
                            return true;
                        }
                    }
                }
            }
            this.seen = s;
            return known >= 0 && s == known;
        }

        private boolean addSingleFlatBitset(int key, int knownCount, @Nullable MemoryTracker tracker) {
            final long bAddr = this.bitsAddr;
            assert bAddr != 0;
            if (key < bitsetLimit) {
                final long wordAddr = bAddr + ((long) (key >>> 6) << 3);
                final long mask = 1L << key;
                final long w = Unsafe.getLong(wordAddr);
                if ((w & mask) == 0) {
                    Unsafe.putLong(wordAddr, w | mask);
                    return ++seen == knownCount;
                }
                return false;
            }
            hasOutOfBoundsKey = true;
            promoteToPaged(tracker);
            final int pageIdx = key >>> PAGE_BITS_SHIFT;
            final long page = ensurePage(pageIdx, tracker);
            final long wordAddr = page + ((long) ((key >>> 6) & PAGE_WORD_MASK) << 3);
            final long mask = 1L << key;
            final long w = Unsafe.getLong(wordAddr);
            if ((w & mask) == 0) {
                Unsafe.putLong(wordAddr, w | mask);
                seen++;
            }
            return false;
        }

        private long ensurePage(int pageIdx, @Nullable MemoryTracker tracker) {
            if (pagesAddr == 0 || pageIdx >= pagesCap) {
                ensurePageDir(pageIdx + 1, tracker);
            }
            final long slotAddr = pagesAddr + ((long) pageIdx << 3);
            long page = Unsafe.getLong(slotAddr);
            if (page == 0) {
                page = Unsafe.calloc(PAGE_BYTES, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
                Unsafe.putLong(slotAddr, page);
                touchedPages.add(pageIdx);
            }
            return page;
        }

        private void ensurePageDir(int minCap, @Nullable MemoryTracker tracker) {
            if (pagesAddr == 0) {
                final int cap = Math.min(MAX_PAGES, Math.max(4, minCap));
                pagesAddr = Unsafe.calloc((long) cap * Long.BYTES, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
                pagesCap = cap;
            } else if (minCap > pagesCap) {
                final int grown = Math.min(MAX_PAGES, Math.max(minCap, pagesCap << 1));
                final long oldBytes = (long) pagesCap * Long.BYTES;
                final long newBytes = (long) grown * Long.BYTES;
                final long newAddr = Unsafe.calloc(newBytes, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
                Vect.memcpy(newAddr, pagesAddr, oldBytes);
                Unsafe.free(pagesAddr, oldBytes, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
                pagesAddr = newAddr;
                pagesCap = grown;
            }
        }

        private void initFlatBitset(int knownCount, @Nullable MemoryTracker tracker) {
            final int words = (knownCount + 63) >>> 6;
            final long bytes = (long) words * Long.BYTES;
            if (bitsAddr == 0) {
                bitsAddr = Unsafe.calloc(bytes, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
                bitsWordCap = words;
            } else if (bitsWordCap < words) {
                final long newAddr = Unsafe.calloc(bytes, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
                Unsafe.free(bitsAddr, (long) bitsWordCap * Long.BYTES, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
                bitsAddr = newAddr;
                bitsWordCap = words;
            } else {
                Vect.memset(bitsAddr, bytes, 0);
            }
            wordCount = words;
            bitsetLimit = knownCount;
        }

        private void initPagedBitset(int knownCount, @Nullable MemoryTracker tracker) {
            final int neededPages = knownCount > 0 ? ((knownCount - 1) >>> PAGE_BITS_SHIFT) + 1 : 4;
            ensurePageDir(neededPages, tracker);
            isPaged = true;
        }

        private void promoteToPaged(@Nullable MemoryTracker tracker) {
            final int existingWords = wordCount;
            final int existingPages = existingWords > 0 ? ((existingWords - 1) >>> PAGE_WORDS_SHIFT) + 1 : 0;
            initPagedBitset((int) UNKNOWN_SYMBOL_COUNT, tracker);
            if (bitsAddr != 0 && existingPages > 0) {
                for (int pg = 0; pg < existingPages; pg++) {
                    final int base = pg << PAGE_WORDS_SHIFT;
                    final int len = Math.min(PAGE_WORDS, existingWords - base);
                    boolean hasBits = false;
                    for (int w = 0; w < len; w++) {
                        if (Unsafe.getLong(bitsAddr + ((long) (base + w) << 3)) != 0L) {
                            hasBits = true;
                            break;
                        }
                    }
                    if (hasBits) {
                        final long page = ensurePage(pg, tracker);
                        Vect.memcpy(page, bitsAddr + ((long) base << 3), (long) len << 3);
                    }
                }
                bitsAddr = Unsafe.free(bitsAddr, (long) bitsWordCap * Long.BYTES, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
                bitsWordCap = 0;
            }
            wordCount = 0;
            bitsetLimit = 0;
        }
    }

    private static final class DriverState {
        private final ObjList<ColumnState> cols;
        private boolean hasPushed;
        private long mergeScratchAddr;

        private DriverState(int columnCount) {
            this.cols = new ObjList<>(columnCount);
            for (int i = 0; i < columnCount; i++) {
                this.cols.add(new ColumnState());
            }
        }

        private long ensureMergeScratch(@Nullable MemoryTracker tracker) {
            if (mergeScratchAddr == 0) {
                mergeScratchAddr = Unsafe.calloc(PAGE_BYTES, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
            }
            return mergeScratchAddr;
        }

        private void freeAll(@Nullable MemoryTracker tracker) {
            hasPushed = false;
            if (mergeScratchAddr != 0) {
                mergeScratchAddr = Unsafe.free(mergeScratchAddr, PAGE_BYTES, MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker);
            }
            for (int i = 0, n = cols.size(); i < n; i++) {
                cols.getQuick(i).freeAll(tracker);
            }
        }
    }

    final class Sink implements PipelineSink {
        private final AtomicLongArray columnState;
        private final ObjList<DriverState> drivers = new ObjList<>();
        private final long[] finalCounts;
        private final IntList mergePages = new IntList();
        private final IntList mergeTaskCols = new IntList();
        private final IntList mergeTaskLengths = new IntList();
        private final IntList mergeTaskOffsets = new IntList();
        private final LongList mergedBitsAddrs;
        private final IntList mergedBitsCaps;
        private final IntList pushedDriverIndices = new IntList();
        private final AtomicInteger remainingColumns = new AtomicInteger();
        private int activeDrivers;
        private long activePageMaskAddr;
        private @Nullable MemoryTracker activeTracker;
        private @Nullable PlanAnalysis analysis;
        private boolean isMergePhase;
        private int mergeTaskCount;
        private long @Nullable [] mergeTaskResults;

        private Sink() {
            this.columnState = new AtomicLongArray(columnCount);
            this.finalCounts = new long[columnCount];
            this.mergedBitsAddrs = new LongList(columnCount);
            this.mergedBitsCaps = new IntList(columnCount);
            for (int i = 0; i < columnCount; i++) {
                this.columnState.set(i, UNINIT_SYMBOL_COUNT);
                this.mergedBitsAddrs.add(0L);
                this.mergedBitsCaps.add(0);
            }
        }

        @Override
        public boolean canEndInput() {
            return true;
        }

        @Override
        public int combine() {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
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
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                boolean hasAnyOutOfBounds = false;
                for (int idx = 0; idx < pushedDrivers; idx++) {
                    if (drivers.getQuick(pushedDriverIndices.getQuick(idx)).cols.getQuick(c).hasOutOfBoundsKey) {
                        hasAnyOutOfBounds = true;
                        break;
                    }
                }
                final long colSt = columnState.get(c);
                if (!hasAnyOutOfBounds && colSt >= DONE_BIT) {
                    finalCounts[c] = colSt & KNOWN_MASK;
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
                        final long accAddr = ensureMergedBits(c, maxWords);
                        for (int idx = 0; idx < pushedDrivers; idx++) {
                            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                            final ColumnState cs = drivers.getQuick(pushedDriverIndices.getQuick(idx)).cols.getQuick(c);
                            if (cs.bitsAddr != 0) {
                                final long srcAddr = cs.bitsAddr;
                                for (int w = 0, wc = cs.wordCount; w < wc; w++) {
                                    final long off = (long) w << 3;
                                    Unsafe.putLong(accAddr + off, Unsafe.getLong(accAddr + off) | Unsafe.getLong(srcAddr + off));
                                }
                            }
                        }
                        long total = 0;
                        for (int w = 0; w < maxWords; w++) {
                            total += Long.bitCount(Unsafe.getLong(accAddr + ((long) w << 3)));
                        }
                        finalCounts[c] = total;
                    }
                } else {
                    if (activePageMaskAddr == 0) {
                        activePageMaskAddr = Unsafe.calloc(PAGE_MASK_BYTES, MemoryTag.NATIVE_GROUP_BY_FUNCTION, activeTracker);
                    }
                    final long maskAddr = activePageMaskAddr;
                    final int colPagesStart = mergePages.size();
                    for (int idx = 0; idx < pushedDrivers; idx++) {
                        final ColumnState cs = drivers.getQuick(pushedDriverIndices.getQuick(idx)).cols.getQuick(c);
                        if (cs.isPaged) {
                            final IntList touched = cs.touchedPages;
                            for (int i = 0, n = touched.size(); i < n; i++) {
                                final int pg = touched.getQuick(i);
                                final long mOff = (long) (pg >>> 6) << 3;
                                final long mb = 1L << pg;
                                final long mw = Unsafe.getLong(maskAddr + mOff);
                                if ((mw & mb) == 0) {
                                    Unsafe.putLong(maskAddr + mOff, mw | mb);
                                    mergePages.add(pg);
                                }
                            }
                        } else if (cs.bitsAddr != 0 && cs.wordCount > 0) {
                            final int flatPages = ((cs.wordCount - 1) >>> PAGE_WORDS_SHIFT) + 1;
                            for (int pg = 0; pg < flatPages; pg++) {
                                final long mOff = (long) (pg >>> 6) << 3;
                                final long mb = 1L << pg;
                                final long mw = Unsafe.getLong(maskAddr + mOff);
                                if ((mw & mb) == 0) {
                                    Unsafe.putLong(maskAddr + mOff, mw | mb);
                                    mergePages.add(pg);
                                }
                            }
                        }
                    }
                    final int colPagesEnd = mergePages.size();
                    for (int i = colPagesStart; i < colPagesEnd; i++) {
                        Unsafe.putLong(maskAddr + ((long) (mergePages.getQuick(i) >>> 6) << 3), 0L);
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
                        final long scratchAddr = drivers.getQuick(0).ensureMergeScratch(activeTracker);
                        long total = 0;
                        for (int i = colPagesStart; i < colPagesEnd; i++) {
                            if ((i & 15) == 0) {
                                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                            }
                            total += mergePage(c, mergePages.getQuick(i), scratchAddr);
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
                    drivers.getQuick(d).ensureMergeScratch(activeTracker);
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
            final long scratchAddr = drivers.getQuick(driver).mergeScratchAddr;
            assert scratchAddr != 0;
            assert mergeTaskResults != null;
            long total = 0;
            for (int i = from; i < to; i++) {
                if (i > from && ((i - from) & 15) == 0) {
                    BatchDriver.throwIfCancelled(circuitBreaker);
                }
                total += mergePage(col, mergePages.getQuick(i), scratchAddr);
            }
            mergeTaskResults[part * MERGE_RESULT_STRIDE] = total;
            return true;
        }

        @Override
        public void push(int driver, int ordinal, BatchView batch) {
            BatchDriver.throwIfCancelled(circuitBreaker);
            final int rowCount = batch.getRowCount();
            if (isDone()) {
                checkRemainingColumnErrors(batch, 0, rowCount);
                return;
            }
            final DriverState ds = drivers.getQuick(driver);
            ds.hasPushed = true;
            final MemoryTracker memTracker = activeTracker;
            for (int c = 0; c < columnCount; c++) {
                long st = columnState.get(c);
                final ColumnView view = batch.getColumn(argColumns[c]);
                if (st >= DONE_BIT) {
                    if (rowCount > 0 && view.getLayout() != ColumnView.LAYOUT_UNREAD && view.hasRowErrors()) {
                        checkRowErrors(view, 0, rowCount);
                    }
                    continue;
                }
                if (st == UNINIT_SYMBOL_COUNT) {
                    // Never resolve UNKNOWN from an empty or absent-column batch; wait for a real column batch.
                    final int viewLayout = view.getLayout();
                    if (rowCount > 0 && viewLayout == ColumnView.LAYOUT_UNREAD) {
                        throw ColumnView.unreadColumnError();
                    }
                    if (rowCount > 0 && viewLayout != ColumnView.LAYOUT_ABSENT) {
                        final SymbolTable tbl = view.getSymbolTable();
                        final StaticSymbolTable staticTable = tbl != null ? tbl.getStaticSymbolTable() : null;
                        final long resolved = staticTable != null ? staticTable.getSymbolCount() : UNKNOWN_SYMBOL_COUNT;
                        columnState.compareAndSet(c, UNINIT_SYMBOL_COUNT, resolved);
                        st = columnState.get(c);
                        if (st >= DONE_BIT) {
                            if (view.hasRowErrors()) {
                                checkRowErrors(view, 0, rowCount);
                            }
                            continue;
                        }
                    } else {
                        st = UNKNOWN_SYMBOL_COUNT;
                    }
                }
                final int known = st >= 0 ? (int) st : (int) UNKNOWN_SYMBOL_COUNT;
                final ColumnState cs = ds.cols.getQuick(c);
                final boolean hasReachedAll = cs.addBatch(view, rowCount, known, memTracker);
                if (cs.hasOutOfBoundsKey) {
                    invalidateColumnKnownCount(c);
                } else if (hasReachedAll && known >= 0 && columnState.compareAndSet(c, known, DONE_BIT | known)) {
                    if (remainingColumns.decrementAndGet() == 0 && allColumnsDone()) {
                        if (segment != null) {
                            segment.endInput();
                        }
                        checkRemainingColumnErrors(batch, c + 1, rowCount);
                        return;
                    }
                }
            }
        }

        private void checkRemainingColumnErrors(BatchView batch, int fromColumn, int rowCount) {
            if (rowCount <= 0) {
                return;
            }
            for (int c = fromColumn; c < columnCount; c++) {
                final ColumnView view = batch.getColumn(argColumns[c]);
                if (view.getLayout() != ColumnView.LAYOUT_UNREAD && view.hasRowErrors()) {
                    checkRowErrors(view, 0, rowCount);
                }
            }
        }

        @Override
        public boolean readsLongBatches() {
            return false;
        }

        private boolean allColumnsDone() {
            for (int i = 0; i < columnCount; i++) {
                if (columnState.get(i) < DONE_BIT) {
                    return false;
                }
            }
            return true;
        }

        private long ensureMergedBits(int col, int words) {
            final long bytes = (long) words * Long.BYTES;
            long addr = mergedBitsAddrs.getQuick(col);
            final int cap = mergedBitsCaps.getQuick(col);
            if (addr == 0) {
                addr = Unsafe.calloc(bytes, MemoryTag.NATIVE_GROUP_BY_FUNCTION, activeTracker);
                mergedBitsAddrs.setQuick(col, addr);
                mergedBitsCaps.setQuick(col, words);
            } else if (cap < words) {
                final long newAddr = Unsafe.calloc(bytes, MemoryTag.NATIVE_GROUP_BY_FUNCTION, activeTracker);
                Unsafe.free(addr, (long) cap * Long.BYTES, MemoryTag.NATIVE_GROUP_BY_FUNCTION, activeTracker);
                mergedBitsAddrs.setQuick(col, newAddr);
                mergedBitsCaps.setQuick(col, words);
                addr = newAddr;
            } else {
                Vect.memset(addr, bytes, 0);
            }
            return addr;
        }

        private boolean hasResolvedSymbolCounts() {
            for (int i = 0; i < columnCount; i++) {
                if (columnState.get(i) == UNINIT_SYMBOL_COUNT) {
                    return false;
                }
            }
            return true;
        }

        private void invalidateColumnKnownCount(int c) {
            while (true) {
                final long cur = columnState.get(c);
                if (cur == UNKNOWN_SYMBOL_COUNT) {
                    return;
                }
                if (columnState.compareAndSet(c, cur, UNKNOWN_SYMBOL_COUNT)) {
                    if (cur >= DONE_BIT) {
                        remainingColumns.incrementAndGet();
                    }
                    return;
                }
            }
        }

        private boolean isDone() {
            return remainingColumns.get() == 0 && allColumnsDone();
        }

        private long mergePage(int col, int pageIdx, long scratchAddr) {
            long firstPageAddr = 0;
            int firstLen = 0;
            boolean hasCopied = false;
            final int flatBase = pageIdx << PAGE_WORDS_SHIFT;
            for (int idx = 0, n = pushedDriverIndices.size(); idx < n; idx++) {
                final ColumnState cs = drivers.getQuick(pushedDriverIndices.getQuick(idx)).cols.getQuick(col);
                final long srcAddr;
                final int srcOffsetWords;
                final int srcLen;
                if (cs.isPaged) {
                    if (cs.pagesAddr == 0 || pageIdx >= cs.pagesCap) {
                        continue;
                    }
                    srcAddr = Unsafe.getLong(cs.pagesAddr + ((long) pageIdx << 3));
                    if (srcAddr == 0) {
                        continue;
                    }
                    srcOffsetWords = 0;
                    srcLen = PAGE_WORDS;
                } else {
                    if (cs.bitsAddr == 0 || flatBase >= cs.wordCount) {
                        continue;
                    }
                    srcAddr = cs.bitsAddr;
                    srcOffsetWords = flatBase;
                    srcLen = Math.min(PAGE_WORDS, cs.wordCount - flatBase);
                }
                final long srcStart = srcAddr + ((long) srcOffsetWords << 3);
                if (firstPageAddr == 0) {
                    firstPageAddr = srcStart;
                    firstLen = srcLen;
                    if (srcOffsetWords != 0) {
                        Vect.memcpy(scratchAddr, srcStart, (long) srcLen << 3);
                        if (srcLen < PAGE_WORDS) {
                            Vect.memset(scratchAddr + ((long) srcLen << 3), (long) (PAGE_WORDS - srcLen) << 3, 0);
                        }
                        hasCopied = true;
                    }
                } else {
                    if (!hasCopied) {
                        Vect.memcpy(scratchAddr, firstPageAddr, (long) firstLen << 3);
                        if (firstLen < PAGE_WORDS) {
                            Vect.memset(scratchAddr + ((long) firstLen << 3), (long) (PAGE_WORDS - firstLen) << 3, 0);
                        }
                        hasCopied = true;
                    }
                    for (int w = 0; w < srcLen; w++) {
                        final long off = (long) w << 3;
                        Unsafe.putLong(scratchAddr + off, Unsafe.getLong(scratchAddr + off) | Unsafe.getLong(srcStart + off));
                    }
                }
            }
            if (firstPageAddr == 0) {
                return 0;
            }
            final long targetAddr = hasCopied ? scratchAddr : firstPageAddr;
            final int len = hasCopied ? PAGE_WORDS : firstLen;
            long count = 0;
            for (int w = 0; w < len; w++) {
                count += Long.bitCount(Unsafe.getLong(targetAddr + ((long) w << 3)));
            }
            return count;
        }

        private void open(@Nullable PlanAnalysis analysis, int driverCount, @Nullable MemoryTracker memTracker) {
            release();
            this.analysis = analysis;
            this.activeDrivers = driverCount;
            this.activeTracker = memTracker;
            this.isMergePhase = false;
            this.mergeTaskCount = 0;
            while (drivers.size() < driverCount) {
                drivers.add(new DriverState(columnCount));
            }
            remainingColumns.set(columnCount);
            for (int i = 0; i < columnCount; i++) {
                columnState.set(i, UNINIT_SYMBOL_COUNT);
                finalCounts[i] = 0;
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
            final MemoryTracker memTracker = activeTracker;
            if (activePageMaskAddr != 0) {
                activePageMaskAddr = Unsafe.free(activePageMaskAddr, PAGE_MASK_BYTES, MemoryTag.NATIVE_GROUP_BY_FUNCTION, memTracker);
            }
            for (int c = 0; c < columnCount; c++) {
                final long addr = mergedBitsAddrs.getQuick(c);
                if (addr != 0) {
                    final int cap = mergedBitsCaps.getQuick(c);
                    Unsafe.free(addr, (long) cap * Long.BYTES, MemoryTag.NATIVE_GROUP_BY_FUNCTION, memTracker);
                    mergedBitsAddrs.setQuick(c, 0L);
                    mergedBitsCaps.setQuick(c, 0);
                }
            }
            for (int i = 0, n = drivers.size(); i < n; i++) {
                drivers.getQuick(i).freeAll(memTracker);
            }
            activeTracker = null;
            analysis = null;
        }
    }
}
