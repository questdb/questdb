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

package io.questdb.griffin.batch.sort;

import io.questdb.griffin.batch.BatchCopier;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.scan.ScanAccess;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Package-local test hooks for white-box sort and merge verification without widening sort implementation visibility.
 */
public final class SortTestHooks {
    private SortTestHooks() {
    }

    /**
     * Verifies that {@link BatchMerge#next()} returns the input batch (full stretch) or a zero-copy slice (partial
     * stretch) when {@code stepStreams} yields a single contiguous stretch across {@code >= 2} live sources.
     */
    @TestOnly
    public static void verifyBatchMergeZeroCopy(SqlExecutionContext context) throws SqlException {
        final GenericRecordMetadata meta = new GenericRecordMetadata();
        meta.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
        meta.add(new TableColumnMetadata("v", ColumnType.INT));

        final class FixedBatchesSource implements BatchSource {
            private final ObjList<BatchView> views = new ObjList<>();
            private final long[][] batches;
            private int next;

            FixedBatchesSource(long[][] batches) {
                this.batches = batches;
                for (long[] ts : batches) {
                    views.add(new BatchView(2, Math.max(1, ts.length)));
                }
            }

            @Override
            public void beginOpen(BatchOpen open) {
                final MemoryTracker tracker = open.getExecutionContext().getMemoryTracker();
                for (int b = 0; b < batches.length; b++) {
                    final BatchView view = views.getQuick(b);
                    view.open(tracker);
                    final ColumnBuffer tsBuf = view.getBuffer(0, ColumnType.TIMESTAMP);
                    final ColumnBuffer vBuf = view.getBuffer(1, ColumnType.INT);
                    tsBuf.clear();
                    vBuf.clear();
                    for (long ts : batches[b]) {
                        tsBuf.appendLong(ts);
                        vBuf.appendFixedBits((int) ts);
                    }
                    tsBuf.publish(view.getColumn(0), null);
                    vBuf.publish(view.getColumn(1), null);
                    view.setRowCount(batches[b].length);
                }
                next = 0;
            }

            @Override
            public void close() {
                for (int i = 0, n = views.size(); i < n; i++) {
                    views.getQuick(i).close();
                }
            }

            BatchView getView(int index) {
                return views.getQuick(index);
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
            public @Nullable BatchView next() {
                return next < views.size() ? views.getQuick(next++) : null;
            }

            @Override
            public @Nullable Throwable release(@Nullable Throwable failure) {
                for (int i = 0, n = views.size(); i < n; i++) {
                    failure = views.getQuick(i).release(failure);
                }
                return failure;
            }
        }

        // Case 1: Full-batch zero-copy pass-through when 2 live sources have disjoint ranges.
        final FixedBatchesSource s0 = new FixedBatchesSource(new long[][]{{10, 20, 30}, {70, 80}});
        final FixedBatchesSource s1 = new FixedBatchesSource(new long[][]{{40, 50, 60}, {90, 100}});
        final ObjList<BatchSource> sources = new ObjList<>(2);
        sources.add(s0);
        sources.add(s1);
        try (BatchMerge merge = new BatchMerge(meta, sources, 0, true)) {
            BatchOpen.openInPlace(merge, context);
            final BatchView b0 = merge.next();
            if (b0 != s0.getView(0)) {
                throw new AssertionError("expected zero-copy return of source 0 batch 0");
            }
            final BatchView b1 = merge.next();
            if (b1 != s1.getView(0)) {
                throw new AssertionError("expected zero-copy return of source 1 batch 0");
            }
            final BatchView b2 = merge.next();
            if (b2 != s0.getView(1)) {
                throw new AssertionError("expected zero-copy return of source 0 batch 1");
            }
            final BatchView b3 = merge.next();
            if (b3 != s1.getView(1)) {
                throw new AssertionError("expected zero-copy return of source 1 batch 1");
            }
            if (merge.next() != null) {
                throw new AssertionError("expected end of stream");
            }
        }

        // Case 2: Partial single-stretch zero-copy slice (source 0 has [10, 20, 50], source 1 has [30, 40]).
        // Step 1 yields stretch [10, 20] from source 0 (partial), then [30, 40] from source 1 (full), then [50] (rest).
        final FixedBatchesSource p0 = new FixedBatchesSource(new long[][]{{10, 20, 50}});
        final FixedBatchesSource p1 = new FixedBatchesSource(new long[][]{{30, 40}, {60}});
        final ObjList<BatchSource> pSources = new ObjList<>(2);
        pSources.add(p0);
        pSources.add(p1);
        try (BatchMerge merge = new BatchMerge(meta, pSources, 0, true)) {
            BatchOpen.openInPlace(merge, context);
            final BatchView first = merge.next();
            // Step 1 merges up to bound=40 -> stretches are s0[0..2] and s1[0..2], so n == 2 (copied).
            if (first == null || first.getRowCount() != 4) {
                throw new AssertionError("expected 4 rows in first step, got " + (first == null ? -1 : first.getRowCount()));
            }
            // Step 2: s0 has remaining [50] (lo=2, hi=3), s1 has next batch [60] (lo=0, hi=1).
            // bound=50 -> single partial stretch s0[2..3] -> zero-copy slice pointing directly into p0's data buffer!
            final BatchView second = merge.next();
            if (second == null || second.getRowCount() != 1) {
                throw new AssertionError("expected 1-row partial slice in second step");
            }
            final long expectedAddr = p0.getView(0).getColumn(0).getDataAddress() + 2L * Long.BYTES;
            final long actualAddr = second.getColumn(0).getDataAddress() + (long) second.getColumn(0).getIdentityStart() * Long.BYTES;
            if (actualAddr != expectedAddr) {
                throw new AssertionError("expected zero-copy slice into source 0 buffer: expected=" + expectedAddr + ", actual=" + actualAddr);
            }
            if (Unsafe.getLong(actualAddr) != 50L) {
                throw new AssertionError("expected timestamp 50 in partial slice");
            }
            final BatchView third = merge.next();
            if (third != p1.getView(1)) {
                throw new AssertionError("expected zero-copy tail return of source 1 batch 1");
            }
            if (merge.next() != null) {
                throw new AssertionError("expected end of partial-slice merge");
            }
        }
    }

    /**
     * Verifies that {@link BatchLimit} handles empty batches under negative LIMIT (both non-lagging and lagging) and
     * tail-read batches arriving after {@code laterRowCount >= keepRowCount} without NPE in {@code hasPassedChunk()}.
     */
    @TestOnly
    public static void verifyBatchLimitEmptyBatchAndPassedTail(SqlExecutionContext context) throws SqlException {
        final GenericRecordMetadata meta = new GenericRecordMetadata();
        meta.add(new TableColumnMetadata("x", ColumnType.LONG));
        final SymbolTableSource noSymbols = new SymbolTableSource() {
            @Override
            public SymbolTable getSymbolTable(int columnIndex) {
                return null;
            }

            @Override
            public SymbolTable newSymbolTable(int columnIndex) {
                return null;
            }
        };

        // 1) Non-lagging negative LIMIT (-2) and lagging negative LIMIT (0, -2) receiving empty batches first & between.
        for (boolean lagging : new boolean[]{false, true}) {
            final LimitBounds bounds = lagging
                    ? new LimitBounds(LongConstant.newInstance(0), LongConstant.newInstance(-2), 0)
                    : new LimitBounds(LongConstant.newInstance(-2), null, 0);
            try (
                    BatchLimit limit = new BatchLimit(bounds, BatchCopier.forExecution(meta), 1, false);
                    BatchView emptyIn = new BatchView(1, 4);
                    BatchView dataIn = new BatchView(1, 4);
                    BatchView out = new BatchView(1, 4)
            ) {
                BatchOpen.openInPlace(limit, noSymbols, -1, context);
                emptyIn.open(context.getMemoryTracker());
                dataIn.open(context.getMemoryTracker());
                out.open(context.getMemoryTracker());
                emptyIn.setRowCount(0);

                // Empty batch before any rows arrive must not NPE in hasPassedChunk().
                if (limit.execute(emptyIn, out) != BatchOperator.Progress.NEED_INPUT || out.getRowCount() != 0) {
                    throw new AssertionError("expected NEED_INPUT with 0 rows on leading empty batch");
                }

                final ColumnBuffer buf = dataIn.getBuffer(0, ColumnType.LONG);
                buf.clear();
                buf.appendLong(10L);
                buf.appendLong(20L);
                buf.appendLong(30L);
                buf.publish(dataIn.getColumn(0), null);
                dataIn.setRowCount(3);

                final LongList collected = new LongList();
                BatchOperator.Progress progress = limit.execute(dataIn, out);
                collectLongs(out, collected);
                while (progress == BatchOperator.Progress.HAVE_MORE_OUTPUT) {
                    progress = limit.execute(dataIn, out);
                    collectLongs(out, collected);
                }

                // Trailing empty batch must also succeed without NPE.
                if (limit.execute(emptyIn, out) != BatchOperator.Progress.NEED_INPUT || out.getRowCount() != 0) {
                    throw new AssertionError("expected NEED_INPUT with 0 rows on trailing empty batch");
                }

                do {
                    progress = limit.finish(out);
                    collectLongs(out, collected);
                } while (progress == BatchOperator.Progress.HAVE_MORE_OUTPUT);

                if (lagging) {
                    // LIMIT 0, -2 drops last 2 of [10, 20, 30] -> [10]
                    if (collected.size() != 1 || collected.getQuick(0) != 10L) {
                        throw new AssertionError("lagging LIMIT mismatch: " + collected);
                    }
                } else {
                    // LIMIT -2 keeps last 2 of [10, 20, 30] -> [20, 30]
                    if (collected.size() != 2 || collected.getQuick(0) != 20L || collected.getQuick(1) != 30L) {
                        throw new AssertionError("non-lagging LIMIT mismatch: " + collected);
                    }
                }
            }
        }

        // 2) Tail-read BatchPipeline where morsel 0 already delivers >= keepRowCount rows, followed by another morsel.
        final class TailBatchSource implements BatchSource {
            private final BatchView view = new BatchView(1, 4);
            private final long[][] morselBatches = {{100L, 200L, 300L}, {10L, 20L}};
            private int batchIndex;
            private int deliveredOrd = -1;

            private final ScanAccess scanAccess = new ScanAccess() {
                @Override
                public long calculateSize() {
                    return -1;
                }

                @Override
                public boolean canCount() {
                    return false;
                }

                @Override
                public long countRows() {
                    return -1;
                }

                @Override
                public int deliveredOrdinal() {
                    return deliveredOrd;
                }

                @Override
                public void limitRows(long lo, long hi) {
                }

                @Override
                public boolean openTail(SqlExecutionContext ctx) {
                    return true;
                }

                @Override
                public void rewind() {
                }

                @Override
                public void stopAfter(int ordinal) {
                }
            };

            @Override
            public void beginOpen(BatchOpen open) {
                view.open(open.getExecutionContext().getMemoryTracker());
                batchIndex = 0;
                deliveredOrd = -1;
            }

            @Override
            public void close() {
                view.close();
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
            public @Nullable BatchView next() {
                if (batchIndex >= morselBatches.length) {
                    return null;
                }
                deliveredOrd = batchIndex;
                final long[] vals = morselBatches[batchIndex++];
                final ColumnBuffer buf = view.getBuffer(0, ColumnType.LONG);
                buf.clear();
                for (long v : vals) {
                    buf.appendLong(v);
                }
                buf.publish(view.getColumn(0), null);
                view.setRowCount(vals.length);
                return view;
            }

            @Override
            public @Nullable Throwable release(@Nullable Throwable failure) {
                return view.release(failure);
            }

            @Override
            public ScanAccess scanAccess() {
                return scanAccess;
            }
        }

        final LimitBounds tailBounds = new LimitBounds(LongConstant.newInstance(-2), null, 0);
        final ObjList<BatchOperator> ops = new ObjList<>(1);
        ops.add(new BatchLimit(tailBounds, BatchCopier.forExecution(meta), 1, false));
        try (BatchPipeline pipeline = new BatchPipeline(new TailBatchSource(), ops)) {
            BatchOpen.openInPlace(pipeline, context);
            final LongList got = new LongList();
            BatchView batch;
            while ((batch = pipeline.next()) != null) {
                collectLongs(batch, got);
            }
            if (got.size() != 2 || got.getQuick(0) != 200L || got.getQuick(1) != 300L) {
                throw new AssertionError("tail-read LIMIT mismatch: " + got);
            }
        }
    }

    private static void collectLongs(BatchView batch, LongList out) {
        final ColumnView col = batch.getColumn(0);
        final long base = col.getDataAddress();
        final int lo = col.getIdentityStart();
        for (int i = 0, n = batch.getRowCount(); i < n; i++) {
            out.add(Unsafe.getLong(base + (long) (lo + i) * Long.BYTES));
        }
    }

    @TestOnly
    public static void verifyBatchMergeReleaseCleanupFailure(SqlExecutionContext context) throws SqlException {
        final GenericRecordMetadata meta = new GenericRecordMetadata();
        meta.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
        meta.add(new TableColumnMetadata("v", ColumnType.INT));

        final RuntimeException cleanupBoom = new RuntimeException("simulated output cleanup boom");
        final AtomicBoolean ownerFreed = new AtomicBoolean();
        final BufferOwner throwingOwner = new BufferOwner() {
            @Override
            public long getCapacity() {
                return 0;
            }

            @Override
            public @Nullable Throwable free(@Nullable Throwable failure) {
                ownerFreed.set(true);
                throw cleanupBoom;
            }

            @Override
            public @Nullable MemoryTracker getMemoryTracker() {
                return null;
            }
        };

        final class SingleBatchSource implements BatchSource {
            private final BatchView view = new BatchView(2, 4);
            private final long[] timestamps;
            private final boolean attachThrowingOwner;
            private boolean sent;

            SingleBatchSource(long[] timestamps, boolean attachThrowingOwner) {
                this.timestamps = timestamps;
                this.attachThrowingOwner = attachThrowingOwner;
            }

            @Override
            public void beginOpen(BatchOpen open) {
                view.open(open.getExecutionContext().getMemoryTracker());
                final ColumnBuffer tsBuf = view.getBuffer(0, ColumnType.TIMESTAMP);
                final ColumnBuffer vBuf = view.getBuffer(1, ColumnType.INT);
                tsBuf.clear();
                vBuf.clear();
                for (long ts : timestamps) {
                    tsBuf.appendLong(ts);
                    vBuf.appendFixedBits((int) ts);
                }
                tsBuf.publish(view.getColumn(0), null);
                vBuf.publish(view.getColumn(1), null);
                if (attachThrowingOwner) {
                    throwingOwner.acquire();
                    view.getColumn(0).setDataOwner(throwingOwner);
                }
                view.setRowCount(timestamps.length);
                sent = false;
            }

            @Override
            public void close() {
                view.close();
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
            public @Nullable BatchView next() {
                if (sent) {
                    return null;
                }
                sent = true;
                return view;
            }

            @Override
            public @Nullable Throwable release(@Nullable Throwable failure) {
                return view.release(failure);
            }
        }

        final ObjList<BatchSource> sources = new ObjList<>(2);
        sources.add(new SingleBatchSource(new long[]{10, 30}, true));
        sources.add(new SingleBatchSource(new long[]{20, 40}, false));

        try (BatchMerge merge = new BatchMerge(meta, sources, 0, true)) {
            BatchOpen.openInPlace(merge, context);
            final BatchView merged = merge.next();
            if (merged == null || merged.getRowCount() != 3) {
                throw new AssertionError("expected 3 interleaved rows from first BatchMerge batch, got " + (merged == null ? -1 : merged.getRowCount()));
            }
            final RuntimeException primary = new RuntimeException("primary failure");
            final Throwable result = merge.release(primary);
            if (result != primary) {
                throw new AssertionError("expected primary failure to be returned unmasked");
            }
            if (!ownerFreed.get()) {
                try {
                    throwingOwner.release(null);
                } catch (RuntimeException expected) {
                    if (expected != cleanupBoom) {
                        throw expected;
                    }
                }
            }
        }

        final GenericRecordMetadata symMeta = new GenericRecordMetadata();
        symMeta.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
        symMeta.add(new TableColumnMetadata("s", ColumnType.SYMBOL, IndexType.NONE, 0, false, null));

        final AtomicBoolean symOwnerFreed = new AtomicBoolean();
        final RuntimeException symCleanupBoom = new RuntimeException("simulated output symbol pin cleanup boom");
        final BufferOwner throwingSymOwner = new BufferOwner() {
            @Override
            public long getCapacity() {
                return 0;
            }

            @Override
            public @Nullable Throwable free(@Nullable Throwable failure) {
                symOwnerFreed.set(true);
                throw symCleanupBoom;
            }

            @Override
            public @Nullable MemoryTracker getMemoryTracker() {
                return null;
            }
        };
        final SymbolTable dummySymbols = new SymbolTable() {
            @Override
            public CharSequence valueBOf(int key) {
                return key == 0 ? "x" : null;
            }

            @Override
            public CharSequence valueOf(int key) {
                return key == 0 ? "x" : null;
            }
        };

        final class SymBatchSource implements BatchSource {
            private final BatchView view = new BatchView(2, 4);
            private final long[] timestamps;
            private final boolean attachOwner;
            private boolean sent;

            SymBatchSource(long[] timestamps, boolean attachOwner) {
                this.timestamps = timestamps;
                this.attachOwner = attachOwner;
            }

            @Override
            public void beginOpen(BatchOpen open) {
                view.open(open.getExecutionContext().getMemoryTracker());
                final ColumnBuffer tsBuf = view.getBuffer(0, ColumnType.TIMESTAMP);
                final ColumnBuffer sBuf = view.getBuffer(1, ColumnType.SYMBOL);
                tsBuf.clear();
                sBuf.clear();
                for (long ts : timestamps) {
                    tsBuf.appendLong(ts);
                    sBuf.appendSymbolKey(0);
                }
                tsBuf.publish(view.getColumn(0), null);
                sBuf.publish(view.getColumn(1), dummySymbols);
                if (attachOwner) {
                    throwingSymOwner.acquire();
                    view.getColumn(1).setSymbolOwner(throwingSymOwner);
                }
                view.setRowCount(timestamps.length);
                sent = false;
            }

            @Override
            public void close() {
                view.close();
            }

            @Override
            public SymbolTable getSymbolTable(int columnIndex) {
                return columnIndex == 1 ? dummySymbols : null;
            }

            @Override
            public SymbolTable newSymbolTable(int columnIndex) {
                return getSymbolTable(columnIndex);
            }

            @Override
            public @Nullable BatchView next() {
                if (sent) {
                    return null;
                }
                sent = true;
                return view;
            }

            @Override
            public @Nullable Throwable release(@Nullable Throwable failure) {
                return view.release(failure);
            }
        }

        final ObjList<BatchSource> symSources = new ObjList<>(2);
        symSources.add(new SymBatchSource(new long[]{10, 30}, true));
        symSources.add(new SymBatchSource(new long[]{20, 40}, false));
        try (BatchMerge merge = new BatchMerge(symMeta, symSources, 0, true)) {
            BatchOpen.openInPlace(merge, context);
            final BatchView merged = merge.next();
            if (merged == null || merged.getRowCount() != 3) {
                throw new AssertionError("expected 3 interleaved symbol rows from first BatchMerge batch, got " + (merged == null ? -1 : merged.getRowCount()));
            }
            final ColumnView pinSource = new ColumnView();
            pinSource.copyFrom(merged.getColumn(1));
            pinSource.setSymbolOwner(throwingSymOwner);
            final ColumnBuffer outSymBuf = merged.getBuffer(1, ColumnType.SYMBOL);
            outSymBuf.clear();
            outSymBuf.appendColumn(pinSource, 0, 1, true);
            throwingSymOwner.release(null);
            final RuntimeException primary = new RuntimeException("primary merge failure");
            final Throwable result = merge.release(primary);
            if (result != primary) {
                throw new AssertionError("BatchMerge.release masked primary failure with cleanup failure");
            }
            if (!symOwnerFreed.get()) {
                throw new AssertionError("expected throwingSymOwner to be freed during output.release()");
            }
            boolean foundSuppressed = false;
            for (Throwable sup : primary.getSuppressed()) {
                if (sup == symCleanupBoom) {
                    foundSuppressed = true;
                    break;
                }
            }
            if (!foundSuppressed) {
                throw new AssertionError("expected cleanup failure to be suppressed on primary failure");
            }
        }
    }

    @TestOnly
    public static @Nullable String verifyMergeRangesNegativeMixedPrecision() {
        final long[] nsValues = {
                Long.MIN_VALUE + 1, -2_000_000L, -2_001L, -2_000L, -1_999L, -1_500L, -1_001L, -1_000L,
                -999L, -500L, -1L, 0L, 1L, 500L, 999L, 1_000L, 1_001L, 1_500L, 1_999L, 2_000L, 2_000_000L, Long.MAX_VALUE
        };
        final long[] usBorders = {-2_000L, -2L, -1L, 0L, 1L, 2L, 2_000L};
        final int usRangeCount = usBorders.length + 1;
        for (boolean isAsc : new boolean[]{true, false}) {
            for (long ns : nsValues) {
                final long outUs = MergeRanges.toOutputTime(ns, true, false);
                if (outUs != ns / 1_000L) {
                    return "narrowing toOutputTime mismatch for ns=" + ns + ": got " + outUs;
                }
                int nsRange = -1;
                int usRange = -1;
                for (int r = 0; r < usRangeCount; r++) {
                    final long nsFrom = isAsc
                            ? (r == 0 ? Long.MIN_VALUE : MergeRanges.beforeBorder(usBorders[r - 1], true, false))
                            : (r == usRangeCount - 1 ? Long.MIN_VALUE : MergeRanges.beforeBorder(usBorders[usRangeCount - 2 - r], true, false));
                    final long nsTo = isAsc
                            ? (r == usRangeCount - 1 ? Long.MAX_VALUE : MergeRanges.beforeBorder(usBorders[r], true, false))
                            : (r == 0 ? Long.MAX_VALUE : MergeRanges.beforeBorder(usBorders[usRangeCount - 1 - r], true, false));
                    if (ns > nsFrom && ns <= nsTo) {
                        if (nsRange >= 0) {
                            return "ns=" + ns + " landed in multiple ranges (" + nsRange + ", " + r + ") asc=" + isAsc;
                        }
                        nsRange = r;
                    }
                    final long usFrom = isAsc
                            ? (r == 0 ? Long.MIN_VALUE : MergeRanges.beforeBorder(usBorders[r - 1], false, false))
                            : (r == usRangeCount - 1 ? Long.MIN_VALUE : MergeRanges.beforeBorder(usBorders[usRangeCount - 2 - r], false, false));
                    final long usTo = isAsc
                            ? (r == usRangeCount - 1 ? Long.MAX_VALUE : MergeRanges.beforeBorder(usBorders[r], false, false))
                            : (r == 0 ? Long.MAX_VALUE : MergeRanges.beforeBorder(usBorders[usRangeCount - 1 - r], false, false));
                    if (outUs > usFrom && outUs <= usTo) {
                        if (usRange >= 0) {
                            return "us=" + outUs + " landed in multiple ranges (" + usRange + ", " + r + ") asc=" + isAsc;
                        }
                        usRange = r;
                    }
                }
                if (nsRange < 0 || nsRange != usRange) {
                    return "narrowing tie split for ns=" + ns + " (outUs=" + outUs + ") asc=" + isAsc
                            + ": nsRange=" + nsRange + ", usRange=" + usRange;
                }
            }
        }
        return null;
    }
}
