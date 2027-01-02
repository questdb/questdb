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

package io.questdb.test.griffin.batch;

import io.questdb.cairo.AbstractPartitionFrameCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.FullPartitionFrameCursorFactory;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.TableReaderSnapshot;
import io.questdb.cairo.read.IoPartition;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.PartitionFrameState;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.TableDescriptor;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchCopier;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.QueryBudget;
import io.questdb.griffin.batch.agg.AggTestHooks;
import io.questdb.griffin.batch.join.FrameReader;
import io.questdb.griffin.batch.join.FrameTable;
import io.questdb.griffin.batch.join.JoinTestHooks;
import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.griffin.batch.kernel.NativeRuntimeFilters;
import io.questdb.griffin.batch.plan.RuntimeFilterSpec;
import io.questdb.griffin.batch.scan.ReadPathPolicy;
import io.questdb.griffin.batch.scan.ScanAccess;
import io.questdb.griffin.batch.scan.ScanTestHooks;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.griffin.batch.sort.BatchMerge;
import io.questdb.griffin.batch.sort.SortTestHooks;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * White-box test verifiers for batch sort, aggregate, join, and scan operators.
 */
public final class BatchOperatorWhiteBoxVerifiers {
    private BatchOperatorWhiteBoxVerifiers() {
    }

    /**
     * Verifies that {@code BatchLimit} handles empty batches under negative LIMIT (both non-lagging and lagging) and
     * tail-read batches arriving after {@code laterRowCount >= keepRowCount} without NPE in {@code hasPassedChunk()}.
     */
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
        for (boolean isLagging : new boolean[]{false, true}) {
            final LimitBounds bounds = isLagging
                    ? new LimitBounds(LongConstant.newInstance(0), LongConstant.newInstance(-2), 0)
                    : new LimitBounds(LongConstant.newInstance(-2), null, 0);
            try (
                    BatchOperator limit = SortTestHooks.newBatchLimit(bounds, BatchCopier.forExecution(meta), 1, false);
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

                if (isLagging) {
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
            private final long[][] morselBatches = {{100L, 200L, 300L}, {10L, 20L}};
            private final BatchView view = new BatchView(1, 4);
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
        ops.add(SortTestHooks.newBatchLimit(tailBounds, BatchCopier.forExecution(meta), 1, false));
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

    /**
     * Verifies that when {@link BatchMerge#release} encounters a cleanup exception from {@code output.release()},
     * it folds the cleanup failure into the primary failure without masking it and unconditionally frees native streams.
     */
    public static void verifyBatchMergeReleaseCleanupFailure(SqlExecutionContext context) throws SqlException {
        final GenericRecordMetadata meta = new GenericRecordMetadata();
        meta.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
        meta.add(new TableColumnMetadata("v", ColumnType.INT));

        final RuntimeException cleanupBoom = new RuntimeException("simulated output cleanup boom");
        final AtomicBoolean isOwnerFreed = new AtomicBoolean();
        final BufferOwner throwingOwner = new BufferOwner() {
            @Override
            public @Nullable Throwable free(@Nullable Throwable failure) {
                isOwnerFreed.set(true);
                throw cleanupBoom;
            }

            @Override
            public long getCapacity() {
                return 0;
            }

            @Override
            public @Nullable MemoryTracker getMemoryTracker() {
                return null;
            }
        };

        final class SingleBatchSource implements BatchSource {
            private final boolean isAttachThrowingOwner;
            private final long[] timestamps;
            private final BatchView view = new BatchView(2, 4);
            private boolean isSent;

            SingleBatchSource(long[] timestamps, boolean isAttachThrowingOwner) {
                this.timestamps = timestamps;
                this.isAttachThrowingOwner = isAttachThrowingOwner;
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
                if (isAttachThrowingOwner) {
                    throwingOwner.acquire();
                    view.getColumn(0).setDataOwner(throwingOwner);
                }
                view.setRowCount(timestamps.length);
                isSent = false;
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
                if (isSent) {
                    return null;
                }
                isSent = true;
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
            if (!isOwnerFreed.get()) {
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

        final AtomicBoolean isSymOwnerFreed = new AtomicBoolean();
        final RuntimeException symCleanupBoom = new RuntimeException("simulated output symbol pin cleanup boom");
        final BufferOwner throwingSymOwner = new BufferOwner() {
            @Override
            public @Nullable Throwable free(@Nullable Throwable failure) {
                isSymOwnerFreed.set(true);
                throw symCleanupBoom;
            }

            @Override
            public long getCapacity() {
                return 0;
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
            private final boolean isAttachOwner;
            private final long[] timestamps;
            private final BatchView view = new BatchView(2, 4);
            private boolean isSent;

            SymBatchSource(long[] timestamps, boolean isAttachOwner) {
                this.timestamps = timestamps;
                this.isAttachOwner = isAttachOwner;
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
                if (isAttachOwner) {
                    throwingSymOwner.acquire();
                    view.getColumn(1).setSymbolOwner(throwingSymOwner);
                }
                view.setRowCount(timestamps.length);
                isSent = false;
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
                if (isSent) {
                    return null;
                }
                isSent = true;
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
            if (!isSymOwnerFreed.get()) {
                throw new AssertionError("expected throwingSymOwner to be freed during output.release()");
            }
            boolean isFoundSuppressed = false;
            for (Throwable sup : primary.getSuppressed()) {
                if (sup == symCleanupBoom) {
                    isFoundSuppressed = true;
                    break;
                }
            }
            if (!isFoundSuppressed) {
                throw new AssertionError("expected cleanup failure to be suppressed on primary failure");
            }
        }
    }

    /**
     * Verifies that {@link BatchMerge#next()} returns the input batch (full stretch) or a zero-copy slice (partial
     * stretch) when {@code stepStreams} yields a single contiguous stretch across {@code >= 2} live sources.
     */
    public static void verifyBatchMergeZeroCopy(SqlExecutionContext context) throws SqlException {
        final GenericRecordMetadata meta = new GenericRecordMetadata();
        meta.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
        meta.add(new TableColumnMetadata("v", ColumnType.INT));

        final class FixedBatchesSource implements BatchSource {
            private final long[][] batches;
            private final ObjList<BatchView> views = new ObjList<>();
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

            @Override
            public SymbolTable getSymbolTable(int columnIndex) {
                return null;
            }

            BatchView getView(int index) {
                return views.getQuick(index);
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
        final FixedBatchesSource p0 = new FixedBatchesSource(new long[][]{{10, 20, 50}});
        final FixedBatchesSource p1 = new FixedBatchesSource(new long[][]{{30, 40}, {60}});
        final ObjList<BatchSource> pSources = new ObjList<>(2);
        pSources.add(p0);
        pSources.add(p1);
        try (BatchMerge merge = new BatchMerge(meta, pSources, 0, true)) {
            BatchOpen.openInPlace(merge, context);
            final BatchView first = merge.next();
            if (first == null || first.getRowCount() != 4) {
                throw new AssertionError("expected 4 rows in first step, got " + (first == null ? -1 : first.getRowCount()));
            }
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
     * Verifies that {@code BatchRounds.execute} stops early on any {@code end != Integer.MAX_VALUE}
     * (including non-zero row tokens past {@code 2^32}), and {@code BatchRounds.finish} opens parts lazily
     * instead of calling {@code reader.begin(part + 1)} before returning the current batch.
     */
    public static void verifyBatchRoundsEarlyEndAndLazyPart(SqlExecutionContext context) throws Exception {
        final GenericRecordMetadata meta = new GenericRecordMetadata();
        meta.add(new TableColumnMetadata("x", ColumnType.LONG));
        final AtomicInteger begunParts = new AtomicInteger();
        final AtomicInteger lastBegunPart = new AtomicInteger(-1);
        final BatchOperator rounds = AggTestHooks.newStubBatchRounds(meta, 2, 42, part -> {
            begunParts.incrementAndGet();
            lastBegunPart.set(part);
        });
        final BatchView in = BatchView.ofBatches(1);
        final BatchView out = BatchView.ofBatches(1);
        try {
            try (BatchOpen open = new BatchOpen(context)) {
                rounds.beginOpen(new SymbolTableSource() {
                    @Override
                    public SymbolTable getSymbolTable(int columnIndex) {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public SymbolTable newSymbolTable(int columnIndex) {
                        throw new UnsupportedOperationException();
                    }
                }, -1, open);
                open.finish();
            }
            in.setRowCount(10);
            final BatchOperator.Progress exec = rounds.execute(in, out);
            if (exec != BatchOperator.Progress.INPUT_DONE) {
                throw new AssertionError("expected INPUT_DONE for non-zero end != Integer.MAX_VALUE, got " + exec);
            }
            final BatchOperator.Progress p0 = rounds.finish(out);
            if (p0 != BatchOperator.Progress.HAVE_MORE_OUTPUT || out.getRowCount() != 1) {
                throw new AssertionError("expected HAVE_MORE_OUTPUT on part 0, got " + p0);
            }
            if (begunParts.get() != 1 || lastBegunPart.get() != 0) {
                throw new AssertionError("reader.begin(1) called eagerly before returning part 0 batch [begun="
                        + begunParts.get() + ", last=" + lastBegunPart.get() + ']');
            }
            final BatchOperator.Progress p1 = rounds.finish(out);
            if (p1 != BatchOperator.Progress.FINISHED || begunParts.get() != 2 || lastBegunPart.get() != 1) {
                throw new AssertionError("expected lazy open of part 1 [progress=" + p1 + ", begun=" + begunParts.get() + ']');
            }
            CairoException.rethrowCleanupFailure(rounds.release(null));
        } finally {
            out.close();
            in.close();
            rounds.close();
        }
    }

    /**
     * White-box regression check for recycled {@code DeltaBaseReader.NativeWindowOwner} OOM and early-abort cleanup.
     */
    public static void verifyDeltaBaseReaderRecycledNativeWindowOwnerOomCleanup(
            SqlExecutionContext context,
            TableReader tableReader,
            TableDescriptor tableDescriptor,
            MemoryTracker tightTracker
    ) throws SqlException {
        final CairoConfiguration configuration = context.getCairoEngine().getConfiguration();
        final TableReaderMetadata tableMeta = tableReader.getMetadata();
        final GenericRecordMetadata scanMeta = new GenericRecordMetadata();
        final IntList colIndexes = new IntList();
        for (int i = 0, n = tableMeta.getColumnCount(); i < n; i++) {
            scanMeta.add(new TableColumnMetadata(
                    tableMeta.getColumnName(i),
                    tableMeta.getColumnType(i),
                    tableMeta.getIndexType(i),
                    tableMeta.getIndexValueBlockCapacity(i),
                    tableMeta.isSymbolTableStatic(i),
                    null
            ));
            colIndexes.add(i);
        }
        final ReadPathPolicy.ReadPath path = ScanTestHooks.newDefaultReadPath(configuration, null, null);
        final FullPartitionFrameCursorFactory frames = new FullPartitionFrameCursorFactory(
                tableReader.getTableToken(),
                tableReader.getMetadataVersion(),
                tableDescriptor,
                PartitionFrameCursorFactory.ORDER_ASC,
                null,
                false
        );
        final AbstractPartitionFrameCursorFactory.Snapshot snapshot = new AbstractPartitionFrameCursorFactory.Snapshot();
        try (ScanTestHooks.DeltaScanHarness harness = ScanTestHooks.newDeltaScanHarness(path, configuration, scanMeta, frames, colIndexes, 64);
             DirectIntList allCols = new DirectIntList(16, MemoryTag.NATIVE_DEFAULT);
             DirectIntList topZeroCol = new DirectIntList(4, MemoryTag.NATIVE_DEFAULT);
             DirectIntList sparseSurvivors = new DirectIntList(32, MemoryTag.NATIVE_DEFAULT);
             DirectLongList survivorLongs = new DirectLongList(32, MemoryTag.NATIVE_DEFAULT)) {
            frames.setSnapshot(snapshot);
            for (int i = 0, n = tableMeta.getColumnCount(); i < n; i++) {
                allCols.add(tableMeta.getOriginalWriterIndex(i));
                allCols.add(tableMeta.getColumnType(i));
            }
            topZeroCol.add(tableMeta.getOriginalWriterIndex(0));
            topZeroCol.add(tableMeta.getColumnType(0));
            for (int r = 0; r < 16; r++) {
                sparseSurvivors.add(r * 2);
            }
            harness.openScan(context);
            IoPartition part = null;
            try {
                try (BatchOpen open = new BatchOpen(context)) {
                    harness.beginOpenSource(open);
                }
                part = harness.acquirePartition(0, context);

                // 1) Warm & recycle NativeWindowOwners from a multi-top contiguous read (2 distinct effectiveLo).
                harness.startBaseFull(scanMeta, part, 0, 0L, 200L, allCols, 200);
                while (!harness.advanceBase()) {
                    harness.awaitBaseWait(context);
                }
                final Throwable warmResetErr = harness.resetBaseForPool(null);
                if (warmResetErr != null) {
                    throw new AssertionError("warm resetForPool failed", warmResetErr);
                }

                // 2) Selected mode OOM on recycled NativeWindowOwner during winOwner.rows.ensureCapacity().
                boolean isOomThrown = false;
                try {
                    harness.startBasePhase2(scanMeta, part, 0, 0L, 40L, topZeroCol, 40, sparseSurvivors, survivorLongs, tightTracker);
                } catch (CairoException e) {
                    if (!e.isOutOfMemory()) {
                        throw e;
                    }
                    isOomThrown = true;
                }
                if (!isOomThrown) {
                    throw new AssertionError("expected OutOfMemory in selected-mode rows.ensureCapacity");
                }
                final Throwable oomResetErr = harness.resetBaseForPool(null);
                if (oomResetErr != null) {
                    throw new AssertionError("CRITICAL-1 regression: resetForPool failed after selected-mode OOM", oomResetErr);
                }
                if (tightTracker.getUsed() != 0L) {
                    throw new AssertionError("tightTracker leaked bytes after selected-mode OOM: " + tightTracker.getUsed());
                }

                // 3) Contiguous recycled NativeWindowOwner letGo() before window.read() settles cleanly.
                final Throwable earlyLetGoErr = harness.takeAndLetGoRecycledOwner(tightTracker);
                if (earlyLetGoErr != null) {
                    throw new AssertionError("CRITICAL-1 regression: early letGo failed on recycled owner", earlyLetGoErr);
                }
                if (tightTracker.getUsed() != 0L) {
                    throw new AssertionError("tightTracker leaked bytes after early letGo: " + tightTracker.getUsed());
                }
            } finally {
                if (part != null) {
                    part.release();
                }
            }
        } finally {
            snapshot.close();
        }
    }

    /**
     * White-box regression check for deferred cross-thread release of a pinned delta {@link BatchView} owner after
     * {@code finishFrame()}, {@code release()}, and {@code close()} on the scan thread.
     */
    public static void verifyDeltaMorselSourceDeferredCrossThreadRelease(
            SqlExecutionContext context,
            TableReader tableReader,
            TableDescriptor tableDescriptor,
            @Nullable Throwable primaryFailure
    ) throws Exception {
        final CairoConfiguration configuration = context.getCairoEngine().getConfiguration();
        final TableReaderMetadata tableMeta = tableReader.getMetadata();
        final GenericRecordMetadata scanMeta = new GenericRecordMetadata();
        final IntList colIndexes = new IntList();
        for (int i = 0, n = tableMeta.getColumnCount(); i < n; i++) {
            scanMeta.add(new TableColumnMetadata(
                    tableMeta.getColumnName(i),
                    tableMeta.getColumnType(i),
                    tableMeta.getIndexType(i),
                    tableMeta.getIndexValueBlockCapacity(i),
                    tableMeta.isSymbolTableStatic(i),
                    null
            ));
            colIndexes.add(i);
        }
        final ReadPathPolicy.ReadPath path = ScanTestHooks.newDefaultReadPath(configuration, null, null);
        final FullPartitionFrameCursorFactory frames = new FullPartitionFrameCursorFactory(
                tableReader.getTableToken(),
                tableReader.getMetadataVersion(),
                tableDescriptor,
                PartitionFrameCursorFactory.ORDER_ASC,
                null,
                false
        );
        final AbstractPartitionFrameCursorFactory.Snapshot snapshot = new AbstractPartitionFrameCursorFactory.Snapshot();
        try (ScanTestHooks.DeltaScanHarness harness = ScanTestHooks.newDeltaScanHarness(path, configuration, scanMeta, frames, colIndexes, 64)) {
            frames.setSnapshot(snapshot);
            harness.openScan(context);
            BufferOwner retainedOwner = null;
            IoPartition claimedPart = null;
            try {
                try (BatchOpen open = new BatchOpen(context)) {
                    harness.beginOpenSource(open);
                }
                claimedPart = harness.acquirePartition(0, context);
                final long deltaState = claimedPart.getDeltaState();
                if (deltaState == 0 || PartitionFrameState.getWindowCount(deltaState) == 0) {
                    throw new AssertionError("expected active delta state with at least one window");
                }
                final IoPartition toClaim = claimedPart;
                claimedPart = null;
                harness.claim(toClaim, deltaState, 0, 0L, Long.MIN_VALUE, Long.MAX_VALUE);
                final BatchView batch = harness.nextBatch();
                if (batch == null || batch.getRowCount() == 0) {
                    throw new AssertionError("expected non-empty materialized delta batch");
                }
                retainedOwner = batch.getColumn(0).getDataOwner();
                if (retainedOwner == null) {
                    throw new AssertionError("expected non-null SubframeLease owner on delta batch");
                }
                retainedOwner.retain();
                harness.finishFrame();
                harness.closeSourceAndReleaseScan();

                // Release retained SubframeLease -> WindowPin on a background thread AFTER source.close().
                final BufferOwner deferred = retainedOwner;
                retainedOwner = null;
                final CountDownLatch started = new CountDownLatch(1);
                final CountDownLatch done = new CountDownLatch(1);
                final AtomicReference<Throwable> threadErr = new AtomicReference<>();
                final Thread releaserThread = new Thread(() -> {
                    started.countDown();
                    try {
                        final Throwable returned = deferred.release(primaryFailure);
                        if (primaryFailure == null) {
                            CairoException.rethrowCleanupFailure(returned);
                        } else {
                            if (returned != primaryFailure) {
                                throw new AssertionError(
                                        "expected deferred.release(primaryFailure) to return primaryFailure unchanged, got: " + returned,
                                        returned
                                );
                            }
                            if (primaryFailure.getSuppressed().length != 0) {
                                throw new AssertionError(
                                        "expected zero suppressed cleanup failures, got " + primaryFailure.getSuppressed().length
                                );
                            }
                        }
                    } catch (Throwable th) {
                        threadErr.set(th);
                    } finally {
                        MemoryTracker.detachResourceMemoryCurrentThread();
                        done.countDown();
                    }
                }, "s1-deferred-release-test");
                releaserThread.start();
                if (!started.await(10, TimeUnit.SECONDS) || !done.await(30, TimeUnit.SECONDS)) {
                    throw new AssertionError("deferred release thread timed out");
                }
                releaserThread.join(10_000);
                if (threadErr.get() != null) {
                    throw new AssertionError("deferred cross-thread release failed", threadErr.get());
                }
            } finally {
                if (retainedOwner != null) {
                    CairoException.rethrowCleanupFailure(retainedOwner.release(null));
                }
                if (claimedPart != null) {
                    claimedPart.release();
                }
            }
        } finally {
            snapshot.close();
        }
    }

    /**
     * Verifies that {@link FrameTable} refcounts attached {@link FrameReader}s so closing the table directly or
     * closing readers out of order or twice does not UAF/NPE sibling readers, and partial reader init failure rolls back
     * both when it is the sole reader and when a sibling reader is already attached.
     */
    public static void verifyFrameTableRefCountAndFaults(
            CairoConfiguration configuration,
            SqlCompiler compiler,
            String sql,
            SqlExecutionContext context
    ) throws SqlException {
        // Scenario 1: FrameTable with 2 readers, close FrameTable directly, double-close reader 1, reader 2 still opens/reads.
        try (RecordCursorFactory tableFactory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final TableScan scan = BatchTestHooks.extractTableScan(tableFactory);
            final FrameTable table = JoinTestHooks.newAllColumnsFrameTable(scan);
            final FrameReader r1 = JoinTestHooks.newFrameReader(configuration, table, false);
            final FrameReader r2 = JoinTestHooks.newFrameReader(configuration, table, false);
            table.close();
            if (JoinTestHooks.frameTableSpec(table) == 0) {
                throw new AssertionError("FrameTable freed native spec while 2 readers were live");
            }
            try (BatchOpen open = new BatchOpen(context)) {
                r1.open(open);
                r2.open(open);
                open.finish();
            }
            if (table.getRowCount() <= 0) {
                throw new AssertionError("expected positive row count from open FrameTable");
            }
            CairoException.rethrowCleanupFailure(r1.release(null));
            r1.close();
            r1.close();
            if (JoinTestHooks.frameTableSpec(table) == 0) {
                throw new AssertionError("FrameTable freed native spec after double-closing r1 while r2 was live");
            }
            if (table.getRowCount() <= 0) {
                throw new AssertionError("r2 lost access to FrameTable after r1 double-close");
            }
            CairoException.rethrowCleanupFailure(r2.release(null));
            r2.close();
            if (JoinTestHooks.frameTableSpec(table) != 0) {
                throw new AssertionError("FrameTable leaked native spec after last reader closed");
            }
        }

        // Scenario 2: FrameTable with 0 readers closed directly twice frees cleanly and is idempotent.
        try (RecordCursorFactory tableFactory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final TableScan scan = BatchTestHooks.extractTableScan(tableFactory);
            final FrameTable standalone = JoinTestHooks.newAllColumnsFrameTable(scan);
            if (JoinTestHooks.frameTableSpec(standalone) == 0) {
                throw new AssertionError("expected non-zero spec on standalone FrameTable");
            }
            standalone.close();
            standalone.close();
            if (JoinTestHooks.frameTableSpec(standalone) != 0) {
                throw new AssertionError("standalone FrameTable leaked native spec");
            }
        }

        // Scenario 3: Partial FrameReader construction failure rolls back retainReader() without leaking FrameTable.
        try (RecordCursorFactory tableFactory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final TableScan scan = BatchTestHooks.extractTableScan(tableFactory);
            final FrameTable failing = JoinTestHooks.newAllColumnsFrameTable(scan);
            boolean isFailed = false;
            try {
                JoinTestHooks.newFrameReader(configuration, failing, true);
            } catch (NullPointerException expected) {
                isFailed = true;
            }
            if (!isFailed) {
                throw new AssertionError("expected FrameReader construction to fail without a predicate");
            }
            if (JoinTestHooks.frameTableSpec(failing) != 0) {
                throw new AssertionError("FrameTable leaked native spec after partial FrameReader construction failure");
            }
        }

        // Scenario 4: Sibling-present constructor rollback (readerCount: 1 -> 2 -> 1); sibling reader stays live & usable.
        try (RecordCursorFactory tableFactory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final TableScan scan = BatchTestHooks.extractTableScan(tableFactory);
            final FrameTable table = JoinTestHooks.newAllColumnsFrameTable(scan);
            final FrameReader sibling = JoinTestHooks.newFrameReader(configuration, table, false);
            boolean isFailed = false;
            try {
                JoinTestHooks.newFrameReader(configuration, table, true);
            } catch (NullPointerException expected) {
                isFailed = true;
            }
            if (!isFailed) {
                throw new AssertionError("expected second FrameReader construction to fail without a predicate");
            }
            if (JoinTestHooks.frameTableSpec(table) == 0) {
                throw new AssertionError("FrameTable freed native spec after sibling-present constructor rollback");
            }
            try (BatchOpen open = new BatchOpen(context)) {
                sibling.open(open);
                open.finish();
            }
            if (table.getRowCount() <= 0) {
                throw new AssertionError("sibling reader lost access to FrameTable after second reader constructor rollback");
            }
            CairoException.rethrowCleanupFailure(sibling.release(null));
            sibling.close();
            if (JoinTestHooks.frameTableSpec(table) != 0) {
                throw new AssertionError("FrameTable leaked native spec after sibling closed");
            }
        }
    }

    /**
     * Verifies that {@code IoMorselSource.emitFilterRows} clears every unread column
     * to {@link ColumnView#LAYOUT_ABSENT} with null owners so stale views cannot survive across reused batches.
     */
    public static void verifyIoMorselSourceEmitFilterRowsClearsUnreadColumn(
            SqlExecutionContext context,
            TableReader tableReader,
            TableDescriptor tableDescriptor,
            BufferOwner staleOwner
    ) throws SqlException {
        final CairoConfiguration configuration = context.getCairoEngine().getConfiguration();
        final TableReaderMetadata tableMeta = tableReader.getMetadata();
        final GenericRecordMetadata scanMeta = new GenericRecordMetadata();
        final IntList colIndexes = new IntList();
        for (int i = 0, n = tableMeta.getColumnCount(); i < n; i++) {
            scanMeta.add(new TableColumnMetadata(
                    tableMeta.getColumnName(i),
                    tableMeta.getColumnType(i),
                    tableMeta.getIndexType(i),
                    tableMeta.getIndexValueBlockCapacity(i),
                    tableMeta.isSymbolTableStatic(i),
                    null
            ));
            colIndexes.add(i);
        }
        final IntHashSet filterCols = new IntHashSet();
        filterCols.add(0);
        final ReadPathPolicy.ReadPath path = ScanTestHooks.newDefaultReadPath(configuration, scanMeta, filterCols);
        final FullPartitionFrameCursorFactory frames = new FullPartitionFrameCursorFactory(
                tableReader.getTableToken(),
                tableReader.getMetadataVersion(),
                tableDescriptor,
                PartitionFrameCursorFactory.ORDER_ASC,
                null,
                false
        );
        final AbstractPartitionFrameCursorFactory.Snapshot snapshot = new AbstractPartitionFrameCursorFactory.Snapshot();
        try (ScanTestHooks.IoScanHarness harness = ScanTestHooks.newIoScanHarness(path, configuration, scanMeta, frames, colIndexes, filterCols);
             BatchView output = new BatchView(scanMeta.getColumnCount(), 64);
             DirectIntList sel = new DirectIntList(4, MemoryTag.NATIVE_DEFAULT)) {
            frames.setSnapshot(snapshot);
            final IntHashSet earlyCols = new IntHashSet();
            earlyCols.add(0);
            earlyCols.add(1);
            harness.retainRows(earlyCols);
            harness.prepareReader(configuration, 64);
            harness.openScan(context);
            try (BatchOpen open = new BatchOpen(context)) {
                harness.beginOpenReader(open);
            }
            harness.setWindowByteLimit(1 << 20);
            harness.openLateFilter(context.getMemoryTracker());
            if (!harness.claimNext(0, 64)) {
                throw new AssertionError("expected at least one morsel");
            }
            final BatchView input = harness.nextBatch();
            if (input == null || input.getRowCount() == 0) {
                throw new AssertionError("expected non-empty filter batch");
            }
            sel.add(0);
            if (!harness.collectLateFilter(input, sel, false) || !harness.hasLateFilterOutput()) {
                throw new AssertionError("expected late filter to collect and prepare payload output");
            }
            // Pre-populate column 2 with stale non-unread layout and stale owners simulating prior partition.
            output.open(context.getMemoryTracker());
            final ColumnView unreadView = output.getColumn(2);
            unreadView.of(ColumnView.layoutOf(ColumnType.LONG, false), 4096, 8, 0, 0, null);
            unreadView.setDataOwner(staleOwner);
            unreadView.setSymbolOwner(staleOwner);
            harness.emitLateFilter(output);
            if (output.getRowCount() != 1) {
                throw new AssertionError("expected 1 emitted row, got " + output.getRowCount());
            }
            if (unreadView.getLayout() != ColumnView.LAYOUT_UNREAD
                    || unreadView.getDataAddress() != 0
                    || unreadView.getDataOwner() != null
                    || unreadView.getSymbolOwner() != null
                    || !unreadView.isConstant()) {
                throw new AssertionError("emitFilterRows left stale unread ColumnView state: layout="
                        + unreadView.getLayout() + ", dataAddress=" + unreadView.getDataAddress()
                        + ", dataOwner=" + unreadView.getDataOwner()
                        + ", symbolOwner=" + unreadView.getSymbolOwner()
                        + ", isConstant=" + unreadView.isConstant());
            }
            CairoException.rethrowCleanupFailure(output.release(null));
            harness.finishFrame();
        } finally {
            snapshot.close();
        }
    }

    /**
     * Verifies two {@code IoMorselSource} late-read invariants:
     * 1) Empty {@code payloadColumns} with an unmeasured var-size filter column reads in one phase ({@code lateWindows == 0}).
     * 2) {@code setWindowByteLimit(1)} clamps cleanly to {@code 2} so {@code windowByteLimit == 1 > 0}.
     */
    public static void verifyIoMorselSourceEmptyPayloadAndWindowByteLimitOne(
            SqlExecutionContext context,
            TableReader tableReader,
            TableDescriptor tableDescriptor
    ) throws SqlException {
        final CairoConfiguration configuration = context.getCairoEngine().getConfiguration();
        final TableReaderMetadata tableMeta = tableReader.getMetadata();
        final GenericRecordMetadata scanMeta = new GenericRecordMetadata();
        final IntList colIndexes = new IntList();
        for (int i = 0; i < 2; i++) {
            scanMeta.add(new TableColumnMetadata(
                    tableMeta.getColumnName(i),
                    tableMeta.getColumnType(i),
                    tableMeta.getIndexType(i),
                    tableMeta.getIndexValueBlockCapacity(i),
                    tableMeta.isSymbolTableStatic(i),
                    null
            ));
            colIndexes.add(i);
        }
        final IntHashSet filterCols = new IntHashSet();
        filterCols.add(0);
        final ReadPathPolicy.ReadPath path = ScanTestHooks.newDefaultReadPath(configuration, scanMeta, filterCols);
        final FullPartitionFrameCursorFactory frames = new FullPartitionFrameCursorFactory(
                tableReader.getTableToken(),
                tableReader.getMetadataVersion(),
                tableDescriptor,
                PartitionFrameCursorFactory.ORDER_ASC,
                null,
                false
        );
        final AbstractPartitionFrameCursorFactory.Snapshot snapshot = new AbstractPartitionFrameCursorFactory.Snapshot();
        final PlanAnalysis metrics = PlanAnalysis.forMetrics();
        final PlanAnalysis prevMetrics = BatchTestHooks.setMetrics(metrics);
        try (ScanTestHooks.IoScanHarness harness = ScanTestHooks.newIoScanHarness(path, configuration, scanMeta, frames, colIndexes, filterCols)) {
            frames.setSnapshot(snapshot);
            final IntHashSet earlyCols = new IntHashSet();
            earlyCols.add(0);
            harness.retainRows(earlyCols);
            harness.prepareReader(configuration, 32);
            harness.openScan(context);
            try (BatchOpen open = new BatchOpen(context)) {
                harness.beginOpenReader(open);
            }
            harness.setWindowByteLimit(1);
            harness.openLateFilter(context.getMemoryTracker());
            if (!harness.claimNext(0, 32)) {
                throw new AssertionError("expected at least one morsel");
            }
            final BatchView b = harness.nextBatch();
            if (b == null || b.getRowCount() == 0) {
                throw new AssertionError("expected non-empty batch");
            }
            final long winLimit = harness.windowByteLimit(b.getColumn(0).getDataOwner());
            if (winLimit != 1L) {
                throw new AssertionError("expected clamped window byte limit 1, got " + winLimit);
            }
            harness.finishFrame();
            final long lateWindows = metrics.getMetric(PlanAnalysis.Metric.LATE_WINDOWS);
            if (lateWindows != 0) {
                throw new AssertionError("expected 0 late windows when payloadColumns is empty, got " + lateWindows);
            }
        } finally {
            BatchTestHooks.setMetrics(prevMetrics);
            snapshot.close();
        }
    }

    /**
     * Verifies that {@code IoMorselSource.setWindowByteLimit(0)} (unbounded) works identically under {@code -ea} and
     * {@code -da} through Phase-2 {@code startPayload()}.
     */
    public static void verifyIoMorselSourceUnboundedWindowLimitThroughPhaseTwoPayload(
            SqlExecutionContext context,
            TableReader tableReader,
            TableDescriptor tableDescriptor
    ) throws SqlException {
        final CairoConfiguration configuration = context.getCairoEngine().getConfiguration();
        final TableReaderMetadata tableMeta = tableReader.getMetadata();
        final GenericRecordMetadata scanMeta = new GenericRecordMetadata();
        final IntList colIndexes = new IntList();
        for (int i = 0; i < 2; i++) {
            scanMeta.add(new TableColumnMetadata(
                    tableMeta.getColumnName(i),
                    tableMeta.getColumnType(i),
                    tableMeta.getIndexType(i),
                    tableMeta.getIndexValueBlockCapacity(i),
                    tableMeta.isSymbolTableStatic(i),
                    null
            ));
            colIndexes.add(i);
        }
        final IntHashSet filterCols = new IntHashSet();
        filterCols.add(0);
        final ReadPathPolicy.ReadPath path = ScanTestHooks.newDefaultReadPath(configuration, scanMeta, filterCols);
        final FullPartitionFrameCursorFactory frames = new FullPartitionFrameCursorFactory(
                tableReader.getTableToken(),
                tableReader.getMetadataVersion(),
                tableDescriptor,
                PartitionFrameCursorFactory.ORDER_ASC,
                null,
                false
        );
        final AbstractPartitionFrameCursorFactory.Snapshot snapshot = new AbstractPartitionFrameCursorFactory.Snapshot();
        final PlanAnalysis metrics = PlanAnalysis.forMetrics();
        final PlanAnalysis prevMetrics = BatchTestHooks.setMetrics(metrics);
        try (ScanTestHooks.IoScanHarness harness = ScanTestHooks.newIoScanHarness(path, configuration, scanMeta, frames, colIndexes, filterCols);
             BatchView output = new BatchView(scanMeta.getColumnCount(), 64);
             DirectIntList sel = new DirectIntList(4, MemoryTag.NATIVE_DEFAULT)) {
            frames.setSnapshot(snapshot);
            harness.prepareReader(configuration, 64);
            harness.openScan(context);
            try (BatchOpen open = new BatchOpen(context)) {
                harness.beginOpenReader(open);
            }
            harness.setWindowByteLimit(0);
            harness.openLateFilter(context.getMemoryTracker());
            if (!harness.claimNext(0, 64)) {
                throw new AssertionError("expected at least one morsel");
            }
            final BatchView input = harness.nextBatch();
            if (input == null || input.getRowCount() < 10) {
                throw new AssertionError("expected filter batch with at least 10 rows");
            }
            final long winLimit = harness.windowByteLimit(input.getColumn(0).getDataOwner());
            if (winLimit != 0L) {
                throw new AssertionError("expected unbounded window byte limit 0, got " + winLimit);
            }
            sel.add(0);
            sel.add(3);
            sel.add(7);
            if (!harness.collectLateFilter(input, sel, false) || !harness.hasLateFilterOutput()) {
                throw new AssertionError("expected late filter to collect and schedule Phase-2 payload");
            }
            output.open(context.getMemoryTracker());
            harness.emitLateFilter(output);
            if (output.getRowCount() != 3) {
                throw new AssertionError("expected 3 emitted payload rows, got " + output.getRowCount());
            }
            if (output.getColumn(1).getLayout() == ColumnView.LAYOUT_ABSENT) {
                throw new AssertionError("expected Phase-2 payload column to be materialized");
            }
            CairoException.rethrowCleanupFailure(output.release(null));
            harness.finishFrame();
            final long lateWindows = metrics.getMetric(PlanAnalysis.Metric.LATE_WINDOWS);
            final long payloadWindows = metrics.getMetric(PlanAnalysis.Metric.PAYLOAD_WINDOWS);
            if (lateWindows == 0 || payloadWindows == 0) {
                throw new AssertionError("expected Phase-2 payload window under unbounded limit 0 [late="
                        + lateWindows + ", payload=" + payloadWindows + ']');
            }
        } finally {
            BatchTestHooks.setMetrics(prevMetrics);
            snapshot.close();
        }
    }

    /**
     * Verifies {@code MergeRanges.beforeBorder} and {@code MergeRanges.toOutputTime} across negative pre-1970, zero,
     * and positive mixed {@code TIMESTAMP} / {@code TIMESTAMP_NS} boundaries in both ASC and DESC range layouts.
     */
    public static @Nullable String verifyMergeRangesNegativeMixedPrecision() {
        final long[] nsValues = {
                Long.MIN_VALUE + 1, -2_000_000L, -2_001L, -2_000L, -1_999L, -1_500L, -1_001L, -1_000L,
                -999L, -500L, -1L, 0L, 1L, 500L, 999L, 1_000L, 1_001L, 1_500L, 1_999L, 2_000L, 2_000_000L, Long.MAX_VALUE
        };
        final long[] usBorders = {-2_000L, -2L, -1L, 0L, 1L, 2L, 2_000L};
        final int usRangeCount = usBorders.length + 1;
        for (boolean isAsc : new boolean[]{true, false}) {
            for (long ns : nsValues) {
                final long outUs = SortTestHooks.mergeRangesToOutputTime(ns, true, false);
                if (outUs != ns / 1_000L) {
                    return "narrowing toOutputTime mismatch for ns=" + ns + ": got " + outUs;
                }
                int nsRange = -1;
                int usRange = -1;
                for (int r = 0; r < usRangeCount; r++) {
                    final long nsFrom = isAsc
                            ? (r == 0 ? Long.MIN_VALUE : SortTestHooks.mergeRangesBeforeBorder(usBorders[r - 1], true, false))
                            : (r == usRangeCount - 1 ? Long.MIN_VALUE : SortTestHooks.mergeRangesBeforeBorder(usBorders[usRangeCount - 2 - r], true, false));
                    final long nsTo = isAsc
                            ? (r == usRangeCount - 1 ? Long.MAX_VALUE : SortTestHooks.mergeRangesBeforeBorder(usBorders[r], true, false))
                            : (r == 0 ? Long.MAX_VALUE : SortTestHooks.mergeRangesBeforeBorder(usBorders[usRangeCount - 1 - r], true, false));
                    if (ns > nsFrom && ns <= nsTo) {
                        if (nsRange >= 0) {
                            return "ns=" + ns + " landed in multiple ranges (" + nsRange + ", " + r + ") asc=" + isAsc;
                        }
                        nsRange = r;
                    }
                    final long usFrom = isAsc
                            ? (r == 0 ? Long.MIN_VALUE : SortTestHooks.mergeRangesBeforeBorder(usBorders[r - 1], false, false))
                            : (r == usRangeCount - 1 ? Long.MIN_VALUE : SortTestHooks.mergeRangesBeforeBorder(usBorders[usRangeCount - 2 - r], false, false));
                    final long usTo = isAsc
                            ? (r == usRangeCount - 1 ? Long.MAX_VALUE : SortTestHooks.mergeRangesBeforeBorder(usBorders[r], false, false))
                            : (r == 0 ? Long.MAX_VALUE : SortTestHooks.mergeRangesBeforeBorder(usBorders[usRangeCount - 1 - r], false, false));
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
        // Verify MergeRanges.atOrBelow and beforeBorder exact equivalence across signed extremes & epoch 0
        final long[] testOutThresholds = {
                Long.MIN_VALUE,
                Long.MIN_VALUE + 1,
                Long.MIN_VALUE / 1_000L - 1L,
                Long.MIN_VALUE / 1_000L,
                Long.MIN_VALUE / 1_000L + 1L,
                -2_000L, -2L, -1L, 0L, 1L, 2L, 2_000L,
                Long.MAX_VALUE / 1_000L - 1L,
                Long.MAX_VALUE / 1_000L,
                Long.MAX_VALUE / 1_000L + 1L,
                Long.MAX_VALUE - 1,
                Long.MAX_VALUE
        };
        final long[] allNsSamples = {
                Long.MIN_VALUE,
                Long.MIN_VALUE + 1,
                (Long.MIN_VALUE / 1_000L) * 1_000L,
                (Long.MIN_VALUE / 1_000L) * 1_000L + 1L,
                -2_000_000L, -2_001L, -2_000L, -1_999L, -1_500L, -1_001L, -1_000L,
                -999L, -500L, -1L, 0L, 1L, 500L, 999L, 1_000L, 1_001L, 1_500L, 1_999L, 2_000L, 2_000_000L,
                (Long.MAX_VALUE / 1_000L) * 1_000L - 1L,
                (Long.MAX_VALUE / 1_000L) * 1_000L,
                Long.MAX_VALUE
        };
        for (long threshold : testOutThresholds) {
            final long rawAtOrBelowNs = SortTestHooks.mergeRangesAtOrBelow(threshold, true, false);
            final long rawBeforeNs = SortTestHooks.mergeRangesBeforeBorder(threshold, true, false);
            final long rawAtOrBelowSame = SortTestHooks.mergeRangesAtOrBelow(threshold, false, false);
            final long rawBeforeSame = SortTestHooks.mergeRangesBeforeBorder(threshold, false, false);
            for (long ns : allNsSamples) {
                final long outUs = SortTestHooks.mergeRangesToOutputTime(ns, true, false);
                if ((ns <= rawAtOrBelowNs) != (outUs <= threshold)) {
                    return "atOrBelow mismatch: ns=" + ns + ", outUs=" + outUs + ", threshold=" + threshold
                            + ", rawAtOrBelowNs=" + rawAtOrBelowNs;
                }
                if (threshold > Long.MIN_VALUE && (ns <= rawBeforeNs) != (outUs < threshold)) {
                    return "beforeBorder mismatch: ns=" + ns + ", outUs=" + outUs + ", threshold=" + threshold
                            + ", rawBeforeNs=" + rawBeforeNs;
                }
                if ((ns <= rawAtOrBelowSame) != (ns <= threshold)) {
                    return "same-unit atOrBelow mismatch: val=" + ns + ", threshold=" + threshold;
                }
                if (threshold > Long.MIN_VALUE && (ns <= rawBeforeSame) != (ns < threshold)) {
                    return "same-unit beforeBorder mismatch: val=" + ns + ", threshold=" + threshold;
                }
            }
        }
        // Verify BatchMerge contiguous-run copy threshold right at avg = 8 rows per stretch
        if (!SortTestHooks.batchMergeShouldGatherNatively(7, 1)
                || !SortTestHooks.batchMergeShouldGatherNatively(2048, 257)
                || SortTestHooks.batchMergeShouldGatherNatively(8, 1)
                || SortTestHooks.batchMergeShouldGatherNatively(2048, 256)
                || SortTestHooks.batchMergeShouldGatherNatively(2048, 8)) {
            return "BatchMerge contiguous-run gather threshold mismatch";
        }
        return null;
    }

    /**
     * Verifies {@code NativeSweep} double-close safety, {@code symbolOwner} propagation
     * across {@link BatchView#truncateOwnedRows} and {@code LateFilterRows}, and {@link BatchView#clearViews()}.
     */
    public static void verifyNativeSweepDoubleCloseAndSymbolOwners(SqlExecutionContext context) {
        // 1. NativeSweep double-close must not crash or double-free
        final GenericRecordMetadata sweepMeta = new GenericRecordMetadata();
        sweepMeta.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
        final IntList outCols = new IntList();
        outCols.add(0);
        final QuietCloseable sweep = JoinTestHooks.newNativeSweep(sweepMeta, 0, outCols);
        sweep.close();
        sweep.close();

        // 2. BatchView.truncateOwnedRows preserves symbolOwner
        final BufferOwner fakeOwner = new BufferOwner() {
            @Override
            public @Nullable Throwable free(@Nullable Throwable failure) {
                return failure;
            }

            @Override
            public long getCapacity() {
                return 0;
            }

            @Override
            public @Nullable MemoryTracker getMemoryTracker() {
                return null;
            }
        };
        final SymbolTable dummySym = new SymbolTable() {
            @Override
            public CharSequence valueBOf(int key) {
                return key == 0 ? "v" : null;
            }

            @Override
            public CharSequence valueOf(int key) {
                return key == 0 ? "v" : null;
            }
        };
        try (BatchView view = new BatchView(1, 4)) {
            view.open(context.getMemoryTracker());
            final ColumnBuffer buf = view.getBuffer(0, ColumnType.SYMBOL);
            buf.clear();
            buf.appendSymbolKey(0);
            buf.appendSymbolKey(0);
            buf.publish(view.getColumn(0), dummySym);
            view.getColumn(0).setSymbolOwner(fakeOwner);
            view.setRowCount(2);
            BatchTestHooks.truncateOwnedRows(view, 1);
            if (view.getColumn(0).getSymbolOwner() != fakeOwner) {
                throw new AssertionError("BatchView.truncateOwnedRows dropped symbolOwner");
            }
            view.clearViews();
            if (view.getColumn(0).getSymbolOwner() != null || view.getColumn(0).getLayout() != ColumnView.LAYOUT_ABSENT) {
                throw new AssertionError("BatchView.clearViews() did not reset column view");
            }
            CairoException.rethrowCleanupFailure(view.release(null));
        }

        // 3. LateFilterRows sparse copy preserves symbolOwner
        final GenericRecordMetadata symMeta = new GenericRecordMetadata();
        symMeta.add(new TableColumnMetadata("s", ColumnType.SYMBOL, IndexType.NONE, 0, false, null));
        final IntHashSet filterCols = new IntHashSet();
        filterCols.add(0);
        try (ScanTestHooks.LateFilterHarness lateRows = ScanTestHooks.newLateFilterHarness(filterCols);
             BatchView input = new BatchView(1, 4);
             BatchView output = new BatchView(1, 4)) {
            lateRows.open(context.getMemoryTracker());
            lateRows.beginWindow(true, 2);
            input.open(context.getMemoryTracker());
            output.open(context.getMemoryTracker());
            final ColumnBuffer buf = input.getBuffer(0, ColumnType.SYMBOL);
            buf.clear();
            buf.appendSymbolKey(0);
            buf.appendSymbolKey(0);
            buf.publish(input.getColumn(0), dummySym);
            input.getColumn(0).setSymbolOwner(fakeOwner);
            input.setRowCount(2);
            try (DirectIntList sel = new DirectIntList(2, MemoryTag.NATIVE_DEFAULT)) {
                sel.add(0);
                lateRows.collect(input, sel, false);
                lateRows.mapFilterColumns(output, input, symMeta, 0, 1, 1, true);
                if (output.getColumn(0).getSymbolOwner() != fakeOwner) {
                    throw new AssertionError("LateFilterRows sparse copy dropped symbolOwner");
                }
            }
            CairoException.rethrowCleanupFailure(input.release(null));
            CairoException.rethrowCleanupFailure(output.release(null));
        }
    }

    /**
     * Verifies that {@link RuntimeFilter} terminal states ({@code STATE_EMPTY}, {@code STATE_BYPASSED} with
     * {@code CYCLE}) are not overwritten.
     */
    public static void verifyRuntimeFilterTerminalGuards() {
        final RuntimeFilter rf1 = new RuntimeFilter(RuntimeFilterSpec.forTesting("rf#guard1", ColumnType.INT), null);
        final RuntimeFilter rf2 = new RuntimeFilter(RuntimeFilterSpec.forTesting("rf#guard2", ColumnType.INT), null);
        final StringSink stats = new StringSink();
        try {
            if (!rf1.bypassForCycle()) {
                throw new AssertionError("expected bypassForCycle() to transition from unbuilt");
            }
            JoinTestHooks.markRuntimeFilterEmpty(rf1);
            stats.clear();
            rf1.formatBuildStats(stats);
            if (rf1.getState() != NativeRuntimeFilters.STATE_BYPASSED
                    || !stats.toString().contains("bypassed: dependency cycle")) {
                throw new AssertionError("markEmpty() overwrote CYCLE bypassed filter: " + stats);
            }
            if (JoinTestHooks.markRuntimeFilterBypassedStopped(rf1)) {
                throw new AssertionError("markBypassedIfUnbuilt() overwrote CYCLE bypassed filter");
            }
            stats.clear();
            rf1.formatBuildStats(stats);
            if (!stats.toString().contains("bypassed: dependency cycle")) {
                throw new AssertionError("bypass reason changed from CYCLE: " + stats);
            }

            JoinTestHooks.markRuntimeFilterEmpty(rf2);
            if (rf2.getState() != NativeRuntimeFilters.STATE_EMPTY) {
                throw new AssertionError("expected STATE_EMPTY");
            }
            if (rf2.bypassForCycle() || JoinTestHooks.markRuntimeFilterBypassedEmptyProbe(rf2)) {
                throw new AssertionError("bypass overwrote STATE_EMPTY filter");
            }
            if (rf2.getState() != NativeRuntimeFilters.STATE_EMPTY) {
                throw new AssertionError("state changed from STATE_EMPTY");
            }
        } finally {
            Misc.free(rf2);
            Misc.free(rf1);
        }
    }

    /**
     * Verifies that when thread T1 decrements {@code SnapshotPages} references to 0 and pauses inside
     * {@code free()} before releasing the snapshot, thread T2 calling {@code MorselReaderBase.openReader} observes
     * {@code isReusable() == false} and allocates a fresh {@code SnapshotPages} without UAF, leak, or assert failure.
     */
    public static void verifySnapshotPagesCrossThreadReuseRace(
            RecordCursorFactory factory1,
            RecordCursorFactory factory2,
            SqlExecutionContext context
    ) throws Exception {
        try (
                RecordCursor c1 = factory1.getCursor(context);
                RecordCursor c2 = factory2.getCursor(context);
                ScanTestHooks.SnapshotReaderHarness reader = ScanTestHooks.newSnapshotReaderHarness()
        ) {
            final TableReaderSnapshot snap1 = BatchTestHooks.extractFrameSnapshot(factory1);
            final TableReaderSnapshot snap2 = BatchTestHooks.extractFrameSnapshot(factory2);
            if (snap1 == null || snap2 == null) {
                throw new AssertionError("expected non-null TableReaderSnapshots");
            }
            reader.openReader(snap1);
            final Object firstPages = reader.currentPages();
            reader.retainPages(firstPages);
            reader.releaseReader();
            if (reader.isPagesReusable(firstPages)) {
                throw new AssertionError("referenced SnapshotPages must not be reusable");
            }

            final AtomicReference<Throwable> t1Err = new AtomicReference<>();
            final Thread t1 = new Thread(() -> {
                try {
                    CairoException.rethrowCleanupFailure(reader.releasePages(firstPages));
                } catch (Throwable th) {
                    t1Err.compareAndSet(null, th);
                }
            }, "snapshot-pages-free");

            // Hold snap1's monitor so T1 decrements references -> 0, enters SnapshotPages.free(),
            // and deterministically blocks in TableReaderSnapshot.close() before isFreed becomes true.
            synchronized (snap1) {
                t1.start();
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (!(reader.isPagesUnreferenced(firstPages) && t1.getState() == Thread.State.BLOCKED) && System.nanoTime() < deadline) {
                    Thread.onSpinWait();
                }
                if (!reader.isPagesUnreferenced(firstPages)) {
                    throw new AssertionError("T1 did not decrement SnapshotPages references to 0");
                }
                if (reader.isPagesReusable(firstPages)) {
                    throw new AssertionError("SnapshotPages reported reusable before free() completed");
                }
                reader.openReader(snap2);
                if (reader.currentPages() == firstPages) {
                    throw new AssertionError("openReader reused SnapshotPages while T1 was mid-free()");
                }
            }
            t1.join(20_000);
            final Throwable failure = t1Err.get();
            if (failure != null) {
                if (failure instanceof Exception ex) {
                    throw ex;
                }
                if (failure instanceof Error err) {
                    throw err;
                }
                throw new RuntimeException(failure);
            }
            if (!reader.isPagesReusable(firstPages)) {
                throw new AssertionError("SnapshotPages did not become reusable after free() finished");
            }
            reader.releaseReader();

            // Subsequent reopen after clean synchronous release DOES reuse the SnapshotPages instance
            final Object secondPages = reader.reusablePages();
            reader.openReader(snap2);
            if (reader.currentPages() != secondPages) {
                throw new AssertionError("expected clean synchronous reopen to reuse SnapshotPages");
            }
            reader.releaseReader();
        }
    }

    /**
     * Verifies that two {@code SpliceInput.SingleDriverStream} sides sharing the same {@code SpliceInput} budget
     * owner do not see each other via {@link QueryBudget#hasOtherDecodeDrivers(Object)}.
     */
    public static void verifySpliceSingleDriverBudgetGroup(MemoryTracker tracker) {
        final Object spliceOwner = new Object();
        final QueryBudget budget = tracker.getBudget();
        final QueryBudget.Handle leftPages = JoinTestHooks.newSpliceSingleDriverPagesHandle(spliceOwner);
        final QueryBudget.Handle rightPages = JoinTestHooks.newSpliceSingleDriverPagesHandle(spliceOwner);
        final QueryBudget.Handle external = new QueryBudget.Handle(QueryBudget.Kind.DECODE_DRIVER, new Object());
        budget.register(leftPages);
        budget.register(rightPages);
        try {
            if (budget.hasOtherDecodeDrivers(spliceOwner)) {
                throw new AssertionError("left and right SingleDriverStreams of the same SpliceInput must not see each other as other decode drivers");
            }
            budget.register(external);
            try {
                if (!budget.hasOtherDecodeDrivers(spliceOwner)) {
                    throw new AssertionError("expected external decode driver to be visible to SpliceInput streams");
                }
            } finally {
                budget.unregister(external);
            }
        } finally {
            budget.unregister(rightPages);
            budget.unregister(leftPages);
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
}
