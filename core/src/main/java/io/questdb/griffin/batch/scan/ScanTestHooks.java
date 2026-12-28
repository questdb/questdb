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

package io.questdb.griffin.batch.scan;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.FullPartitionFrameCursorFactory;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableReaderSnapshot;
import io.questdb.cairo.read.IoPartition;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.DriverSource;
import io.questdb.griffin.batch.RowRetention;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Narrow package-scoped hooks exposing package-private scan components to tests without widening visibility.
 */
@TestOnly
public final class ScanTestHooks {
    private ScanTestHooks() {
    }

    @TestOnly
    public static long getWarmByteLimit(DriverSource source) {
        return source instanceof MorselSource morselSource ? morselSource.getPendingWarmByteLimit() : -1;
    }

    @TestOnly
    public static boolean isStoragesOpen(DriverSource source) {
        return source instanceof MorselSource morselSource && morselSource.isStoragesOpen();
    }

    @TestOnly
    public static ReadPathPolicy.ReadPath newDefaultReadPath(
            CairoConfiguration configuration,
            @Nullable RecordMetadata lateMeta,
            @Nullable IntHashSet filterCols
    ) {
        final ReadPathPolicy policy = new ReadPathPolicy(configuration, false, false, null);
        final ReadPathPolicy.ReadPath path = policy.ofTableScan(false, false, false, false, false, false, null, null, null);
        if (lateMeta != null && filterCols != null) {
            path.readBySegment(lateMeta, filterCols);
        }
        return path;
    }

    @TestOnly
    public static DeltaScanHarness newDeltaScanHarness(
            ReadPathPolicy.ReadPath path,
            CairoConfiguration configuration,
            RecordMetadata scanMeta,
            FullPartitionFrameCursorFactory frames,
            IntList colIndexes,
            int batchRows
    ) {
        return new DeltaScanHarness(path, configuration, scanMeta, frames, colIndexes, batchRows);
    }

    @TestOnly
    public static IoScanHarness newIoScanHarness(
            ReadPathPolicy.ReadPath path,
            CairoConfiguration configuration,
            RecordMetadata scanMeta,
            FullPartitionFrameCursorFactory frames,
            IntList colIndexes,
            IntHashSet filterCols
    ) {
        return new IoScanHarness(path, configuration, scanMeta, frames, colIndexes, filterCols);
    }

    @TestOnly
    public static LateFilterHarness newLateFilterHarness(IntHashSet filterCols) {
        return new LateFilterHarness(filterCols);
    }

    @TestOnly
    public static SnapshotReaderHarness newSnapshotReaderHarness() {
        return new SnapshotReaderHarness();
    }

    @TestOnly
    public static final class DeltaScanHarness implements QuietCloseable {
        private final DeltaBaseReader baseReader;
        private final IoTableScan scan;
        private final IoDeltaMorselSource source;
        private final ExplicitReadWait wait;

        private DeltaScanHarness(
                ReadPathPolicy.ReadPath path,
                CairoConfiguration configuration,
                RecordMetadata scanMeta,
                FullPartitionFrameCursorFactory frames,
                IntList colIndexes,
                int batchRows
        ) {
            this.scan = new IoTableScan(path, configuration, scanMeta, frames, colIndexes, false, true);
            this.wait = new ExplicitReadWait();
            this.source = new IoDeltaMorselSource(configuration, scan, wait, batchRows);
            this.baseReader = new DeltaBaseReader(configuration, source);
        }

        public IoPartition acquirePartition(int partitionIndex, SqlExecutionContext context) {
            final IoPartition part;
            synchronized (scan.getBindLock()) {
                part = scan.getDeltaIoReader().acquirePartition(partitionIndex);
            }
            if (part.getPendingOpen() != null) {
                wait.await(part.getPendingOpen(), context);
            }
            part.checkFiles();
            return part;
        }

        public boolean advanceBase() {
            return baseReader.advance();
        }

        public void awaitBaseWait(SqlExecutionContext context) {
            wait.observe();
            wait.await(context);
        }

        public void beginOpenSource(BatchOpen open) throws SqlException {
            source.beginOpen(open);
        }

        public void claim(IoPartition partition, long state, int windowIndex, long baseRowOffset, long intervalLo, long intervalHi) {
            source.claim(partition, state, windowIndex, baseRowOffset, intervalLo, intervalHi);
        }

        @Override
        public void close() {
            Throwable cleanup = baseReader.close(null);
            cleanup = source.release(cleanup);
            try {
                source.close();
            } catch (Throwable th) {
                cleanup = Misc.foldCleanupFailure(cleanup, th);
            }
            try {
                scan.release();
            } catch (Throwable th) {
                cleanup = Misc.foldCleanupFailure(cleanup, th);
            }
            try {
                scan.close();
            } catch (Throwable th) {
                cleanup = Misc.foldCleanupFailure(cleanup, th);
            }
            CairoException.rethrowCleanupFailure(cleanup);
        }

        public void closeSourceAndReleaseScan() {
            CairoException.rethrowCleanupFailure(source.release(null));
            source.close();
            scan.release();
        }

        public void finishFrame() {
            source.finishFrame();
        }

        public @Nullable BatchView nextBatch() {
            return source.next();
        }

        public void openScan(SqlExecutionContext context) throws SqlException {
            scan.open(context);
        }

        public @Nullable Throwable resetBaseForPool(@Nullable Throwable failure) {
            return baseReader.resetForPool(failure);
        }

        public IoDeltaMorselSource source() {
            return source;
        }

        public void startBaseFull(
                RecordMetadata scanMeta,
                IoPartition part,
                int partitionIndex,
                long lo,
                long hi,
                DirectIntList cols,
                int maxRows
        ) {
            baseReader.startFull(scan, scanMeta, part, partitionIndex, lo, hi, cols, maxRows, false, source, null);
        }

        public void startBasePhase2(
                RecordMetadata scanMeta,
                IoPartition part,
                int partitionIndex,
                long lo,
                long hi,
                DirectIntList cols,
                int maxRows,
                DirectIntList survivors,
                DirectLongList survivorLongs,
                MemoryTracker tracker
        ) {
            baseReader.startPhase2(scan, scanMeta, part, partitionIndex, lo, hi, cols, maxRows, survivors, survivorLongs, false, source, tracker);
        }

        public @Nullable Throwable takeAndLetGoRecycledOwner(MemoryTracker tracker) {
            final DeltaBaseReader.NativeWindowOwner recycled = source.takeNativeWindowOwner(
                    scan.getDeltaIoReader(), scan.getQueue(), tracker, source, false
            );
            return recycled.letGo(null);
        }
    }

    @TestOnly
    public static final class IoScanHarness implements QuietCloseable {
        private final LateFilterRows lateFilter;
        private final IoTableScan scan;
        private @Nullable IoMorselReader reader;

        private IoScanHarness(
                ReadPathPolicy.ReadPath path,
                CairoConfiguration configuration,
                RecordMetadata scanMeta,
                FullPartitionFrameCursorFactory frames,
                IntList colIndexes,
                IntHashSet filterCols
        ) {
            this.scan = new IoTableScan(path, configuration, scanMeta, frames, colIndexes, false, true);
            this.lateFilter = new LateFilterRows(filterCols);
        }

        private static void awaitTaskWait(@Nullable TaskWait wait) {
            if (wait == null) {
                throw new AssertionError("QueryPendingException thrown without registering TaskWait");
            }
            final CountDownLatch woken = new CountDownLatch(1);
            try {
                wait.arm(woken::countDown);
                if (!woken.await(20, TimeUnit.SECONDS)) {
                    throw new AssertionError("timed out waiting for explicit read");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            } finally {
                wait.close();
            }
        }

        public void beginOpenReader(BatchOpen open) throws SqlException {
            assert reader != null;
            reader.beginOpen(open);
        }

        public boolean claimNext(int phase, int maxRows) {
            assert reader != null;
            final AtomicReference<TaskWait> pending = new AtomicReference<>();
            final TaskWait.Scope scope = TaskWait.scope();
            while (true) {
                final TaskWait.Sink prev = scope.enter(pending::set);
                try {
                    return reader.claimNext(phase, maxRows);
                } catch (QueryPendingException ignored) {
                    scope.enter(prev);
                    awaitTaskWait(pending.getAndSet(null));
                } finally {
                    scope.enter(prev);
                }
            }
        }

        @Override
        public void close() {
            Throwable failure = null;
            if (reader != null) {
                failure = reader.release(failure);
                Misc.free(reader);
                reader = null;
            }
            try {
                scan.release();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            Misc.free(lateFilter);
            Misc.free(scan);
            CairoException.rethrowCleanupFailure(failure);
        }

        public boolean collectLateFilter(BatchView input, DirectIntList sel, boolean isFailed) {
            return lateFilter.collect(input, sel, isFailed);
        }

        public void emitLateFilter(BatchView output) {
            final AtomicReference<TaskWait> pending = new AtomicReference<>();
            final TaskWait.Scope scope = TaskWait.scope();
            while (true) {
                final TaskWait.Sink prev = scope.enter(pending::set);
                try {
                    lateFilter.emit(output);
                    return;
                } catch (QueryPendingException ignored) {
                    scope.enter(prev);
                    awaitTaskWait(pending.getAndSet(null));
                } finally {
                    scope.enter(prev);
                }
            }
        }

        public void finishFrame() {
            assert reader != null;
            reader.finishFrame();
        }

        public boolean hasLateFilterOutput() {
            return lateFilter.hasOutput();
        }

        public @Nullable BatchView nextBatch() {
            assert reader != null;
            final AtomicReference<TaskWait> pending = new AtomicReference<>();
            final TaskWait.Scope scope = TaskWait.scope();
            while (true) {
                final TaskWait.Sink prev = scope.enter(pending::set);
                try {
                    return reader.next();
                } catch (QueryPendingException ignored) {
                    scope.enter(prev);
                    awaitTaskWait(pending.getAndSet(null));
                } finally {
                    scope.enter(prev);
                }
            }
        }

        public void openLateFilter(@Nullable MemoryTracker tracker) {
            assert reader != null;
            lateFilter.open(reader, tracker);
            reader.openLateFilter(lateFilter, tracker);
        }

        public void openScan(SqlExecutionContext context) throws SqlException {
            scan.open(context);
        }

        public void prepareReader(CairoConfiguration configuration, int batchRows) {
            reader = (IoMorselReader) scan.newReader(configuration, batchRows, null, true);
        }

        public void retainRows(IntHashSet earlyCols) {
            scan.retainRows(null, earlyCols, RowRetention.Publishing.ANY_ORDER);
        }

        public void setWindowByteLimit(long bytes) {
            assert reader != null;
            reader.setWindowByteLimit(bytes);
        }

        public long windowByteLimit(@Nullable BufferOwner owner) {
            assert reader != null;
            return reader.windowByteLimit(owner);
        }
    }

    @TestOnly
    public static final class LateFilterHarness implements QuietCloseable {
        private final LateFilterRows lateRows;
        private final LateFilterSource stubSource = new LateFilterSource() {
            @Override
            public void closeLateFilter() {
            }

            @Override
            public int emitFilterRows(BatchView output, DirectLongList rows, int offset) {
                return 0;
            }

            @Override
            public boolean isLastFilterInput() {
                return true;
            }

            @Override
            public boolean isSamplingFilterRows() {
                return false;
            }

            @Override
            public void readFilterPayload(DirectLongList rows) {
            }

            @Override
            public void sampleFilterRows(BatchView input, DirectIntList selection, boolean isFailed) {
            }
        };

        private LateFilterHarness(IntHashSet filterCols) {
            this.lateRows = new LateFilterRows(filterCols);
        }

        public void beginWindow(boolean isLast, int rows) {
            lateRows.beginWindow(isLast, rows);
        }

        @Override
        public void close() {
            lateRows.close();
        }

        public void collect(BatchView input, DirectIntList sel, boolean isFailed) {
            lateRows.collect(input, sel, isFailed);
        }

        public void mapFilterColumns(BatchView output, BatchView input, RecordMetadata meta, int rowOffset, int count, int outOffset, boolean isSparse) {
            lateRows.mapFilterColumns(output, input, meta, rowOffset, count, outOffset, isSparse);
        }

        public void open(@Nullable MemoryTracker tracker) {
            lateRows.open(stubSource, tracker);
        }
    }

    @TestOnly
    public static final class SnapshotReaderHarness implements QuietCloseable {
        private final MorselReaderBase reader = new MorselReaderBase(new GenericRecordMetadata(), 2048) {
            @Override
            public void beginOpen(BatchOpen open) {
            }

            @Override
            public boolean claimNext(int phase, int maxRows) {
                return false;
            }

            @Override
            public void close() {
                CairoException.rethrowCleanupFailure(releaseReader(null));
            }

            @Override
            public int emitFilterRows(BatchView output, DirectLongList rows, int offset) {
                return 0;
            }

            @Override
            public boolean isLastFilterInput() {
                return true;
            }

            @Override
            public boolean isSamplingFilterRows() {
                return false;
            }

            @Override
            public SymbolTable newSymbolTable(int columnIndex) {
                throw new UnsupportedOperationException();
            }

            @Override
            public @Nullable BatchView next() {
                return null;
            }

            @Override
            public void openLateFilter(LateFilterRows filter, @Nullable MemoryTracker memoryTracker) {
            }

            @Override
            public void readFilterPayload(DirectLongList rows) {
            }

            @Override
            public @Nullable Throwable release(@Nullable Throwable failure) {
                return releaseReader(failure);
            }

            @Override
            public void sampleFilterRows(BatchView input, DirectIntList selection, boolean isFailed) {
            }

            @Override
            protected void forgetLateDecision() {
            }
        };

        @Override
        public void close() {
            reader.close();
        }

        public Object currentPages() {
            return reader.snapshotPages;
        }

        public boolean isPagesReusable(Object pages) {
            return ((SnapshotPages) pages).isReusable();
        }

        public boolean isPagesUnreferenced(Object pages) {
            return ((SnapshotPages) pages).isUnreferenced();
        }

        public void openReader(TableReaderSnapshot snapshot) {
            reader.openReader(snapshot);
        }

        public @Nullable Throwable releasePages(Object pages) {
            return ((SnapshotPages) pages).release(null);
        }

        public void releaseReader() {
            CairoException.rethrowCleanupFailure(reader.releaseReader(null));
        }

        public void retainPages(Object pages) {
            ((SnapshotPages) pages).retain();
        }

        public Object reusablePages() {
            return reader.reusableSnapshotPages;
        }
    }
}
