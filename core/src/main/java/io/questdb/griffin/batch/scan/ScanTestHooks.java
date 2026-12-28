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

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.DriverSource;
import io.questdb.griffin.batch.ExchangeEvidence;
import io.questdb.griffin.batch.RowRetention;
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
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.TableDescriptor;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Package-local test hooks for white-box scan verification without widening scan implementation visibility.
 */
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
    public static void verifyLateFilterRowsSymbolOwner(SqlExecutionContext context, BufferOwner fakeOwner, SymbolTable dummySym) {
        final GenericRecordMetadata symMeta = new GenericRecordMetadata();
        symMeta.add(new TableColumnMetadata("s", ColumnType.SYMBOL, IndexType.NONE, 0, false, null));
        final IntHashSet filterCols = new IntHashSet();
        filterCols.add(0);
        final LateFilterRows lateRows = new LateFilterRows(filterCols);
        final LateFilterSource stubSource = new LateFilterSource() {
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
        try (BatchView input = new BatchView(1, 4);
             BatchView output = new BatchView(1, 4)) {
            lateRows.open(stubSource, context.getMemoryTracker());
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
            } finally {
                lateRows.close();
            }
            CairoException.rethrowCleanupFailure(input.release(null));
            CairoException.rethrowCleanupFailure(output.release(null));
        }
    }

    @TestOnly
    public static void verifySnapshotPagesCrossThreadReuseRace(TableReaderSnapshot snap1, TableReaderSnapshot snap2) throws Exception {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        final MorselReaderBase reader = new MorselReaderBase(metadata, 2048) {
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
            public SymbolTableSource getScanSymbols() {
                throw new UnsupportedOperationException();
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
        try {
            reader.openReader(snap1);
            final SnapshotPages firstPages = reader.snapshotPages;
            firstPages.retain();
            CairoException.rethrowCleanupFailure(reader.releaseReader(null));
            if (firstPages.isReusable()) {
                throw new AssertionError("referenced SnapshotPages must not be reusable");
            }

            final AtomicReference<Throwable> t1Err = new AtomicReference<>();
            final Thread t1 = new Thread(() -> {
                try {
                    CairoException.rethrowCleanupFailure(firstPages.release(null));
                } catch (Throwable th) {
                    t1Err.compareAndSet(null, th);
                }
            }, "snapshot-pages-free");

            // Hold snap1's monitor so T1 decrements references -> 0, enters SnapshotPages.free(),
            // and deterministically blocks in TableReaderSnapshot.close() before isFreed becomes true.
            synchronized (snap1) {
                t1.start();
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (!(firstPages.isUnreferenced() && t1.getState() == Thread.State.BLOCKED) && System.nanoTime() < deadline) {
                    Thread.onSpinWait();
                }
                if (!firstPages.isUnreferenced()) {
                    throw new AssertionError("T1 did not decrement SnapshotPages references to 0");
                }
                if (firstPages.isReusable()) {
                    throw new AssertionError("SnapshotPages reported reusable before free() completed");
                }
                reader.openReader(snap2);
                if (reader.snapshotPages == firstPages) {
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
            if (!firstPages.isReusable()) {
                throw new AssertionError("SnapshotPages did not become reusable after free() finished");
            }
            CairoException.rethrowCleanupFailure(reader.releaseReader(null));

            // Subsequent reopen after clean synchronous release DOES reuse the SnapshotPages instance
            final SnapshotPages secondPages = reader.reusableSnapshotPages;
            reader.openReader(snap2);
            if (reader.snapshotPages != secondPages) {
                throw new AssertionError("expected clean synchronous reopen to reuse SnapshotPages");
            }
            CairoException.rethrowCleanupFailure(reader.releaseReader(null));
        } finally {
            reader.close();
        }
    }

    /**
     * Verifies that {@link IoMorselSource#emitFilterRows} clears every unread column
     * (skipped because a retainer reads it back) to {@link ColumnView#LAYOUT_ABSENT} with null owners so stale
     * views from earlier partitions cannot survive across reused {@link BatchView} instances.
     */
    @TestOnly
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
        final ReadPathPolicy policy = new ReadPathPolicy(configuration, false, false, null);
        final ReadPathPolicy.ReadPath path = policy.ofTableScan(false, false, false, false, false, false, null, null, null);
        final IntHashSet filterCols = new IntHashSet();
        filterCols.add(0);
        path.readBySegment(scanMeta, filterCols);
        final FullPartitionFrameCursorFactory frames = new FullPartitionFrameCursorFactory(
                tableReader.getTableToken(),
                tableReader.getMetadataVersion(),
                tableDescriptor,
                PartitionFrameCursorFactory.ORDER_ASC,
                null,
                false
        );
        final AbstractPartitionFrameCursorFactory.Snapshot snapshot = new AbstractPartitionFrameCursorFactory.Snapshot();
        try (IoTableScan scan = new IoTableScan(path, configuration, scanMeta, frames, colIndexes, false, true);
             LateFilterRows lateFilter = new LateFilterRows(filterCols);
             BatchView output = new BatchView(scanMeta.getColumnCount(), 64);
             DirectIntList sel = new DirectIntList(4, MemoryTag.NATIVE_DEFAULT)) {
            frames.setSnapshot(snapshot);
            // Early columns = {0, 1}; column 2 (wide VARCHAR) is retained/unread by the scan.
            final IntHashSet earlyCols = new IntHashSet();
            earlyCols.add(0);
            earlyCols.add(1);
            scan.retainRows(null, earlyCols, RowRetention.Publishing.ANY_ORDER);
            final IoMorselReader reader = (IoMorselReader) scan.newReader(configuration, 64, null, true);
            try {
                scan.open(context);
                try {
                    try (BatchOpen open = new BatchOpen(context)) {
                        reader.beginOpen(open);
                    }
                    reader.setWindowByteLimit(1 << 20);
                    lateFilter.open(reader, context.getMemoryTracker());
                    reader.openLateFilter(lateFilter, context.getMemoryTracker());
                    if (!reader.claimNext(0, 64)) {
                        throw new AssertionError("expected at least one morsel");
                    }
                    final BatchView input = reader.next();
                    if (input == null || input.getRowCount() == 0) {
                        throw new AssertionError("expected non-empty filter batch");
                    }
                    sel.add(0);
                    if (!lateFilter.collect(input, sel, false) || !lateFilter.hasOutput()) {
                        throw new AssertionError("expected late filter to collect and prepare payload output");
                    }
                    // Pre-populate column 2 with stale non-absent layout and stale owners simulating prior partition.
                    output.open(context.getMemoryTracker());
                    final ColumnView unreadView = output.getColumn(2);
                    unreadView.of(ColumnView.layoutOf(ColumnType.LONG, false), 4096, 8, 0, 0, null);
                    unreadView.setDataOwner(staleOwner);
                    unreadView.setSymbolOwner(staleOwner);
                    lateFilter.emit(output);
                    if (output.getRowCount() != 1) {
                        throw new AssertionError("expected 1 emitted row, got " + output.getRowCount());
                    }
                    if (unreadView.getLayout() != ColumnView.LAYOUT_ABSENT
                            || unreadView.getDataOwner() != null
                            || unreadView.getSymbolOwner() != null
                            || !unreadView.isIdentity()) {
                        throw new AssertionError("emitFilterRows left stale unread ColumnView state: layout="
                                + unreadView.getLayout() + ", dataOwner=" + unreadView.getDataOwner()
                                + ", symbolOwner=" + unreadView.getSymbolOwner());
                    }
                    CairoException.rethrowCleanupFailure(output.release(null));
                    reader.finishFrame();
                } finally {
                    CairoException.rethrowCleanupFailure(reader.release(null));
                    scan.release();
                }
            } finally {
                Misc.free(reader);
            }
        } finally {
            snapshot.close();
        }
    }

    /**
     * Verifies two {@link IoMorselSource} late-read invariants:
     * 1) When {@code payloadColumns} is empty and the filter column is an unmeasured var-size column,
     * {@code isPayloadWide()} must return {@code false} so the source reads in one phase ({@code lateWindows == 0}).
     * 2) Calling {@link IoMorselSource#setWindowByteLimit(long)} with {@code 1} must clamp {@code windowByteLimit}
     * to {@code 2} so {@code nextWindowBytes() == 1 > 0} and Phase-2 payload reads never trip {@code -ea} assertions.
     */
    @TestOnly
    public static void verifyIoMorselSourceEmptyPayloadAndWindowByteLimitOne(
            SqlExecutionContext context,
            TableReader tableReader,
            TableDescriptor tableDescriptor
    ) throws SqlException {
        final CairoConfiguration configuration = context.getCairoEngine().getConfiguration();
        final TableReaderMetadata tableMeta = tableReader.getMetadata();
        final GenericRecordMetadata scanMeta = new GenericRecordMetadata();
        final IntList colIndexes = new IntList();
        // Project only columns 0 (v VARCHAR, unmeasured filter) and 1 (wide VARCHAR, unread) -> payloadColumns is empty.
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
        final ReadPathPolicy policy = new ReadPathPolicy(configuration, false, false, null);
        final ReadPathPolicy.ReadPath path = policy.ofTableScan(false, false, false, false, false, false, null, null, null);
        // Column 0 is VARCHAR (unmeasured var-size filter column); column 1 is unread wide VARCHAR -> empty payload!
        final IntHashSet filterCols = new IntHashSet();
        filterCols.add(0);
        path.readBySegment(scanMeta, filterCols);
        final FullPartitionFrameCursorFactory frames = new FullPartitionFrameCursorFactory(
                tableReader.getTableToken(),
                tableReader.getMetadataVersion(),
                tableDescriptor,
                PartitionFrameCursorFactory.ORDER_ASC,
                null,
                false
        );
        final AbstractPartitionFrameCursorFactory.Snapshot snapshot = new AbstractPartitionFrameCursorFactory.Snapshot();
        try (IoTableScan scan = new IoTableScan(path, configuration, scanMeta, frames, colIndexes, false, true);
             LateFilterRows lateFilter = new LateFilterRows(filterCols)) {
            frames.setSnapshot(snapshot);
            final IntHashSet earlyCols = new IntHashSet();
            earlyCols.add(0);
            scan.retainRows(null, earlyCols, RowRetention.Publishing.ANY_ORDER);
            final IoMorselReader reader = (IoMorselReader) scan.newReader(configuration, 32, null, true);
            try {
                scan.open(context);
                try {
                    try (BatchOpen open = new BatchOpen(context)) {
                        reader.beginOpen(open);
                    }
                    // setWindowByteLimit(1) must clamp cleanly without tripping assert under -ea.
                    reader.setWindowByteLimit(1);
                    lateFilter.open(reader, context.getMemoryTracker());
                    reader.openLateFilter(lateFilter, context.getMemoryTracker());
                    if (!reader.claimNext(0, 32)) {
                        throw new AssertionError("expected at least one morsel");
                    }
                    final BatchView b = reader.next();
                    if (b == null || b.getRowCount() == 0) {
                        throw new AssertionError("expected non-empty batch");
                    }
                    // windowByteLimit clamped to 2 -> nextWindowBytes() == 1 -> window.getByteLimit() == 1 > 0.
                    final long winLimit = reader.windowByteLimit(b.getColumn(0).getDataOwner());
                    if (winLimit != 1L) {
                        throw new AssertionError("expected clamped window byte limit 1, got " + winLimit);
                    }
                    reader.finishFrame();
                    // empty payloadColumns with unmeasured var-size filter must not trigger late 2-phase reads.
                    final ExchangeEvidence evidence = new ExchangeEvidence();
                    reader.addDecodeEvidence(evidence);
                    if (evidence.getLateWindows() != 0) {
                        throw new AssertionError("expected 0 late windows when payloadColumns is empty, got " + evidence.getLateWindows());
                    }
                } finally {
                    CairoException.rethrowCleanupFailure(reader.release(null));
                    scan.release();
                }
            } finally {
                Misc.free(reader);
            }
        } finally {
            snapshot.close();
        }
    }

    /**
     * Verifies that {@link IoMorselSource#setWindowByteLimit(long)} with {@code 0}
     * (unbounded) works identically under {@code -ea} and {@code -da} through Phase-2 {@code startPayload()},
     * reading and emitting all selected rows without asserting {@code window.getByteLimit() > 0}.
     */
    @TestOnly
    public static void verifyIoMorselSourceUnboundedWindowLimitThroughPhaseTwoPayload(
            SqlExecutionContext context,
            TableReader tableReader,
            TableDescriptor tableDescriptor
    ) throws SqlException {
        final CairoConfiguration configuration = context.getCairoEngine().getConfiguration();
        final TableReaderMetadata tableMeta = tableReader.getMetadata();
        final GenericRecordMetadata scanMeta = new GenericRecordMetadata();
        final IntList colIndexes = new IntList();
        // Column 0: INT filter column; Column 1: wide VARCHAR payload column -> two-phase late read.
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
        final ReadPathPolicy policy = new ReadPathPolicy(configuration, false, false, null);
        final ReadPathPolicy.ReadPath path = policy.ofTableScan(false, false, false, false, false, false, null, null, null);
        final IntHashSet filterCols = new IntHashSet();
        filterCols.add(0);
        path.readBySegment(scanMeta, filterCols);
        final FullPartitionFrameCursorFactory frames = new FullPartitionFrameCursorFactory(
                tableReader.getTableToken(),
                tableReader.getMetadataVersion(),
                tableDescriptor,
                PartitionFrameCursorFactory.ORDER_ASC,
                null,
                false
        );
        final AbstractPartitionFrameCursorFactory.Snapshot snapshot = new AbstractPartitionFrameCursorFactory.Snapshot();
        try (IoTableScan scan = new IoTableScan(path, configuration, scanMeta, frames, colIndexes, false, true);
             LateFilterRows lateFilter = new LateFilterRows(filterCols);
             BatchView output = new BatchView(scanMeta.getColumnCount(), 64);
             DirectIntList sel = new DirectIntList(4, MemoryTag.NATIVE_DEFAULT)) {
            frames.setSnapshot(snapshot);
            final IoMorselReader reader = (IoMorselReader) scan.newReader(configuration, 64, null, true);
            try {
                scan.open(context);
                try {
                    try (BatchOpen open = new BatchOpen(context)) {
                        reader.beginOpen(open);
                    }
                    // Explicitly configure unbounded windowByteLimit == 0 and drive through Phase-2 startPayload().
                    reader.setWindowByteLimit(0);
                    lateFilter.open(reader, context.getMemoryTracker());
                    reader.openLateFilter(lateFilter, context.getMemoryTracker());
                    if (!reader.claimNext(0, 64)) {
                        throw new AssertionError("expected at least one morsel");
                    }
                    final BatchView input = reader.next();
                    if (input == null || input.getRowCount() < 10) {
                        throw new AssertionError("expected filter batch with at least 10 rows");
                    }
                    final long winLimit = reader.windowByteLimit(input.getColumn(0).getDataOwner());
                    if (winLimit != 0L) {
                        throw new AssertionError("expected unbounded window byte limit 0, got " + winLimit);
                    }
                    sel.add(0);
                    sel.add(3);
                    sel.add(7);
                    if (!lateFilter.collect(input, sel, false) || !lateFilter.hasOutput()) {
                        throw new AssertionError("expected late filter to collect and schedule Phase-2 payload");
                    }
                    output.open(context.getMemoryTracker());
                    lateFilter.emit(output);
                    if (output.getRowCount() != 3) {
                        throw new AssertionError("expected 3 emitted payload rows, got " + output.getRowCount());
                    }
                    if (output.getColumn(1).getLayout() == ColumnView.LAYOUT_ABSENT) {
                        throw new AssertionError("expected Phase-2 payload column to be materialized");
                    }
                    CairoException.rethrowCleanupFailure(output.release(null));
                    reader.finishFrame();
                    final ExchangeEvidence evidence = new ExchangeEvidence();
                    reader.addDecodeEvidence(evidence);
                    if (evidence.getLateWindows() == 0 || evidence.getPayloadWindows() == 0) {
                        throw new AssertionError("expected Phase-2 payload window under unbounded limit 0 [late="
                                + evidence.getLateWindows() + ", payload=" + evidence.getPayloadWindows() + ']');
                    }
                } finally {
                    CairoException.rethrowCleanupFailure(reader.release(null));
                    scan.release();
                }
            } finally {
                Misc.free(reader);
            }
        } finally {
            snapshot.close();
        }
    }

    /**
     * White-box regression check for CRITICAL-1: a recycled {@link DeltaBaseReader.NativeWindowOwner}
     * must already have {@code ColumnWindow.of(...)} bound before entering {@code windows} or allocating
     * {@code rows}, so an OOM in selected-mode {@code rows.ensureCapacity} or an abort before {@code read}
     * in multi-top contiguous mode settles cleanly without NPE or leaks under both {@code -ea} and {@code -da}.
     */
    @TestOnly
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
        final ReadPathPolicy policy = new ReadPathPolicy(configuration, false, false, null);
        final ReadPathPolicy.ReadPath path = policy.ofTableScan(false, false, false, false, false, false, null, null, null);
        final FullPartitionFrameCursorFactory frames = new FullPartitionFrameCursorFactory(
                tableReader.getTableToken(),
                tableReader.getMetadataVersion(),
                tableDescriptor,
                PartitionFrameCursorFactory.ORDER_ASC,
                null,
                false
        );
        final AbstractPartitionFrameCursorFactory.Snapshot snapshot = new AbstractPartitionFrameCursorFactory.Snapshot();
        try (IoTableScan scan = new IoTableScan(path, configuration, scanMeta, frames, colIndexes, false, true);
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
            scan.open(context);
            final ExplicitReadWait wait = new ExplicitReadWait();
            final IoDeltaMorselSource source = new IoDeltaMorselSource(configuration, scan, wait, 64);
            final DeltaBaseReader baseReader = new DeltaBaseReader(configuration, source);
            IoPartition part = null;
            try {
                try (BatchOpen open = new BatchOpen(context)) {
                    source.beginOpen(open);
                }
                synchronized (scan.getBindLock()) {
                    part = scan.getDeltaIoReader().acquirePartition(0);
                }
                if (part.getPendingOpen() != null) {
                    wait.await(part.getPendingOpen(), context);
                }
                part.checkFiles();

                // 1) Warm & recycle NativeWindowOwners from a multi-top contiguous read (2 distinct effectiveLo).
                baseReader.startFull(scan, scanMeta, part, 0, 0L, 200L, allCols, 200, false, source, null);
                while (!baseReader.advance()) {
                    wait.observe();
                    wait.await(context);
                }
                final Throwable warmResetErr = baseReader.resetForPool(null);
                if (warmResetErr != null) {
                    throw new AssertionError("warm resetForPool failed", warmResetErr);
                }

                // 2) Selected mode OOM on recycled NativeWindowOwner during winOwner.rows.ensureCapacity().
                boolean isOomThrown = false;
                try {
                    baseReader.startPhase2(scan, scanMeta, part, 0, 0L, 40L, topZeroCol, 40,
                            sparseSurvivors, survivorLongs, false, source, tightTracker);
                } catch (CairoException e) {
                    if (!e.isOutOfMemory()) {
                        throw e;
                    }
                    isOomThrown = true;
                }
                if (!isOomThrown) {
                    throw new AssertionError("expected OutOfMemory in selected-mode rows.ensureCapacity");
                }
                final Throwable oomResetErr = baseReader.resetForPool(null);
                if (oomResetErr != null) {
                    throw new AssertionError("CRITICAL-1 regression: resetForPool failed after selected-mode OOM", oomResetErr);
                }
                if (tightTracker.getUsed() != 0L) {
                    throw new AssertionError("tightTracker leaked bytes after selected-mode OOM: " + tightTracker.getUsed());
                }

                // 3) Contiguous recycled NativeWindowOwner letGo() before window.read() settles cleanly.
                final DeltaBaseReader.NativeWindowOwner recycled = source.takeNativeWindowOwner(
                        scan.getDeltaIoReader(), scan.getQueue(), tightTracker, source, false
                );
                final Throwable earlyLetGoErr = recycled.letGo(null);
                if (earlyLetGoErr != null) {
                    throw new AssertionError("CRITICAL-1 regression: early letGo failed on recycled owner", earlyLetGoErr);
                }
                if (tightTracker.getUsed() != 0L) {
                    throw new AssertionError("tightTracker leaked bytes after early letGo: " + tightTracker.getUsed());
                }
            } finally {
                Throwable cleanup = baseReader.close(null);
                if (part != null) {
                    try {
                        part.release();
                    } catch (Throwable th) {
                        cleanup = Misc.foldCleanupFailure(cleanup, th);
                    }
                }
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
                CairoException.rethrowCleanupFailure(cleanup);
            }
        } finally {
            snapshot.close();
        }
    }

    /**
     * White-box regression check for HIGH-2, HIGH-3, and R3 CRITICAL-1: pins a {@link BatchView}
     * (holding {@code SubframeLease -> WindowPin} with active {@code phase1Base} and {@code phase1Extents})
     * from {@link IoDeltaMorselSource} under a bounded {@link MemoryTracker}, completes
     * {@code finishFrame()}, {@code release()}, and {@code close()} on the scan thread, and releases
     * the retained {@link BufferOwner} on a background thread with {@code primaryFailure}.
     */
    @TestOnly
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
        final ReadPathPolicy policy = new ReadPathPolicy(configuration, false, false, null);
        final ReadPathPolicy.ReadPath path = policy.ofTableScan(false, false, false, false, false, false, null, null, null);
        final FullPartitionFrameCursorFactory frames = new FullPartitionFrameCursorFactory(
                tableReader.getTableToken(),
                tableReader.getMetadataVersion(),
                tableDescriptor,
                PartitionFrameCursorFactory.ORDER_ASC,
                null,
                false
        );
        final AbstractPartitionFrameCursorFactory.Snapshot snapshot = new AbstractPartitionFrameCursorFactory.Snapshot();
        try (IoTableScan scan = new IoTableScan(path, configuration, scanMeta, frames, colIndexes, false, true)) {
            frames.setSnapshot(snapshot);
            scan.open(context);
            final ExplicitReadWait wait = new ExplicitReadWait();
            final IoDeltaMorselSource source = new IoDeltaMorselSource(configuration, scan, wait, 64);
            BufferOwner retainedOwner = null;
            IoPartition claimedPart = null;
            try {
                try (BatchOpen open = new BatchOpen(context)) {
                    source.beginOpen(open);
                }
                synchronized (scan.getBindLock()) {
                    claimedPart = scan.getDeltaIoReader().acquirePartition(0);
                }
                if (claimedPart.getPendingOpen() != null) {
                    wait.await(claimedPart.getPendingOpen(), context);
                }
                claimedPart.checkFiles();
                final long deltaState = claimedPart.getDeltaState();
                if (deltaState == 0 || PartitionFrameState.getWindowCount(deltaState) == 0) {
                    throw new AssertionError("expected active delta state with at least one window");
                }
                final IoPartition toClaim = claimedPart;
                claimedPart = null;
                source.claim(toClaim, deltaState, 0, 0L, Long.MIN_VALUE, Long.MAX_VALUE);
                final BatchView batch = source.next();
                if (batch == null || batch.getRowCount() == 0) {
                    throw new AssertionError("expected non-empty materialized delta batch");
                }
                retainedOwner = batch.getColumn(0).getDataOwner();
                if (retainedOwner == null) {
                    throw new AssertionError("expected non-null SubframeLease owner on delta batch");
                }
                retainedOwner.retain();
                source.finishFrame();
                CairoException.rethrowCleanupFailure(source.release(null));
                source.close();
                scan.release();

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
                source.close();
                scan.release();
            }
        } finally {
            snapshot.close();
        }
    }
}
