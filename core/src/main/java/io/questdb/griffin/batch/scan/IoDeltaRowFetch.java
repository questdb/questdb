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

import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.PartitionFrameDecoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

/**
 * Fiber-safe asynchronous O(K) late fetcher for Delta Run locators ({@code SourceRowRef < 0})
 * inside {@link IoRowFetch}.
 * <p>
 * Groups all Run locators of each partition in the pending fetch, plans ONLY the minimal hit
 * Run/Part extents via {@link PartitionFrameDecoder#planFetchRunRowsExtents}, reads them
 * asynchronously on the scan's {@link io.questdb.cairo.read.FileReadQueue} via
 * {@link DeltaExtentReads}, and invokes {@link PartitionFrameDecoder#fetchRunRowsWithExtents}
 * synchronously on the driver with zero blocking disk I/O.
 */
final class IoDeltaRowFetch implements QuietCloseable {
    private final ColumnView column = new ColumnView();
    private final CairoConfiguration configuration;
    private final FetchedRows fetched;
    private final FilesFacade ff;
    private final ObjList<RunGroup> pending = new ObjList<>();
    private final DirectIntList projectionPairs = new DirectIntList(16, MemoryTag.NATIVE_TABLE_READER, true);
    private final IoRetainedRows rows;
    private final ObjList<RunGroup> spare = new ObjList<>();
    private final Runnable wakeListener;
    private long fallbackTrackerAddr;
    private @Nullable PlanAnalysis metrics;
    private long readBytes;
    private @Nullable MemoryTracker tracker;

    IoDeltaRowFetch(CairoConfiguration configuration, IoRetainedRows rows, FetchedRows fetched, Runnable wakeListener) {
        this.configuration = configuration;
        this.ff = configuration.getFilesFacade();
        this.rows = rows;
        this.fetched = fetched;
        this.wakeListener = wakeListener;
    }

    boolean advance() {
        boolean isReady = true;
        for (int i = 0, n = pending.size(); i < n; i++) {
            isReady &= pending.getQuick(i).advance();
        }
        return isReady;
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeObjListBestEffort(failure, spare);
        spare.clear();
        projectionPairs.close();
        if (fallbackTrackerAddr != 0) {
            fallbackTrackerAddr = Unsafe.free(fallbackTrackerAddr, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_TABLE_READER);
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    @Nullable Throwable endFetch(@Nullable Throwable failure) {
        for (int i = pending.size() - 1; i >= 0; i--) {
            final RunGroup group = pending.getQuick(i);
            readBytes += group.readBytes;
            if (metrics != null) {
                metrics.addMetric(PlanAnalysis.Metric.REFETCH_BYTES, group.readBytes);
                metrics.addMetric(PlanAnalysis.Metric.REFETCH_NEEDED_BYTES, group.neededBytes);
            }
            failure = group.reset(failure);
            spare.add(group);
        }
        pending.clear();
        return failure;
    }

    long getReadBytes() {
        return readBytes;
    }

    void open(@Nullable MemoryTracker tracker, @Nullable PlanAnalysis metrics) {
        this.tracker = tracker;
        this.metrics = metrics;
        this.readBytes = 0;
        buildProjectionPairs();
    }

    int read(int groupIndex, int place, boolean isLasting) {
        return pending.getQuick(groupIndex).read(place, isLasting);
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        failure = endFetch(failure);
        for (int i = 0, n = spare.size(); i < n; i++) {
            failure = spare.getQuick(i).release(failure);
        }
        projectionPairs.close();
        projectionPairs.setMemoryTracker(null);
        metrics = null;
        tracker = null;
        return failure;
    }

    /**
     * Schedules an async fetch for Run locators at {@code [placeLo, placeHi)} in {@code fetched}
     * belonging to {@code state} and returns its index in {@link #pending}.
     */
    int take(long state, int placeLo, int placeHi) {
        final RunGroup group;
        final int spareCount = spare.size();
        if (spareCount == 0) {
            group = new RunGroup();
        } else {
            group = spare.getQuick(spareCount - 1);
            spare.setPos(spareCount - 1);
        }
        try {
            group.of(state, placeLo, placeHi);
        } catch (Throwable th) {
            final Throwable combined = group.reset(th);
            spare.add(group);
            CairoException.rethrowCleanupFailure(combined);
        }
        pending.add(group);
        return pending.size() - 1;
    }

    private void buildProjectionPairs() {
        projectionPairs.setMemoryTracker(tracker);
        projectionPairs.reopen();
        projectionPairs.clear();
        final ColumnMapping mapping = rows.getLocatedMapping();
        final int count = fetched.getColumnCount();
        for (int i = 0; i < count; i++) {
            final int located = fetched.getSourceColumn(i);
            final int colId = mapping.getOriginalWriterIndex(located);
            final int type = fetched.getType(i);
            projectionPairs.add(colId);
            projectionPairs.add(ColumnType.tagOf(type) == ColumnType.VARCHAR ? ColumnType.VARCHAR_SLICE : type);
        }
    }

    private long trackerAddress() {
        if (tracker != null) {
            return tracker.nativeAddress();
        }
        if (fallbackTrackerAddr == 0) {
            fallbackTrackerAddr = Unsafe.malloc(Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_TABLE_READER);
            Vect.memset(fallbackTrackerAddr, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, 0);
        }
        return fallbackTrackerAddr;
    }

    private final class RunGroup implements QuietCloseable {
        private final RowGroupBuffers buffers = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        private final DirectLongList refs = new DirectLongList(16, MemoryTag.NATIVE_TABLE_READER, true);
        private @Nullable PartitionFrameDecoder decoder;
        private @Nullable DeltaExtentReads extentReads;
        private boolean isReady;
        private long neededBytes;
        private long plan;
        private long readBytes;
        private long resource;
        private int rowCount;

        @Override
        public void close() {
            Throwable failure = release(null);
            failure = Misc.freeBestEffort(failure, decoder);
            decoder = null;
            buffers.close();
            refs.close();
            CairoException.rethrowCleanupFailure(failure);
        }

        private boolean advance() {
            if (isReady) {
                return true;
            }
            if (extentReads != null) {
                if (!extentReads.advance()) {
                    return false;
                }
                readBytes = extentReads.getReadBytes();
                neededBytes = extentReads.getNeededBytes();
            }
            buffers.setMemoryTracker(tracker);
            buffers.reopen();
            if (decoder.supportsExplicitExtents()) {
                assert plan != 0 && extentReads != null;
                resource = decoder.fetchRunRowsWithExtents(
                        buffers,
                        0,
                        plan,
                        extentReads.getExternalBuffers(),
                        refs,
                        projectionPairs,
                        trackerAddress()
                );
                decoder.releaseExtentPlan(plan);
                plan = 0;
            } else {
                resource = decoder.fetchRunRows(
                        buffers,
                        0,
                        refs,
                        projectionPairs,
                        trackerAddress()
                );
            }
            isReady = true;
            return true;
        }

        private void of(long state, int placeLo, int placeHi) {
            this.rowCount = placeHi - placeLo;
            this.isReady = false;
            this.readBytes = 0;
            this.neededBytes = 0;
            if (decoder == null) {
                decoder = configuration.newPartitionFrameDecoder();
                if (decoder == null) {
                    throw CairoException.critical(0).put("partition frame decoder factory returned null");
                }
            }
            decoder.bind(state);
            refs.setMemoryTracker(tracker);
            refs.reopen();
            refs.clear();
            refs.ensureCapacity(rowCount);
            for (int p = placeLo; p < placeHi; p++) {
                final long localRowId = fetched.getRow(p);
                assert DeltaLocators.isRunLocator(localRowId) : "expected delta run locator";
                refs.add(DeltaLocators.decodeSourceRowRef(localRowId));
            }
            if (decoder.supportsExplicitExtents()) {
                plan = decoder.planFetchRunRowsExtents(refs, projectionPairs);
                if (extentReads == null) {
                    extentReads = new DeltaExtentReads(ff, wakeListener);
                }
                extentReads.start(decoder, plan, rows.getScan().getQueue(), tracker);
            }
        }

        private int read(int place, boolean isLasting) {
            assert isReady;
            for (int i = 0, n = fetched.getColumnCount(); i < n; i++) {
                final long dataAddr = buffers.getChunkDataPtr(i);
                final long dataSize = buffers.getChunkDataSize(i);
                final long auxAddr = buffers.getChunkAuxPtr(i);
                final long auxSize = buffers.getChunkAuxSize(i);
                if (dataAddr == 0 && auxAddr == 0) {
                    column.ofAbsent();
                } else {
                    final int type = fetched.getType(i);
                    final int layout = ColumnView.layoutOf(type, ColumnType.tagOf(type) == ColumnType.VARCHAR);
                    column.of(layout, dataAddr, dataSize, auxAddr, auxSize, null);
                    column.mapIdentity(0);
                }
                fetched.bind(i, column);
            }
            fetched.read(place, rowCount, isLasting);
            return rowCount;
        }

        private @Nullable Throwable release(@Nullable Throwable failure) {
            failure = reset(failure);
            if (extentReads != null) {
                final DeltaExtentReads releasedExtents = extentReads;
                extentReads = null;
                failure = releasedExtents.letGo(failure);
            }
            buffers.close();
            buffers.setMemoryTracker(null);
            refs.close();
            refs.setMemoryTracker(null);
            return failure;
        }

        private @Nullable Throwable reset(@Nullable Throwable failure) {
            if (resource != 0 && decoder != null) {
                final long releasedRes = resource;
                resource = 0;
                try {
                    decoder.releaseDecodeResource(releasedRes);
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
            if (plan != 0 && decoder != null) {
                final long releasedPlan = plan;
                plan = 0;
                try {
                    decoder.releaseExtentPlan(releasedPlan);
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
            if (extentReads != null) {
                boolean isReusable = false;
                try {
                    isReusable = extentReads.tryResetForReuse();
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
                if (!isReusable) {
                    final DeltaExtentReads releasedExtents = extentReads;
                    extentReads = null;
                    failure = releasedExtents.letGo(failure);
                }
            }
            buffers.reset();
            refs.clear();
            isReady = false;
            rowCount = 0;
            return failure;
        }
    }
}
