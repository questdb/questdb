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

package io.questdb.cairo.sql;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.griffin.engine.table.parquet.ParquetDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * Owns the Java side of one prepared partition-frame window. The native cursor
 * borrows the base views, so this object closes the cursor before releasing the
 * Parquet base backing. Decode resources may point into the base views: a native
 * base stays mapped for the query, and the decoded frame buffers retain a Parquet base's
 * {@link ParquetBaseLease} with each resource built from a window that lends VARCHAR slices.
 * The decode copies other columns, so otherwise the window frees the base when it changes.
 */
final class PartitionFrameWindowContext implements QuietCloseable {
    private final BaseViewLease baseViewLease;
    private final PartitionFrameDecoder decoder;
    private final ProjectionPlan projectionPlan;
    private boolean preparedBaseStable = true;
    private long preparedPlanRevision = -1;
    private long preparedTrackerAddress;
    private int preparedWindow = -1;
    private long state;

    PartitionFrameWindowContext(CairoConfiguration configuration) {
        BaseViewLease baseViewLease = null;
        PartitionFrameDecoder decoder = null;
        ProjectionPlan projectionPlan = null;
        try {
            decoder = configuration.newPartitionFrameDecoder();
            if (decoder == null) {
                throw new IllegalStateException("partition frame decoder factory returned null");
            }
            baseViewLease = new BaseViewLease(configuration);
            projectionPlan = new ProjectionPlan();
        } catch (Throwable th) {
            Misc.free(baseViewLease);
            Misc.free(decoder);
            Misc.free(projectionPlan);
            throw th;
        }
        this.baseViewLease = baseViewLease;
        this.decoder = decoder;
        this.projectionPlan = projectionPlan;
    }

    @Override
    public void close() {
        releaseWindow();
        Misc.free(baseViewLease);
        Misc.free(decoder);
        Misc.free(projectionPlan);
        state = 0;
    }

    private void invalidatePreparedKey() {
        preparedBaseStable = true;
        preparedPlanRevision = -1;
        preparedTrackerAddress = 0;
        preparedWindow = -1;
    }

    /**
     * The Parquet base lease of the prepared window if it lends a VARCHAR column as slices
     * and the window allows decoded frames to borrow from it, or {@code null}.
     */
    @Nullable
    ParquetBaseLease baseLease() {
        return preparedBaseStable ? baseViewLease.lease : null;
    }

    boolean bind(long state) {
        if (this.state == state) {
            return false;
        }
        releaseWindow();
        decoder.bind(state);
        this.state = state;
        return true;
    }

    PartitionFrameDecoder decoder() {
        return decoder;
    }

    boolean isActive() {
        return state != 0;
    }

    boolean isWindowPrepared() {
        return preparedWindow >= 0;
    }

    void prepareWindow(
            PageFrameAddressCache addressCache,
            int frameIndex,
            RowGroupBuffers targetBuffers,
            boolean allowBaseLease
    ) {
        final long frameState = addressCache.getPartitionFrameState(frameIndex);
        if (frameState == 0 || frameState != state) {
            throw new IllegalStateException("partition frame window context is not bound to the frame state");
        }
        final int window = addressCache.getParquetRowGroup(frameIndex);
        final boolean baseStable = allowBaseLease || addressCache.getFrameFormat(frameIndex) == PartitionFormat.NATIVE;
        final long trackerAddress = targetBuffers.memoryTrackerAddr();
        if (preparedWindow == window
                && preparedPlanRevision == projectionPlan.revision()
                && preparedTrackerAddress == trackerAddress
                && preparedBaseStable == baseStable) {
            return;
        }

        releaseWindow();
        try {
            baseViewLease.prepare(
                    addressCache,
                    frameIndex,
                    projectionPlan.requiredColumns(),
                    targetBuffers,
                    frameState,
                    window
            );
            // Slices may point into either base when baseStable is true: a native base stays
            // mapped for the query, and the decoded frame buffers retain a Parquet base's lease
            // with each resource built from a window that lends VARCHAR slices. Unstable windows
            // (selected-rows decodes) copy slices into the decode resource instead, and non-slice
            // columns are always copied by the decoder.
            decoder.prepareWindow(
                    window,
                    projectionPlan.pairs(),
                    projectionPlan.primaryColumnCount(),
                    baseViewLease.viewAddress(),
                    baseViewLease.viewCount(),
                    baseStable,
                    trackerAddress
            );
            preparedBaseStable = baseStable;
            preparedPlanRevision = projectionPlan.revision();
            preparedTrackerAddress = trackerAddress;
            preparedWindow = window;
        } catch (Throwable th) {
            releaseWindow();
            throw th;
        }
    }

    void releaseWindow() {
        decoder.releaseWindow();
        baseViewLease.clear();
        invalidatePreparedKey();
    }

    void unbind() {
        if (state != 0) {
            releaseWindow();
            state = 0;
        }
    }

    void updateProjection(
            DirectIntList primaryPairs,
            @Nullable IntHashSet primaryColumnIndexes,
            ColumnMapping columnMapping,
            IntList columnTypes
    ) {
        if (projectionPlan.prepareCandidate(primaryPairs, primaryColumnIndexes, columnMapping, columnTypes)) {
            releaseWindow();
            projectionPlan.commitCandidate(columnMapping);
        }
    }

    private static final class BaseViewLease implements QuietCloseable {
        private static final int BASE_VIEW_LONGS = 7;
        // Live leases retained by cached frame buffers, reusable when a window is prepared again.
        private final ObjList<ParquetBaseLease> activeLeases = new ObjList<>();
        private final CairoConfiguration configuration;
        // Released leases, kept for reuse while the window context is open.
        private final ObjList<ParquetBaseLease> freeLeases = new ObjList<>();
        // Debug-only: released leases overwrite their decoded buffers.
        private final boolean isFreedBufferPoisonEnabled;
        // Window-scoped buffers for non-VARCHAR_SLICE columns (the decoder copies them, so they
        // never outlive the open window and are never retained in ParquetBaseLease).
        private final RowGroupBuffers nonSliceBuffers;
        private final DirectIntList nonSliceColumns;
        private final DirectIntList sliceColumns;
        private final DirectLongList views;
        private boolean isClosed;
        // The prepared window's Parquet base slice lease, or null for a native/empty/slice-free base.
        private ParquetBaseLease lease;
        private ParquetPartitionDecoder nonSliceReleaser;
        private long nonSliceResource;
        private ParquetPartitionDecoder parquetDecoder;

        private BaseViewLease(CairoConfiguration configuration) {
            this.configuration = configuration;
            this.isFreedBufferPoisonEnabled = configuration.isDebugFreedBufferPoisonEnabled();
            DirectIntList nonSliceColumns = null;
            DirectIntList sliceColumns = null;
            DirectLongList views = null;
            RowGroupBuffers nonSliceBuffers = null;
            try {
                nonSliceColumns = new DirectIntList(32, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                sliceColumns = new DirectIntList(16, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                views = new DirectLongList(64, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                nonSliceBuffers = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
            } catch (Throwable th) {
                Misc.free(nonSliceColumns);
                Misc.free(sliceColumns);
                Misc.free(views);
                Misc.free(nonSliceBuffers);
                throw th;
            }
            this.nonSliceColumns = nonSliceColumns;
            this.sliceColumns = sliceColumns;
            this.views = views;
            this.nonSliceBuffers = nonSliceBuffers;
        }

        // The pool releases every decoded frame buffer, and so every retained lease,
        // before it closes the window context, so the decoder freed here has released
        // every chunk resource it handed out.
        @Override
        public void close() {
            clear();
            isClosed = true;
            assert activeLeases.size() == 0 : "parquet base leases leaked: " + activeLeases.size();
            Misc.freeObjListAndClear(activeLeases);
            Misc.freeObjListAndClear(freeLeases);
            Misc.free(nonSliceBuffers);
            Misc.free(nonSliceColumns);
            Misc.free(sliceColumns);
            parquetDecoder = Misc.free(parquetDecoder);
            Misc.free(views);
        }

        private ParquetBaseLease acquireLease() {
            final int freeCount = freeLeases.size();
            final ParquetBaseLease acquired;
            if (freeCount > 0) {
                acquired = freeLeases.getQuick(freeCount - 1);
                freeLeases.remove(freeCount - 1);
            } else {
                acquired = new ParquetBaseLease(this);
            }
            acquired.refCount = 1;
            return acquired;
        }

        private void addColumnView(
                RowGroupBuffers buffers,
                int slot,
                int columnId,
                int type,
                int timestampWriterIndex
        ) {
            final long dataSize = buffers.getChunkDataSize(slot);
            final long auxSize = buffers.getChunkAuxSize(slot);
            if (dataSize != 0 || auxSize != 0 || columnId == timestampWriterIndex) {
                addView(
                        columnId,
                        type,
                        buffers.getChunkDataPtr(slot),
                        dataSize,
                        buffers.getChunkAuxPtr(slot),
                        auxSize,
                        0
                );
            }
        }

        private void addView(
                int columnId,
                int type,
                long dataAddress,
                long dataSize,
                long auxAddress,
                long auxSize,
                long top
        ) {
            views.add(columnId);
            views.add(type);
            views.add(dataAddress);
            views.add(dataSize);
            views.add(auxAddress);
            views.add(auxSize);
            views.add(top);
        }

        private void clear() {
            if (lease != null) {
                final ParquetBaseLease released = lease;
                lease = null;
                released.release();
            }
            if (nonSliceResource != 0 && nonSliceReleaser != null) {
                nonSliceReleaser.releaseDecodeResource(nonSliceResource);
            }
            nonSliceResource = 0;
            nonSliceReleaser = null;
            nonSliceBuffers.close();
            nonSliceColumns.clear();
            sliceColumns.clear();
            views.clear();
        }

        @Nullable
        private ParquetBaseLease findActiveLease(long state, int window, long trackerAddress, DirectIntList columns) {
            for (int i = 0, n = activeLeases.size(); i < n; i++) {
                final ParquetBaseLease candidate = activeLeases.getQuick(i);
                if (candidate.matches(state, window, trackerAddress, columns)) {
                    return candidate;
                }
            }
            return null;
        }

        private static int findParquetColumn(ParquetDecoder decoder, int columnId) {
            for (int column = 0, n = decoder.getColumnCount(); column < n; column++) {
                if (decoder.getColumnId(column) == columnId) {
                    return column;
                }
            }
            return -1;
        }

        private void prepare(
                PageFrameAddressCache addressCache,
                int frameIndex,
                DirectIntList requiredColumns,
                RowGroupBuffers targetBuffers,
                long state,
                int window
        ) {
            if (addressCache.getFrameFormat(frameIndex) == PartitionFormat.NATIVE) {
                prepareNative(addressCache, frameIndex, requiredColumns);
            } else {
                prepareParquet(addressCache, frameIndex, requiredColumns, targetBuffers, state, window);
            }
        }

        private void prepareNative(PageFrameAddressCache addressCache, int frameIndex, DirectIntList requiredColumns) {
            final ColumnMapping mapping = addressCache.getColumnMapping();
            final int columnOffset = addressCache.toColumnOffset(frameIndex);
            for (long i = 0, n = requiredColumns.size(); i < n; i += 2) {
                final int columnId = requiredColumns.get(i);
                final int type = requiredColumns.get(i + 1);
                if (columnId == mapping.getTimestampWriterIndex()) {
                    addView(
                            columnId,
                            type,
                            addressCache.getDesignatedTimestampPageAddress(frameIndex),
                            addressCache.getDesignatedTimestampPageSize(frameIndex),
                            0,
                            0,
                            addressCache.getDesignatedTimestampPageTop(frameIndex)
                    );
                    continue;
                }
                int queryColumn = -1;
                for (int q = 0, columnCount = mapping.getColumnCount(); q < columnCount; q++) {
                    if (mapping.getOriginalWriterIndex(q) == columnId) {
                        queryColumn = q;
                        break;
                    }
                }
                if (queryColumn >= 0) {
                    addView(
                            columnId,
                            type,
                            addressCache.getPageAddresses().get(columnOffset + queryColumn),
                            addressCache.getPageSizes().get(columnOffset + queryColumn),
                            addressCache.getAuxPageAddresses().get(columnOffset + queryColumn),
                            addressCache.getAuxPageSizes().get(columnOffset + queryColumn),
                            addressCache.getPageTops().get(columnOffset + queryColumn)
                    );
                }
            }
        }

        private void prepareParquet(
                PageFrameAddressCache addressCache,
                int frameIndex,
                DirectIntList requiredColumns,
                RowGroupBuffers targetBuffers,
                long state,
                int window
        ) {
            final ParquetDecoder frameDecoder = addressCache.getParquetDecoder(frameIndex);
            if (!(frameDecoder instanceof ParquetPartitionDecoder parquetFrame)) {
                throw new IllegalStateException("materialized parquet frame has no partition decoder");
            }
            if (parquetDecoder == null) {
                parquetDecoder = configuration.newParquetPartitionDecoder();
                if (parquetDecoder == null) {
                    throw new IllegalStateException("parquet partition decoder factory returned null");
                }
            }
            if (!parquetDecoder.isSamePageFrameBinding(parquetFrame)) {
                parquetDecoder.of(parquetFrame);
            }

            final long baseRows = PartitionFrameState.getBaseRowCount(state, window);
            if (baseRows == 0) {
                return;
            }
            for (long i = 0, n = requiredColumns.size(); i < n; i += 2) {
                final int columnId = requiredColumns.get(i);
                final int parquetColumn = findParquetColumn(parquetDecoder, columnId);
                if (parquetColumn >= 0) {
                    // Lend VARCHAR as slices, so base rows reach the output without a copy;
                    // other columns are copied by the decoder and live only for the open window.
                    final int type = requiredColumns.get(i + 1);
                    if (ColumnType.tagOf(type) == ColumnType.VARCHAR) {
                        sliceColumns.add(parquetColumn);
                        sliceColumns.add(ColumnType.VARCHAR_SLICE);
                    } else {
                        nonSliceColumns.add(parquetColumn);
                        nonSliceColumns.add(type);
                    }
                }
            }

            final int sliceCount = (int) (sliceColumns.size() / 2);
            final int nonSliceCount = (int) (nonSliceColumns.size() / 2);
            if (sliceCount == 0 && nonSliceCount == 0) {
                return;
            }

            final long trackerAddress = targetBuffers.memoryTrackerAddr();
            if (sliceCount > 0) {
                lease = findActiveLease(state, window, trackerAddress, sliceColumns);
                if (lease != null) {
                    lease.retain();
                } else {
                    lease = acquireLease();
                    lease.initKey(state, window, trackerAddress, sliceColumns);
                    final RowGroupBuffers sliceBuffers = lease.buffers;
                    sliceBuffers.copyMemoryTrackerFrom(targetBuffers);
                    try {
                        sliceBuffers.reopen();
                        lease.releaser = parquetDecoder;
                        parquetDecoder.decodeRowGroup(
                                sliceBuffers,
                                sliceColumns,
                                window,
                                0,
                                Math.toIntExact(baseRows)
                        );
                        lease.resource = parquetDecoder.takeDecodeResource();
                    } catch (Throwable th) {
                        lease.resource = parquetDecoder.takeDecodeResource();
                        clear();
                        throw th;
                    }
                    lease.bytes = sliceBuffers.sumChunkBytes(0, sliceCount);
                    lease.slotCount = sliceCount;
                    activeLeases.add(lease);
                }
            }

            if (nonSliceCount > 0) {
                nonSliceBuffers.copyMemoryTrackerFrom(targetBuffers);
                try {
                    nonSliceBuffers.reopen();
                    nonSliceReleaser = parquetDecoder;
                    parquetDecoder.decodeRowGroup(
                            nonSliceBuffers,
                            nonSliceColumns,
                            window,
                            0,
                            Math.toIntExact(baseRows)
                    );
                    nonSliceResource = parquetDecoder.takeDecodeResource();
                } catch (Throwable th) {
                    nonSliceResource = parquetDecoder.takeDecodeResource();
                    clear();
                    throw th;
                }
            }

            // Merge slice and non-slice slots in strictly increasing columnId order (required by Rust's BaseViewSet).
            final int timestampWriterIndex = addressCache.getColumnMapping().getTimestampWriterIndex();
            int sliceSlot = 0;
            int nonSliceSlot = 0;
            while (sliceSlot < sliceCount && nonSliceSlot < nonSliceCount) {
                final int sliceColumnId = parquetDecoder.getColumnId(sliceColumns.get(2L * sliceSlot));
                final int nonSliceColumnId = parquetDecoder.getColumnId(nonSliceColumns.get(2L * nonSliceSlot));
                if (sliceColumnId < nonSliceColumnId) {
                    addColumnView(lease.buffers, sliceSlot, sliceColumnId, sliceColumns.get(2L * sliceSlot + 1), timestampWriterIndex);
                    sliceSlot++;
                } else {
                    addColumnView(nonSliceBuffers, nonSliceSlot, nonSliceColumnId, nonSliceColumns.get(2L * nonSliceSlot + 1), timestampWriterIndex);
                    nonSliceSlot++;
                }
            }
            while (sliceSlot < sliceCount) {
                final int sliceColumnId = parquetDecoder.getColumnId(sliceColumns.get(2L * sliceSlot));
                addColumnView(lease.buffers, sliceSlot, sliceColumnId, sliceColumns.get(2L * sliceSlot + 1), timestampWriterIndex);
                sliceSlot++;
            }
            while (nonSliceSlot < nonSliceCount) {
                final int nonSliceColumnId = parquetDecoder.getColumnId(nonSliceColumns.get(2L * nonSliceSlot));
                addColumnView(nonSliceBuffers, nonSliceSlot, nonSliceColumnId, nonSliceColumns.get(2L * nonSliceSlot + 1), timestampWriterIndex);
                nonSliceSlot++;
            }
        }

        private void recycle(ParquetBaseLease released) {
            activeLeases.remove(released);
            if (isClosed) {
                released.close();
            } else {
                freeLeases.add(released);
            }
        }

        private long viewAddress() {
            return views.size() == 0 ? 0 : views.getAddress();
        }

        private int viewCount() {
            return (int) (views.size() / BASE_VIEW_LONGS);
        }
    }

    /**
     * The decoded VARCHAR_SLICE Parquet base of one window and the chunk resource its slices point
     * into. The window holds one reference; each decoded frame buffer that retains a decode resource
     * built from a stable window that lends VARCHAR slices holds another. The last release frees
     * the buffers and the chunk resource, and returns the lease for reuse.
     */
    static final class ParquetBaseLease implements QuietCloseable {
        private static final byte FREED_BUFFER_POISON = (byte) 0xA5;
        private final RowGroupBuffers buffers;
        private final BaseViewLease owner;
        private final IntList sliceColumns = new IntList(8);
        // Decoded bytes the lease keeps alive, counted once per distinct lease in the pool cache.
        private long bytes;
        private boolean cacheAccounted;
        private int cacheRefCount;
        private int refCount;
        private ParquetPartitionDecoder releaser;
        private long resource;
        // Decoded column slots in buffers, 0 until a decode completes.
        private int slotCount;
        private long state;
        private long trackerAddress;
        private int window = -1;

        private ParquetBaseLease(BaseViewLease owner) {
            this.owner = owner;
            this.buffers = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        }

        @Override
        public void close() {
            Misc.free(buffers);
        }

        long bytes() {
            return bytes;
        }

        boolean isCacheAccounted() {
            return cacheAccounted;
        }

        void release() {
            assert refCount > 0 : "parquet base lease released more often than retained";
            if (--refCount == 0) {
                freeContents();
                owner.recycle(this);
            }
        }

        boolean releaseFromCache() {
            assert cacheRefCount > 0 : "parquet base lease released from cache more often than retained";
            return --cacheRefCount == 0;
        }

        void retain() {
            assert refCount > 0 : "parquet base lease retained after its last release";
            refCount++;
        }

        boolean retainInCache() {
            return cacheRefCount++ == 0;
        }

        void setCacheAccounted(boolean cacheAccounted) {
            this.cacheAccounted = cacheAccounted;
        }

        private void freeContents() {
            assert cacheRefCount == 0 && !cacheAccounted : "parquet base lease freed while still accounted in cache";
            if (owner.isFreedBufferPoisonEnabled) {
                poisonBuffers();
            }
            buffers.close();
            if (resource != 0 && releaser != null) {
                releaser.releaseDecodeResource(resource);
            }
            resource = 0;
            releaser = null;
            bytes = 0;
            slotCount = 0;
            state = 0;
            trackerAddress = 0;
            window = -1;
            sliceColumns.clear();
        }

        private void initKey(long state, int window, long trackerAddress, DirectIntList columns) {
            this.state = state;
            this.window = window;
            this.trackerAddress = trackerAddress;
            this.sliceColumns.clear();
            for (long i = 0, n = columns.size(); i < n; i++) {
                this.sliceColumns.add(columns.get(i));
            }
        }

        private boolean matches(long state, int window, long trackerAddress, DirectIntList columns) {
            if (this.window != window || this.state != state || this.trackerAddress != trackerAddress) {
                return false;
            }
            final int n = sliceColumns.size();
            if (n != columns.size()) {
                return false;
            }
            for (int i = 0; i < n; i++) {
                if (sliceColumns.getQuick(i) != columns.get(i)) {
                    return false;
                }
            }
            return true;
        }

        private static void poison(long address, long size) {
            if (address != 0 && size > 0) {
                Unsafe.setMemory(address, size, FREED_BUFFER_POISON);
            }
        }

        // Overwrites the decoded data and aux bytes, which slices may point into, before they are
        // freed. Page buffers have no Java view; a debug native build poisons them on close.
        private void poisonBuffers() {
            for (int slot = 0; slot < slotCount; slot++) {
                poison(buffers.getChunkDataPtr(slot), buffers.getChunkDataSize(slot));
                poison(buffers.getChunkAuxPtr(slot), buffers.getChunkAuxSize(slot));
            }
        }
    }

    private static final class ProjectionPlan implements QuietCloseable {
        private final DirectIntList candidatePairs;
        private final DirectIntList pairs;
        private final DirectIntList requiredColumns;
        private int candidatePrimaryColumnCount;
        private int primaryColumnCount = -1;
        private long revision;

        private ProjectionPlan() {
            DirectIntList candidatePairs = null;
            DirectIntList pairs = null;
            DirectIntList requiredColumns = null;
            try {
                candidatePairs = new DirectIntList(32, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                pairs = new DirectIntList(32, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                requiredColumns = new DirectIntList(32, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
            } catch (Throwable th) {
                Misc.free(candidatePairs);
                Misc.free(pairs);
                Misc.free(requiredColumns);
                throw th;
            }
            this.candidatePairs = candidatePairs;
            this.pairs = pairs;
            this.requiredColumns = requiredColumns;
        }

        @Override
        public void close() {
            Misc.free(candidatePairs);
            Misc.free(pairs);
            Misc.free(requiredColumns);
        }

        private void addRequiredColumn(int columnId, int type) {
            if (columnId < 0 || type <= 0) {
                return;
            }
            final int normalizedType = normalizeType(type);
            for (long i = 0, n = requiredColumns.size(); i < n; i += 2) {
                if (requiredColumns.get(i) == columnId) {
                    return;
                }
            }
            requiredColumns.add(columnId);
            requiredColumns.add(normalizedType);
        }

        private void buildRequiredColumns(ColumnMapping columnMapping) {
            requiredColumns.clear();
            for (long i = 0, n = pairs.size(); i < n; i += 2) {
                addRequiredColumn(pairs.get(i), pairs.get(i + 1));
            }
            addRequiredColumn(
                    columnMapping.getTimestampWriterIndex(),
                    columnMapping.getTimestampType()
            );
            for (long i = 2, n = requiredColumns.size(); i < n; i += 2) {
                final int columnId = requiredColumns.get(i);
                final int type = requiredColumns.get(i + 1);
                long j = i - 2;
                while (j >= 0 && requiredColumns.get(j) > columnId) {
                    requiredColumns.set(j + 2, requiredColumns.get(j));
                    requiredColumns.set(j + 3, requiredColumns.get(j + 1));
                    j -= 2;
                }
                requiredColumns.set(j + 2, columnId);
                requiredColumns.set(j + 3, type);
            }
        }

        private void commitCandidate(ColumnMapping columnMapping) {
            pairs.clear();
            pairs.addAll(candidatePairs);
            primaryColumnCount = candidatePrimaryColumnCount;
            buildRequiredColumns(columnMapping);
            revision++;
        }

        private boolean isCandidateCurrent() {
            if (candidatePrimaryColumnCount != primaryColumnCount || candidatePairs.size() != pairs.size()) {
                return false;
            }
            for (long i = 0, n = pairs.size(); i < n; i++) {
                if (candidatePairs.get(i) != pairs.get(i)) {
                    return false;
                }
            }
            return true;
        }

        private static int normalizeType(int type) {
            return ColumnType.tagOf(type) == ColumnType.VARCHAR_SLICE ? ColumnType.VARCHAR : type;
        }

        private DirectIntList pairs() {
            return pairs;
        }

        private boolean prepareCandidate(
                DirectIntList primaryPairs,
                @Nullable IntHashSet primaryColumnIndexes,
                ColumnMapping columnMapping,
                IntList columnTypes
        ) {
            candidatePairs.clear();
            for (long i = 0, n = primaryPairs.size(); i < n; i += 2) {
                candidatePairs.add(primaryPairs.get(i));
                candidatePairs.add(toDecodeType(primaryPairs.get(i + 1)));
            }
            candidatePrimaryColumnCount = (int) (candidatePairs.size() / 2);
            if (primaryColumnIndexes != null) {
                final long remainingStart = candidatePairs.size();
                for (int i = 0, n = columnMapping.getColumnCount(); i < n; i++) {
                    if (primaryColumnIndexes.contains(i)) {
                        continue;
                    }
                    final int columnId = columnMapping.getOriginalWriterIndex(i);
                    boolean isPresent = false;
                    for (long p = remainingStart, m = candidatePairs.size(); p < m; p += 2) {
                        if (candidatePairs.get(p) == columnId) {
                            isPresent = true;
                            break;
                        }
                    }
                    if (!isPresent) {
                        candidatePairs.add(columnId);
                        candidatePairs.add(toDecodeType(columnTypes.getQuick(i)));
                    }
                }
            }
            return !isCandidateCurrent();
        }

        private int primaryColumnCount() {
            return primaryColumnCount;
        }

        private DirectIntList requiredColumns() {
            return requiredColumns;
        }

        private long revision() {
            return revision;
        }

        // A custom frame reads every VARCHAR column as VARCHAR_SLICE entries.
        private static int toDecodeType(int type) {
            return ColumnType.tagOf(type) == ColumnType.VARCHAR ? ColumnType.VARCHAR_SLICE : type;
        }
    }
}
