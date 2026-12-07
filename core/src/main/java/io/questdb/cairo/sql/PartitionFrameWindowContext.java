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
 * base stays mapped for the query, and a decoded frame buffer that covers its whole window
 * retains the Parquet base's {@link ParquetBaseLease} with its resource. Once the window lets
 * go of a retained lease, the lease keeps only the bytes of its VARCHAR columns that the
 * slices point into, as a plain Parquet frame keeps them.
 */
final class PartitionFrameWindowContext implements QuietCloseable {
    private final BaseViewLease baseViewLease;
    private final PartitionFrameDecoder decoder;
    private final ProjectionPlan projectionPlan;
    private boolean isPreparedBaseStable = true;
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
        isPreparedBaseStable = true;
        preparedPlanRevision = -1;
        preparedTrackerAddress = 0;
        preparedWindow = -1;
    }

    // Whether the frame holds every row of its window.
    private static boolean isFrameCoveringWindow(PageFrameAddressCache addressCache, int frameIndex, long state, int window) {
        return addressCache.getParquetRowGroupLo(frameIndex) == 0
                && addressCache.getParquetRowGroupHi(frameIndex) == PartitionFrameState.getLogicalRowCount(state, window);
    }

    // Reopens the native cursor of the prepared window with another base stability, as when the
    // frame that covers its window is decoded in full and then for selected rows. The decoded
    // base still backs the window, so it is not decoded again.
    private void reopenWindow(int window, boolean isBaseStable, long trackerAddress) {
        try {
            decoder.prepareWindow(
                    window,
                    projectionPlan.pairs(),
                    projectionPlan.primaryColumnCount(),
                    baseViewLease.viewAddress(),
                    baseViewLease.viewCount(),
                    isBaseStable,
                    trackerAddress
            );
            isPreparedBaseStable = isBaseStable;
        } catch (Throwable th) {
            releaseWindow();
            throw th;
        }
    }

    /**
     * The Parquet base lease of the prepared window if it lends a VARCHAR column as slices
     * and the frame it was prepared for may borrow from it, or {@code null}.
     */
    @Nullable
    ParquetBaseLease baseLease() {
        return isPreparedBaseStable ? baseViewLease.sliceLease() : null;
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
            boolean isBaseLeaseAllowed
    ) {
        final long frameState = addressCache.getPartitionFrameState(frameIndex);
        if (frameState == 0 || frameState != state) {
            throw new IllegalStateException("partition frame window context is not bound to the frame state");
        }
        final int window = addressCache.getParquetRowGroup(frameIndex);
        // A native base stays mapped for the query. A frame borrows from a Parquet base only when
        // it covers its whole window, as a plain Parquet frame covers its whole row group, so a
        // window's lease belongs to one frame: sibling frames visited apart would each keep the
        // window's VARCHAR pages.
        final boolean isBaseStable = addressCache.getFrameFormat(frameIndex) == PartitionFormat.NATIVE
                || (isBaseLeaseAllowed && isFrameCoveringWindow(addressCache, frameIndex, frameState, window));
        final long trackerAddress = targetBuffers.memoryTrackerAddr();
        if (preparedWindow == window
                && preparedPlanRevision == projectionPlan.revision()
                && preparedTrackerAddress == trackerAddress) {
            if (isPreparedBaseStable != isBaseStable) {
                reopenWindow(window, isBaseStable, trackerAddress);
            }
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
            // Slices may point into the base when isBaseStable is true: the decoded frame buffers
            // retain a Parquet base's lease with each resource built from a window that lends
            // VARCHAR slices. Otherwise the decoder copies slices into the decode resource, and it
            // always copies the other columns.
            decoder.prepareWindow(
                    window,
                    projectionPlan.pairs(),
                    projectionPlan.primaryColumnCount(),
                    baseViewLease.viewAddress(),
                    baseViewLease.viewCount(),
                    isBaseStable,
                    trackerAddress
            );
            isPreparedBaseStable = isBaseStable;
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
        private final CairoConfiguration configuration;
        // Released leases, kept for reuse while the window context is open.
        private final ObjList<ParquetBaseLease> freeLeases = new ObjList<>();
        // Debug-only: released leases overwrite their decoded buffers.
        private final boolean isFreedBufferPoisonEnabled;
        // The base columns to decode: the VARCHAR columns, lent as VARCHAR_SLICE, then the others.
        private final DirectIntList parquetColumns;
        private final DirectLongList views;
        private boolean isClosed;
        // The prepared window's decoded Parquet base, or null for a native or empty base.
        private ParquetBaseLease lease;
        // Leases acquired and not yet recycled: the window's and those cached frames retain.
        private int liveLeaseCount;
        private ParquetPartitionDecoder parquetDecoder;

        private BaseViewLease(CairoConfiguration configuration) {
            this.configuration = configuration;
            this.isFreedBufferPoisonEnabled = configuration.isDebugFreedBufferPoisonEnabled();
            DirectIntList parquetColumns = null;
            DirectLongList views = null;
            try {
                parquetColumns = new DirectIntList(32, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                views = new DirectLongList(64, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
            } catch (Throwable th) {
                Misc.free(parquetColumns);
                Misc.free(views);
                throw th;
            }
            this.parquetColumns = parquetColumns;
            this.views = views;
        }

        // The pool releases every decoded frame buffer, and so every retained lease,
        // before it closes the window context, so the decoder freed here has released
        // every chunk resource it handed out.
        @Override
        public void close() {
            clear();
            isClosed = true;
            assert liveLeaseCount == 0 : "parquet base leases leaked: " + liveLeaseCount;
            Misc.freeObjListAndClear(freeLeases);
            Misc.free(parquetColumns);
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
            liveLeaseCount++;
            return acquired;
        }

        private void addColumnView(int slot, int timestampWriterIndex) {
            final RowGroupBuffers buffers = lease.buffers;
            final int columnId = slotColumnId(slot);
            final long dataSize = buffers.getChunkDataSize(slot);
            final long auxSize = buffers.getChunkAuxSize(slot);
            if (dataSize != 0 || auxSize != 0 || columnId == timestampWriterIndex) {
                addView(
                        columnId,
                        parquetColumns.get(2L * slot + 1),
                        buffers.getChunkDataPtr(slot),
                        dataSize,
                        buffers.getChunkAuxPtr(slot),
                        auxSize,
                        0
                );
            }
        }

        // Adds the required columns that the Parquet base holds: the VARCHAR ones, lent as
        // VARCHAR_SLICE so base rows reach the output without a copy, or the others.
        private void addParquetColumns(DirectIntList requiredColumns, boolean isSlice) {
            for (long i = 0, n = requiredColumns.size(); i < n; i += 2) {
                final int type = requiredColumns.get(i + 1);
                if ((ColumnType.tagOf(type) == ColumnType.VARCHAR) == isSlice) {
                    final int parquetColumn = findParquetColumn(parquetDecoder, requiredColumns.get(i));
                    if (parquetColumn >= 0) {
                        parquetColumns.add(parquetColumn);
                        parquetColumns.add(isSlice ? ColumnType.VARCHAR_SLICE : type);
                    }
                }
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
                released.releaseFromWindow();
            }
            parquetColumns.clear();
            views.clear();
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
            // 1. The VARCHAR columns, lent as slices, then the columns the decoder copies.
            addParquetColumns(requiredColumns, true);
            final int sliceCount = (int) (parquetColumns.size() / 2);
            addParquetColumns(requiredColumns, false);
            final int count = (int) (parquetColumns.size() / 2);
            if (count == 0) {
                return;
            }

            // 2. One decode of the window's base, so that a remote base takes one acquisition.
            lease = acquireLease();
            final RowGroupBuffers buffers = lease.buffers;
            buffers.copyMemoryTrackerFrom(targetBuffers);
            try {
                buffers.reopen();
                lease.releaser = parquetDecoder;
                parquetDecoder.decodeRowGroup(
                        buffers,
                        parquetColumns,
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
            lease.slotCount = count;
            lease.sliceCount = sliceCount;
            // What the lease keeps once the window lets go of it: the bytes the slices point into.
            lease.bytes = buffers.sumChunkBytesWithoutAux(0, sliceCount);

            // 3. The views in column ID order, which the decoder requires. Each run of slots
            // follows the required columns, so a merge of the two runs keeps that order.
            final int timestampWriterIndex = addressCache.getColumnMapping().getTimestampWriterIndex();
            int sliceSlot = 0;
            int otherSlot = sliceCount;
            while (sliceSlot < sliceCount || otherSlot < count) {
                if (otherSlot == count || (sliceSlot < sliceCount && slotColumnId(sliceSlot) < slotColumnId(otherSlot))) {
                    addColumnView(sliceSlot++, timestampWriterIndex);
                } else {
                    addColumnView(otherSlot++, timestampWriterIndex);
                }
            }
        }

        private void recycle(ParquetBaseLease released) {
            liveLeaseCount--;
            if (isClosed) {
                released.close();
            } else {
                freeLeases.add(released);
            }
        }

        // The prepared window's lease if the decode lends a VARCHAR column as slices, or null.
        @Nullable
        private ParquetBaseLease sliceLease() {
            return lease != null && lease.sliceCount > 0 ? lease : null;
        }

        private int slotColumnId(int slot) {
            return parquetDecoder.getColumnId(parquetColumns.get(2L * slot));
        }

        private long viewAddress() {
            return views.size() == 0 ? 0 : views.getAddress();
        }

        private int viewCount() {
            return (int) (views.size() / BASE_VIEW_LONGS);
        }
    }

    /**
     * The decoded Parquet base of one window and the chunk resource its slices may point into.
     * The window holds one reference; a decoded frame buffer of the frame that covers the window
     * holds another while it keeps a decode resource that lends VARCHAR slices. When the window
     * lets go of a lease that a frame still retains, the lease keeps only what the slices point
     * into: the bytes of its VARCHAR columns, and the chunk resource only if a slice points into
     * the source. The last release frees the buffers and the chunk resource, and returns the lease
     * for reuse.
     */
    static final class ParquetBaseLease implements QuietCloseable {
        private static final byte FREED_BUFFER_POISON = (byte) 0xA5;
        private final RowGroupBuffers buffers;
        private final BaseViewLease owner;
        // The bytes the lease keeps once its window lets go of it, counted once per pool cache.
        private long bytes;
        private int cacheRefCount;
        private boolean isCacheAccounted;
        private int refCount;
        private ParquetPartitionDecoder releaser;
        private long resource;
        // The VARCHAR columns, decoded as VARCHAR_SLICE into slots [0, sliceCount).
        private int sliceCount;
        // Decoded column slots in buffers, 0 until a decode completes.
        private int slotCount;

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

        // Whether the lease still holds the chunk resource that maps or pins its source.
        boolean hasResource() {
            return resource != 0;
        }

        // The decoded bytes the lease still holds.
        long heldBytes() {
            return slotCount == 0 ? 0 : buffers.sumChunkBytes(0, slotCount);
        }

        boolean isCacheAccounted() {
            return isCacheAccounted;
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

        void setCacheAccounted(boolean isCacheAccounted) {
            this.isCacheAccounted = isCacheAccounted;
        }

        private void freeContents() {
            assert cacheRefCount == 0 && !isCacheAccounted : "parquet base lease freed while still accounted in cache";
            if (owner.isFreedBufferPoisonEnabled) {
                poisonBuffers();
            }
            buffers.close();
            releaseResource();
            bytes = 0;
            sliceCount = 0;
            slotCount = 0;
        }

        // Whether a slice may point into the source, which lends a page that needs no
        // decompression as it is, rather than into the kept buffers.
        private boolean isSourceBorrowed() {
            for (int slot = 0; slot < sliceCount; slot++) {
                if (buffers.isChunkSourceBorrowed(slot)) {
                    return true;
                }
            }
            return false;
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

        // Drops the window's reference. Frames that still retain the lease need only the bytes
        // their slices point into.
        private void releaseFromWindow() {
            release();
            if (refCount > 0) {
                trimToSlices();
            }
        }

        private void releaseResource() {
            if (resource != 0 && releaser != null) {
                releaser.releaseDecodeResource(resource);
            }
            resource = 0;
            releaser = null;
        }

        // Frees the columns the decoder copied and the slice entries, which it copied as well. The
        // slices point into the kept VARCHAR data and page buffers, or into the source for a page
        // it lends as it is; only then does the lease keep the chunk resource that maps or pins
        // the source.
        private void trimToSlices() {
            if (owner.isFreedBufferPoisonEnabled) {
                for (int slot = 0; slot < slotCount; slot++) {
                    if (slot >= sliceCount) {
                        poison(buffers.getChunkDataPtr(slot), buffers.getChunkDataSize(slot));
                    }
                    poison(buffers.getChunkAuxPtr(slot), buffers.getChunkAuxSize(slot));
                }
            }
            buffers.releaseChunks(sliceCount, slotCount - sliceCount);
            buffers.releaseAux(0, sliceCount);
            if (!isSourceBorrowed()) {
                releaseResource();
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
