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

package io.questdb.griffin.batch;

/**
 * What an execution's ordered gathers cost: the head morsels the consumer waited for while later output was ready, the
 * time spent waiting for and holding the queue's lock, the most owner capacity the queued and borrowed batches held at
 * once, and the producers that a release of capacity of the query by another exchange or a driver woke; what its scans
 * decoded: the windows of Parquet frames, the pages they decompressed, the bytes packed windows copied out of their
 * pages or out of the columns a latest read's candidates decoded, the columns they converted to their current type, the
 * storages they decoded into without the memory of an earlier decode and those they built rather than reused, the
 * windows that waited for the pages of other drivers and the most pages a window reserved, and the bytes their explicit
 * reads asked the column files for against the bytes of the files their windows needed; the Parquet frames its sorts
 * decoded again to fetch the rows they emit; the batch buffers of its drivers: those a batch or a view still holds, the
 * capacity of those back in their pool, and of the reads a driver sized the most rows one took and the most bytes a
 * batch took; the key caches of its frame lookups: the most keys one held, the most bytes its maps held and the fewest
 * keys one may hold; the frames its lookups decoded, the runs of their searches that started over, and the frames its
 * drivers kept between morsels that the query took back; the latest rows of its joins: those that keep the scan row ids
 * of their rows and those that keep locators and copies of the rows they appended; the bytes the copies and locators of
 * the rows its sorts, windows and hash builds keep hold, and of the sorts the most storage their rows held in place and
 * the times they copied rows out of it; of the hash builds and the latest rows of joins the most storage their rows
 * held in place within their shares and the rows they moved past them to their locators; what the read-backs of the
 * rows consumers keep by locator over explicit reads read, against what those rows needed, the rows they read back and
 * the partitions they opened; how the scans of mapped frames address them: the frame memory pools and Parquet decoders
 * they built and the most frames, and native bytes, of frame addresses each held; the hash builds that overlapped; the
 * morsels its drivers completed, the producers that a release of capacity woke and the capacity then refused again, and
 * the most drivers one of its driver segments built; and the sorts that stopped reading their input before it ended.
 * An execution's gathers, scans, segments, drivers, sorts and joins add their own into one evidence.
 */
public final class ExchangeEvidence {
    private long aheadWakes;
    private long blockJoinCopiedRows;
    private long blockJoinRangeCopies;
    private long builtStorages;
    private long convertedColumns;
    private long copiedLatestRows;
    private long decodeWindows;
    private long decompressedPages;
    private int drivers;
    private long earlyStoppedSorts;
    private long emittedBatchBytes;
    private long fetchDecodes;
    private long frameBytes;
    private long frameDecoders;
    private long frameDecodes;
    private long frameReclaims;
    private long frameLatestRows;
    private long framePageBytes;
    private long framePools;
    // the column buffers and the row mappings the buffer pools made in the execution, where none of an earlier
    // execution stood for them
    private long freshColumns;
    private long freshMappings;
    private long freshStorages;
    private long futileWakes;
    private long headWaits;
    private long heldBuffers;
    // how many buffers the most that the views and batches of the execution held at once of each kind exceeded the
    // spent ones of the kind by
    private long heldPeakExcess;
    private long keyCacheBytes;
    private long keyCacheKeyLimit = Long.MAX_VALUE;
    private long keyCacheKeys;
    private long keyCacheReclaims;
    private long lateWindows;
    private long latestOwnerCompactions;
    private long lockHoldNanos;
    private long lockWaitNanos;
    private long lookupBackwardRows;
    private long lookupRewinds;
    private long morsels;
    private long neededReadBytes;
    private long overlappedBuilds;
    private long packedCopiedBytes;
    private long pageWaits;
    private long payloadWindows;
    private long peakRetainedBytes;
    private long pooledBufferBytes;
    private long readBytes;
    private long reclaimedBufferBytes;
    private long refetchBytes;
    private long refetchNeededBytes;
    private long refetchPartitionOpens;
    private long refetchedRows;
    private long reservedPageBytes;
    private long rowStoreBytes;
    private long rowStoreDemotedRows;
    private long rowStoreOwnerCompactions;
    private long rowStorePinnedBytes;
    private long rowStoreSharePinnedBytes;
    private long sizedBatchBytes;
    private long sizedReadRows;
    // the spent column buffers and mappings the buffer pools held when the execution opened
    private long spentBuffers;
    private long storedFrameBytes;
    private long storedFrames;

    public long getAheadWakes() {
        return aheadWakes;
    }

    /**
     * The rows that block joins wrote to the buffers of their outputs for the columns of their copies, see
     * {@link BatchBlockJoin}: a row for each row of the copy, or NULL-extended rows, a batch that spans ranges of the copy
     * reads from a range that batches can reference, and one for each of its pairs otherwise.
     */
    public long getBlockJoinCopiedRows() {
        return blockJoinCopiedRows;
    }

    /**
     * The copies of rows of one range of the copy that block joins made into the buffers of their outputs, see
     * {@link #getBlockJoinCopiedRows()}.
     */
    public long getBlockJoinRangeCopies() {
        return blockJoinRangeCopies;
    }

    /**
     * The storages the readers of the scans built in the execution to read windows into, as they kept none to take.
     */
    public long getBuiltStorages() {
        return builtStorages;
    }

    /**
     * The columns of decoded Parquet frames the scans of mapped frames converted to their current type.
     */
    public long getConvertedColumns() {
        return convertedColumns;
    }

    /**
     * The latest rows of joins and LATEST ON that keep the locators and copies of the rows they appended, see
     * {@link LatestRows}.
     */
    public long getCopiedLatestRows() {
        return copiedLatestRows;
    }

    public long getDecodeWindows() {
        return decodeWindows;
    }

    public long getDecompressedPages() {
        return decompressedPages;
    }

    /**
     * The most drivers that a driver segment of the execution built.
     */
    public int getDrivers() {
        return drivers;
    }

    /**
     * The sorts with a LIMIT over the order of their first key that stopped reading their input before it ended, once
     * a row past their LIMIT started a new value of that key, see {@link BatchSort}.
     */
    public long getEarlyStoppedSorts() {
        return earlyStoppedSorts;
    }

    /**
     * The decodes of Parquet frames that the sorts and the latest rows of the execution made to fetch the rows they
     * emit.
     */
    /**
     * The most native bytes the decoded Parquet frames of one frame lookup of a driver took at once, as its steps
     * measured them, see {@code BatchDriver.measureFrames}.
     */
    public long getFrameBytes() {
        return frameBytes;
    }

    /**
     * The decoders of Parquet frames the scans of mapped frames of the drivers built, one for each storage that decoded.
     */
    public long getFrameDecoders() {
        return frameDecoders;
    }

    /**
     * The Parquet frames the frame lookups of the execution decoded.
     */
    public long getFrameDecodes() {
        return frameDecodes;
    }

    /**
     * The times the query took back the frames a driver kept between morsels, see {@code BatchDriver.reclaim}.
     */
    public long getFrameReclaims() {
        return frameReclaims;
    }

    /**
     * The most decode pages a driver reserved for the decoded frames of its frame lookups, see
     * {@code BatchDriver.admitFrames}.
     */
    public long getFramePageBytes() {
        return framePageBytes;
    }

    /**
     * The {@link io.questdb.cairo.sql.PageFrameMemoryPool} instances the scans of mapped frames of the drivers built.
     */
    public long getFramePools() {
        return framePools;
    }

    /**
     * The most bytes a batch that a sort of the execution published from rows it kept by locator took: the values of
     * its located columns and the windows that read them back, see {@code BatchSort}.
     */
    public long getEmittedBatchBytes() {
        return emittedBatchBytes;
    }

    public long getFetchDecodes() {
        return fetchDecodes;
    }

    /**
     * The latest rows of joins and LATEST ON that keep the scan row ids of their rows over the frames of a table, see
     * {@link LatestRows}.
     */
    public long getFrameLatestRows() {
        return frameLatestRows;
    }

    /**
     * The column buffers the buffer pools of the execution made, where none of an earlier execution stood for them, see
     * {@code BufferPool.takeColumn}.
     */
    public long getFreshColumns() {
        return freshColumns;
    }

    /**
     * The row mappings the buffer pools of the execution made, where none of an earlier execution stood for them, see
     * {@code BufferPool.takeMapping}.
     */
    public long getFreshMappings() {
        return freshMappings;
    }

    public long getFreshStorages() {
        return freshStorages;
    }

    /**
     * The producers that a release of capacity woke and that the capacity then refused again, see
     * {@code OrderedGather.onCapacityReleased}.
     */
    public long getFutileWakes() {
        return futileWakes;
    }

    public long getHeadWaits() {
        return headWaits;
    }

    public long getHeldBuffers() {
        return heldBuffers;
    }

    /**
     * How many buffers the most that the views and batches of the execution held at once of each kind exceeded the
     * spent buffers of that kind by, see {@link #getSpentBuffers()}: a pool makes a buffer only when none of its kind
     * is back in the pool or spent, so the buffers it made, see {@link #getFreshColumns()} and
     * {@link #getFreshMappings()}, are that excess.
     */
    public long getHeldPeakExcess() {
        return heldPeakExcess;
    }

    /**
     * The most bytes the maps of a key cache of a frame lookup of a driver held, their slots and their key memory, see
     * {@code HorizonJoinTimeFrameHelper.getKeyBytePeak}.
     */
    public long getKeyCacheBytes() {
        return keyCacheBytes;
    }

    /**
     * The fewest keys a key cache of a frame lookup of a driver could hold at the end of the execution, its share of the
     * limit or what it grew to, Long.MAX_VALUE when no cache is bounded.
     */
    public long getKeyCacheKeyLimit() {
        return keyCacheKeyLimit;
    }

    /**
     * The most keys the key cache of a frame lookup of a driver held.
     */
    public long getKeyCacheKeys() {
        return keyCacheKeys;
    }

    /**
     * The times the key caches of the frame lookups of the drivers gave back their growth to the rest of the query.
     */
    public long getKeyCacheReclaims() {
        return keyCacheReclaims;
    }

    /**
     * The windows of the explicit reads of the scans that read the columns of their filter first, and the other columns
     * for the rows the filter kept.
     */
    public long getLateWindows() {
        return lateWindows;
    }

    /**
     * The times the latest rows that keep copies of their rows moved the rows they read in the storage of their input
     * batches to their copy, as that storage held far more than copies of the rows would take, see
     * {@code BatchPageRows}.
     */
    public long getLatestOwnerCompactions() {
        return latestOwnerCompactions;
    }

    /**
     * The time the producers and the consumer held the locks of the ordered gathers, which a gather measures only where
     * assertions are enabled, as in tests, so that a lock reads no clock otherwise; 0 elsewhere.
     */
    public long getLockHoldNanos() {
        return lockHoldNanos;
    }

    /**
     * The time the producers and the consumer waited for the locks of the ordered gathers, measured as
     * {@link #getLockHoldNanos()} is.
     */
    public long getLockWaitNanos() {
        return lockWaitNanos;
    }

    /**
     * The slave rows the backward scans of the frame lookups of the execution read since the lookups bound their frames,
     * see {@code HorizonJoinTimeFrameHelper.getBackwardScanRows}.
     */
    public long getLookupBackwardRows() {
        return lookupBackwardRows;
    }

    /**
     * The runs of searches of the frame lookups of the execution that started over at the start of the table, see
     * {@code HorizonJoinTimeFrameHelper.beginRun}.
     */
    public long getLookupRewinds() {
        return lookupRewinds;
    }

    /**
     * The morsels the drivers of the execution completed.
     */
    public long getMorsels() {
        return morsels;
    }

    /**
     * The bytes of the ranges of the column files that the windows of the explicit reads of the scans needed, before
     * alignment.
     */
    public long getNeededReadBytes() {
        return neededReadBytes;
    }

    /**
     * The hash builds that started while a build before them, in build order, had not completed.
     */
    public long getOverlappedBuilds() {
        return overlappedBuilds;
    }

    public long getPackedCopiedBytes() {
        return packedCopiedBytes;
    }

    /**
     * The decode windows whose driver waited for the decompressed pages that other drivers held, rather than decode.
     */
    public long getPageWaits() {
        return pageWaits;
    }

    /**
     * The windows of the explicit reads that read the other columns of the rows the filter of a scan kept of a window
     * that read the columns of the filter alone, see {@link #getLateWindows()}.
     */
    public long getPayloadWindows() {
        return payloadWindows;
    }

    public long getPeakRetainedBytes() {
        return peakRetainedBytes;
    }

    public long getPooledBufferBytes() {
        return pooledBufferBytes;
    }

    /**
     * The bytes that the explicit reads of the scans asked the column files for, at aligned offsets and lengths.
     */
    public long getReadBytes() {
        return readBytes;
    }

    /**
     * The capacity of the buffers that the pools of the execution kept for reuse and gave back as the rest of the query
     * needed the memory.
     */
    public long getReclaimedBufferBytes() {
        return reclaimedBufferBytes;
    }

    /**
     * The most decompressed pages a driver reserved before it decoded a window.
     */
    public long getReservedPageBytes() {
        return reservedPageBytes;
    }

    /**
     * The aligned bytes the read-backs of the rows that consumers keep by locator over explicit reads asked the column
     * files for, see {@code IoRowFetch}.
     */
    public long getRefetchBytes() {
        return refetchBytes;
    }

    /**
     * The bytes of the column files that the rows the read-backs read back needed, before alignment, each counted once
     * per read-back, see {@link #getRefetchBytes()}.
     */
    public long getRefetchNeededBytes() {
        return refetchNeededBytes;
    }

    /**
     * The partitions whose files the read-backs opened, each time one opened them again.
     */
    public long getRefetchPartitionOpens() {
        return refetchPartitionOpens;
    }

    /**
     * The rows the read-backs published, a row once for each time a consumer published it.
     */
    public long getRefetchedRows() {
        return refetchedRows;
    }

    /**
     * The bytes that the copies and the locators of the rows the sorts, materialized windows and hash builds of the
     * execution keep hold once the execution delivered its rows: the capacity of the copies' buffers and of the
     * locators' lists, see {@code BatchPageRows}.
     */
    public long getRowStoreBytes() {
        return rowStoreBytes;
    }

    /**
     * The rows the hash builds and the latest rows of the joins of the execution moved from the storage of their input
     * batches to the locators of their rows, past their shares of the query's limit, see {@code BatchPageRows}.
     */
    public long getRowStoreDemotedRows() {
        return rowStoreDemotedRows;
    }

    /**
     * The times the rows the sorts of the execution kept moved to their copies from storage that held far more than
     * them, see {@code BatchPageRows}.
     */
    public long getRowStoreOwnerCompactions() {
        return rowStoreOwnerCompactions;
    }

    /**
     * The most capacity of the storage of their input batches that the rows of each sort of the execution held in
     * place at once, summed over the sorts, see {@code BatchPageRows}.
     */
    public long getRowStorePinnedBytes() {
        return rowStorePinnedBytes;
    }

    /**
     * The most capacity of the storage of their input batches that the rows of each hash build and latest rows of a
     * join of the execution held in place between appends, summed over them, which their shares of the query's limit
     * bound, see {@code BatchPageRows}.
     */
    public long getRowStoreSharePinnedBytes() {
        return rowStoreSharePinnedBytes;
    }

    /**
     * The most bytes the operators of a driver wrote into the pooled buffers of a batch whose rows the driver read at a
     * size it chose from what earlier batches took, see {@code BatchDriver.sizeBatches}.
     */
    public long getSizedBatchBytes() {
        return sizedBatchBytes;
    }

    /**
     * The most rows a driver read at a size it chose from what earlier batches took, see {@code BatchDriver.sizeBatches}.
     */
    public long getSizedReadRows() {
        return sizedReadRows;
    }

    /**
     * The spent column buffers and mappings the buffer pools held when the execution opened, which it takes before a
     * pool makes any: those of the pools' earlier executions, whose memory their ends freed.
     */
    public long getSpentBuffers() {
        return spentBuffers;
    }

    /**
     * The most native bytes of frame addresses the scan of mapped frames of a driver held at once, summed over the
     * drivers.
     */
    public long getStoredFrameBytes() {
        return storedFrameBytes;
    }

    /**
     * The most frames whose addresses the scan of mapped frames of a driver held at once, summed over the drivers.
     */
    public long getStoredFrames() {
        return storedFrames;
    }

    void add(ExchangeEvidence that) {
        aheadWakes += that.aheadWakes;
        blockJoinCopiedRows += that.blockJoinCopiedRows;
        blockJoinRangeCopies += that.blockJoinRangeCopies;
        builtStorages += that.builtStorages;
        convertedColumns += that.convertedColumns;
        copiedLatestRows += that.copiedLatestRows;
        decodeWindows += that.decodeWindows;
        decompressedPages += that.decompressedPages;
        drivers = Math.max(drivers, that.drivers);
        earlyStoppedSorts += that.earlyStoppedSorts;
        emittedBatchBytes = Math.max(emittedBatchBytes, that.emittedBatchBytes);
        fetchDecodes += that.fetchDecodes;
        frameBytes = Math.max(frameBytes, that.frameBytes);
        frameDecoders += that.frameDecoders;
        frameDecodes += that.frameDecodes;
        frameReclaims += that.frameReclaims;
        frameLatestRows += that.frameLatestRows;
        framePageBytes = Math.max(framePageBytes, that.framePageBytes);
        framePools += that.framePools;
        freshColumns += that.freshColumns;
        freshMappings += that.freshMappings;
        freshStorages += that.freshStorages;
        futileWakes += that.futileWakes;
        headWaits += that.headWaits;
        heldBuffers += that.heldBuffers;
        heldPeakExcess += that.heldPeakExcess;
        keyCacheBytes = Math.max(keyCacheBytes, that.keyCacheBytes);
        keyCacheKeyLimit = Math.min(keyCacheKeyLimit, that.keyCacheKeyLimit);
        keyCacheKeys = Math.max(keyCacheKeys, that.keyCacheKeys);
        keyCacheReclaims += that.keyCacheReclaims;
        lateWindows += that.lateWindows;
        latestOwnerCompactions += that.latestOwnerCompactions;
        lockHoldNanos += that.lockHoldNanos;
        lockWaitNanos += that.lockWaitNanos;
        lookupBackwardRows += that.lookupBackwardRows;
        lookupRewinds += that.lookupRewinds;
        morsels += that.morsels;
        neededReadBytes += that.neededReadBytes;
        overlappedBuilds += that.overlappedBuilds;
        packedCopiedBytes += that.packedCopiedBytes;
        pageWaits += that.pageWaits;
        payloadWindows += that.payloadWindows;
        peakRetainedBytes += that.peakRetainedBytes;
        pooledBufferBytes += that.pooledBufferBytes;
        readBytes += that.readBytes;
        reclaimedBufferBytes += that.reclaimedBufferBytes;
        refetchBytes += that.refetchBytes;
        refetchNeededBytes += that.refetchNeededBytes;
        refetchPartitionOpens += that.refetchPartitionOpens;
        refetchedRows += that.refetchedRows;
        reservedPageBytes = Math.max(reservedPageBytes, that.reservedPageBytes);
        rowStoreBytes += that.rowStoreBytes;
        rowStoreDemotedRows += that.rowStoreDemotedRows;
        rowStoreOwnerCompactions += that.rowStoreOwnerCompactions;
        rowStorePinnedBytes += that.rowStorePinnedBytes;
        rowStoreSharePinnedBytes += that.rowStoreSharePinnedBytes;
        sizedBatchBytes = Math.max(sizedBatchBytes, that.sizedBatchBytes);
        sizedReadRows = Math.max(sizedReadRows, that.sizedReadRows);
        spentBuffers += that.spentBuffers;
        storedFrameBytes += that.storedFrameBytes;
        storedFrames += that.storedFrames;
    }

    void addAheadWake() {
        aheadWakes++;
    }

    void addBlockJoinCopies(long rangeCopies, long copiedRows) {
        blockJoinRangeCopies += rangeCopies;
        blockJoinCopiedRows += copiedRows;
    }

    void addBuffers(long held, long pooledBytes, long reclaimedBytes, long freshColumns, long freshMappings, long spent, long peakExcess) {
        heldBuffers += held;
        pooledBufferBytes += pooledBytes;
        reclaimedBufferBytes += reclaimedBytes;
        this.freshColumns += freshColumns;
        this.freshMappings += freshMappings;
        spentBuffers += spent;
        heldPeakExcess += peakExcess;
    }

    void addConvertedColumns(long columns) {
        convertedColumns += columns;
    }

    void addDecode(long windows, long pages, long packedCopied, long fresh, long built) {
        decodeWindows += windows;
        decompressedPages += pages;
        packedCopiedBytes += packedCopied;
        freshStorages += fresh;
        builtStorages += built;
    }

    void addEarlyStoppedSort() {
        earlyStoppedSorts++;
    }

    void addEmittedBatch(long bytes) {
        emittedBatchBytes = Math.max(emittedBatchBytes, bytes);
    }

    void addFutileWake() {
        futileWakes++;
    }

    void addFetchDecodes(long decodes) {
        fetchDecodes += decodes;
    }

    void addFrameStore(long pools, long decoders, long frames, long frameBytes) {
        framePools += pools;
        frameDecoders += decoders;
        storedFrames += frames;
        storedFrameBytes += frameBytes;
    }

    void addFrames(long bytes, long pageBytes, long reclaims) {
        frameBytes = Math.max(frameBytes, bytes);
        framePageBytes = Math.max(framePageBytes, pageBytes);
        frameReclaims += reclaims;
    }

    void addMorsels(long completed) {
        morsels += completed;
    }

    void addPages(long waits, long reservedBytes) {
        pageWaits += waits;
        reservedPageBytes = Math.max(reservedPageBytes, reservedBytes);
    }

    void addReads(long bytes, long neededBytes, long lateWindows, long payloadWindows) {
        readBytes += bytes;
        neededReadBytes += neededBytes;
        this.lateWindows += lateWindows;
        this.payloadWindows += payloadWindows;
    }

    void addRefetch(long bytes, long neededBytes, long rows, long partitionOpens) {
        refetchBytes += bytes;
        refetchNeededBytes += neededBytes;
        refetchedRows += rows;
        refetchPartitionOpens += partitionOpens;
    }

    void addRowStore(long bytes) {
        rowStoreBytes += bytes;
    }

    void addRowStorePins(long peakPinnedBytes, long ownerCompactions) {
        rowStorePinnedBytes += peakPinnedBytes;
        rowStoreOwnerCompactions += ownerCompactions;
    }

    void addRowStoreShare(long peakPinnedBytes, long demotedRows) {
        rowStoreSharePinnedBytes += peakPinnedBytes;
        rowStoreDemotedRows += demotedRows;
    }

    void addKeyCache(long keys, long bytes, long keyLimit, long reclaims) {
        keyCacheKeys = Math.max(keyCacheKeys, keys);
        keyCacheBytes = Math.max(keyCacheBytes, bytes);
        keyCacheKeyLimit = Math.min(keyCacheKeyLimit, keyLimit);
        keyCacheReclaims += reclaims;
    }

    void addLookup(long decodes, long rewinds, long backwardRows) {
        frameDecodes += decodes;
        lookupRewinds += rewinds;
        lookupBackwardRows += backwardRows;
    }

    void addLatestRows(boolean isFrameRows, long ownerCompactions) {
        if (isFrameRows) {
            frameLatestRows++;
        } else {
            copiedLatestRows++;
        }
        latestOwnerCompactions += ownerCompactions;
    }

    void addSegment(int driverCount) {
        drivers = Math.max(drivers, driverCount);
    }

    void addSizedReads(long batchBytes, long readRows) {
        sizedBatchBytes = Math.max(sizedBatchBytes, batchBytes);
        sizedReadRows = Math.max(sizedReadRows, readRows);
    }

    void addHeadWait() {
        headWaits++;
    }

    void addLockHold(long nanos) {
        lockHoldNanos += nanos;
    }

    void addLockWait(long nanos) {
        lockWaitNanos += nanos;
    }

    void addOverlappedBuilds(long builds) {
        overlappedBuilds += builds;
    }

    void clear() {
        aheadWakes = 0;
        blockJoinCopiedRows = 0;
        blockJoinRangeCopies = 0;
        builtStorages = 0;
        convertedColumns = 0;
        copiedLatestRows = 0;
        decodeWindows = 0;
        decompressedPages = 0;
        drivers = 0;
        emittedBatchBytes = 0;
        fetchDecodes = 0;
        frameBytes = 0;
        frameDecoders = 0;
        frameDecodes = 0;
        frameReclaims = 0;
        frameLatestRows = 0;
        latestOwnerCompactions = 0;
        framePageBytes = 0;
        framePools = 0;
        freshColumns = 0;
        freshMappings = 0;
        freshStorages = 0;
        futileWakes = 0;
        headWaits = 0;
        heldBuffers = 0;
        heldPeakExcess = 0;
        keyCacheBytes = 0;
        keyCacheKeyLimit = Long.MAX_VALUE;
        keyCacheKeys = 0;
        keyCacheReclaims = 0;
        lateWindows = 0;
        lockHoldNanos = 0;
        lockWaitNanos = 0;
        lookupBackwardRows = 0;
        lookupRewinds = 0;
        morsels = 0;
        neededReadBytes = 0;
        overlappedBuilds = 0;
        packedCopiedBytes = 0;
        pageWaits = 0;
        payloadWindows = 0;
        peakRetainedBytes = 0;
        pooledBufferBytes = 0;
        readBytes = 0;
        reclaimedBufferBytes = 0;
        refetchBytes = 0;
        refetchNeededBytes = 0;
        refetchPartitionOpens = 0;
        refetchedRows = 0;
        reservedPageBytes = 0;
        rowStoreBytes = 0;
        rowStoreDemotedRows = 0;
        rowStoreOwnerCompactions = 0;
        rowStorePinnedBytes = 0;
        rowStoreSharePinnedBytes = 0;
        sizedBatchBytes = 0;
        sizedReadRows = 0;
        spentBuffers = 0;
        storedFrameBytes = 0;
        storedFrames = 0;
    }

    void observeRetained(long bytes) {
        peakRetainedBytes = Math.max(peakRetainedBytes, bytes);
    }
}
