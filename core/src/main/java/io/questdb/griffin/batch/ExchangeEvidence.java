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


import io.questdb.griffin.batch.agg.FirstObservation;
import io.questdb.griffin.batch.expr.NativeRun;
import io.questdb.griffin.batch.join.FrameReader;
import io.questdb.griffin.batch.scan.DictionaryConjuncts;
import io.questdb.griffin.batch.scan.IndexScan;
import io.questdb.griffin.batch.scan.MorselScan;
/**
 * What an execution's ordered gathers cost: the head morsels the consumer waited for while later output was ready, the
 * time spent holding the queue's lock, the most owner capacity the queued and borrowed batches held at once, and the
 * producers that a release of capacity of the query by another exchange or a driver woke; what its scans decoded: the
 * windows of Parquet frames, the pages they decompressed, the bytes packed windows copied out of their pages or out of
 * the columns a latest read's candidates decoded, the columns they converted to their current type, the storages they
 * decoded into without the memory of an earlier decode and those they built rather than reused, the windows that waited
 * for the pages of other drivers and the most pages a window reserved, the morsels whose filter the dictionaries of a
 * Parquet file decided and those that read only the rows they left, the rows they dropped and the pages their tests
 * decompressed, and the bytes their explicit reads asked the column files for against the bytes of the files their
 * windows needed; the Parquet frames its sorts decoded again to fetch the rows they emit; the batch buffers of its
 * drivers: those a batch or a view still holds, the capacity of those back in their pool, and of the reads a stage
 * sized the most rows one took and the most bytes it wrote; the frames its lookups decoded and the runs of their
 * searches that started over; the latest rows it keeps: those that keep the scan row ids of their rows and those that
 * keep copies of columns; what the read-backs of the rows consumers keep by locator over explicit reads read, against
 * what those rows needed, the rows they read back and the partitions they opened; how the scans of mapped frames
 * address them: the frame memory pools and Parquet decoders they built and the most frames, and native bytes, of frame
 * addresses each held; the hash builds that overlapped; the morsels its drivers completed and the batches their
 * local sinks took, the producers that a release
 * of capacity woke and the capacity then refused again, and the most drivers one of its driver segments built and ran;
 * and the sorts that stopped reading their input before it ended. An execution's gathers, scans, segments, drivers,
 * sorts and joins add their own into one evidence.
 */
public final class ExchangeEvidence {
    private int activeDrivers;
    private long aheadWakes;
    private long builtStorages;
    private long collectedLeases;
    private long convertedColumns;
    private long copiedLatestRows;
    private long decodeWindows;
    private long decompressedPages;
    private long dictEncodedColumns;
    private long dictionaryDecidedMorsels;
    private long dictionaryDroppedRows;
    private long dictionaryListedMorsels;
    private long dictionaryPages;
    private int drivers;
    private long earlyStoppedSorts;
    private long emittedBatchBytes;
    private long fetchDecodes;
    private long firstObservationOpens;
    private long firstObservationPeeks;
    private long firstObservationWaits;
    private long frameBytes;
    private long frameDecoders;
    private long frameDecodes;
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
    private long heldClaims;
    // how many buffers the most that the views and batches of the execution held at once of each kind exceeded the
    // spent ones of the kind by
    private long heldPeakExcess;
    private long indexMatchCounts;
    private long lateWindows;
    private long lockHoldNanos;
    private long morsels;
    private long nativeRunBatches;
    private long nativeRunOutputs;
    private long neededReadBytes;
    private long overlappedPreparations;
    private long packedCopiedBytes;
    private long pageWaits;
    private long payloadWindows;
    private long peakRetainedBytes;
    private long pooledBufferBytes;
    private long readBytes;
    private long refetchBytes;
    private long refetchNeededBytes;
    private long refetchPartitionOpens;
    private long refetchedRows;
    private long releasedStorages;
    private long reservedPageBytes;
    private long retainedBytes;
    private long searchedRows;
    private int segmentCount;
    private long sinkBatches;
    private long sizedBatchBytes;
    private long sizedReadRows;
    // the spent column buffers and mappings the buffer pools held when the execution opened
    private long spentBuffers;
    private long storedFrameBytes;
    private long storedFrames;
    private long windowCopiedBytes;

    /**
     * The number of driver segments registered on the open execution.
     */
    public int getSegmentCount() {
        return segmentCount;
    }

    /**
     * The most drivers that a driver segment of the execution ran.
     */
    public int getActiveDrivers() {
        return activeDrivers;
    }

    public long getAheadWakes() {
        return aheadWakes;
    }

    public long getCollectedLeases() {
        return collectedLeases;
    }

    public long getReleasedStorages() {
        return releasedStorages;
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
     * The latest-on executions that keep the locators and copies of the rows they appended, see
     * {@code LatestOn}.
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
     * The Parquet VARCHAR column batches published directly as dictionary codes ({@link ColumnView#LAYOUT_DICT}).
     */
    public long getDictEncodedColumns() {
        return dictEncodedColumns;
    }

    /**
     * The morsels for which the dictionaries of a Parquet file decided the whole filter, see {@link DictionaryConjuncts}.
     */
    public long getDictionaryDecidedMorsels() {
        return dictionaryDecidedMorsels;
    }

    /**
     * The rows that filters dropped by the dictionaries of a Parquet file, which none evaluated by row.
     */
    public long getDictionaryDroppedRows() {
        return dictionaryDroppedRows;
    }

    /**
     * The morsels that read only the rows which the dictionaries of a Parquet file left, as those formed few runs.
     */
    public long getDictionaryListedMorsels() {
        return dictionaryListedMorsels;
    }

    /**
     * The dictionaries and data pages that filters decompressed to test the rows of a Parquet file on its dictionaries,
     * beside the {@link #getDecompressedPages() pages} the windows decompressed.
     */
    public long getDictionaryPages() {
        return dictionaryPages;
    }

    /**
     * The most drivers that a driver segment of the execution built.
     */
    public int getDrivers() {
        return drivers;
    }

    /**
     * The sorts with a LIMIT over the order of their first key that stopped reading their input before it ended, once
     * a row past their LIMIT started a new value of that key, see {@code BatchSort}.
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
     * The {@link FirstObservation} coordinators that opened for multi-driver ALIGN TO FIRST OBSERVATION executions.
     */
    public long getFirstObservationOpens() {
        return firstObservationOpens;
    }

    /**
     * The {@link FirstObservation} coordinators seeded directly from {@link MorselScan#peekFirstTimestamp()} without
     * scanning rows.
     */
    public long getFirstObservationPeeks() {
        return firstObservationPeeks;
    }

    /**
     * The times a driver parked in {@link FirstObservation#find} waiting for an earlier morsel's first observation.
     */
    public long getFirstObservationWaits() {
        return firstObservationWaits;
    }

    /**
     * The latest-on executions that keep the scan row ids of their rows over the frames of a table, see
     * {@code LatestOn}.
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
     * The claims that a driver held outside the lock of the scheduler, as the source had to open or read something, see
     * {@link MorselScheduler}.
     */
    public long getHeldClaims() {
        return heldClaims;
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
     * The per-key match-count probes an {@link IndexScan} made across its open and frame reads.
     */
    public long getIndexMatchCounts() {
        return indexMatchCounts;
    }

    /**
     * The windows of explicit reads and of Parquet decodes that read the columns of their filter first, and the other
     * columns for the rows the filter kept.
     */
    public long getLateWindows() {
        return lateWindows;
    }

    /**
     * The time the producers and the consumer held the locks of the ordered gathers, which a gather measures only where
     * assertions are enabled, as in tests, so that a lock reads no clock otherwise; 0 elsewhere.
     */
    public long getLockHoldNanos() {
        return lockHoldNanos;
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
     * The batches that the Rust engine took through neighbouring stages in one call, see {@link NativeRun}.
     */
    public long getNativeRunBatches() {
        return nativeRunBatches;
    }

    /**
     * The batches with rows that came out of those stages.
     */
    public long getNativeRunOutputs() {
        return nativeRunOutputs;
    }

    /**
     * The builds and inputs of segments that started while one before them had not completed, see {@link SegmentScheduler}.
     */
    public long getOverlappedPreparations() {
        return overlappedPreparations;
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
     * The capacity of the storage that the batches of the ordered gathers keep at the moment, see {@link OwnerTally}.
     */
    public long getRetainedBytes() {
        return retainedBytes;
    }

    /**
     * The rows of tables that joins by time read to find their matches, see {@link FrameReader}.
     */
    public long getSearchedRows() {
        return searchedRows;
    }

    /**
     * The batches that the local sinks of the segments took from their drivers, see {@link PipelineSink}.
     */
    public long getSinkBatches() {
        return sinkBatches;
    }

    /**
     * The most bytes a stage wrote at once for rows it read at a size it chose from what it wrote before, see
     * {@code SlicedInput}.
     */
    public long getSizedBatchBytes() {
        return sizedBatchBytes;
    }

    /**
     * The most rows a stage read at a size it chose from what it wrote before, see {@code SlicedInput}.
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
     * The most bytes of frame addresses the scan of mapped frames of a driver held at once, summed over the drivers.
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

    /**
     * The bytes copied out of pooled windows by {@link WindowCopier} at {@link BatchLease#accept}.
     */
    public long getWindowCopiedBytes() {
        return windowCopiedBytes;
    }

    void add(ExchangeEvidence that) {
        activeDrivers = Math.max(activeDrivers, that.activeDrivers);
        aheadWakes += that.aheadWakes;
        builtStorages += that.builtStorages;
        collectedLeases += that.collectedLeases;
        convertedColumns += that.convertedColumns;
        copiedLatestRows += that.copiedLatestRows;
        decodeWindows += that.decodeWindows;
        decompressedPages += that.decompressedPages;
        dictEncodedColumns += that.dictEncodedColumns;
        dictionaryDecidedMorsels += that.dictionaryDecidedMorsels;
        dictionaryDroppedRows += that.dictionaryDroppedRows;
        dictionaryListedMorsels += that.dictionaryListedMorsels;
        dictionaryPages += that.dictionaryPages;
        drivers = Math.max(drivers, that.drivers);
        earlyStoppedSorts += that.earlyStoppedSorts;
        emittedBatchBytes = Math.max(emittedBatchBytes, that.emittedBatchBytes);
        fetchDecodes += that.fetchDecodes;
        firstObservationOpens += that.firstObservationOpens;
        firstObservationPeeks += that.firstObservationPeeks;
        firstObservationWaits += that.firstObservationWaits;
        frameBytes = Math.max(frameBytes, that.frameBytes);
        frameDecoders += that.frameDecoders;
        frameDecodes += that.frameDecodes;
        frameLatestRows += that.frameLatestRows;
        framePageBytes = Math.max(framePageBytes, that.framePageBytes);
        framePools += that.framePools;
        freshColumns += that.freshColumns;
        freshMappings += that.freshMappings;
        freshStorages += that.freshStorages;
        futileWakes += that.futileWakes;
        headWaits += that.headWaits;
        heldBuffers += that.heldBuffers;
        heldClaims += that.heldClaims;
        heldPeakExcess += that.heldPeakExcess;
        indexMatchCounts += that.indexMatchCounts;
        lateWindows += that.lateWindows;
        lockHoldNanos += that.lockHoldNanos;
        morsels += that.morsels;
        sinkBatches += that.sinkBatches;
        nativeRunBatches += that.nativeRunBatches;
        nativeRunOutputs += that.nativeRunOutputs;
        neededReadBytes += that.neededReadBytes;
        overlappedPreparations += that.overlappedPreparations;
        packedCopiedBytes += that.packedCopiedBytes;
        pageWaits += that.pageWaits;
        payloadWindows += that.payloadWindows;
        peakRetainedBytes += that.peakRetainedBytes;
        pooledBufferBytes += that.pooledBufferBytes;
        readBytes += that.readBytes;
        refetchBytes += that.refetchBytes;
        refetchNeededBytes += that.refetchNeededBytes;
        refetchPartitionOpens += that.refetchPartitionOpens;
        refetchedRows += that.refetchedRows;
        releasedStorages += that.releasedStorages;
        reservedPageBytes = Math.max(reservedPageBytes, that.reservedPageBytes);
        retainedBytes += that.retainedBytes;
        searchedRows += that.searchedRows;
        segmentCount += that.segmentCount;
        sizedBatchBytes = Math.max(sizedBatchBytes, that.sizedBatchBytes);
        sizedReadRows = Math.max(sizedReadRows, that.sizedReadRows);
        spentBuffers += that.spentBuffers;
        storedFrameBytes += that.storedFrameBytes;
        storedFrames += that.storedFrames;
        windowCopiedBytes += that.windowCopiedBytes;
    }

    void addAheadWake() {
        aheadWakes++;
    }

    void addBuffers(long held, long pooledBytes, long freshColumns, long freshMappings, long spent, long peakExcess) {
        heldBuffers += held;
        pooledBufferBytes += pooledBytes;
        this.freshColumns += freshColumns;
        this.freshMappings += freshMappings;
        spentBuffers += spent;
        heldPeakExcess += peakExcess;
    }

    public void addConvertedColumns(long columns) {
        convertedColumns += columns;
    }

    public void addDictEncodedColumns(long columns) {
        dictEncodedColumns += columns;
    }

    public void addDecode(long windows, long late, long pages, long packedCopied, long fresh, long built) {
        decodeWindows += windows;
        lateWindows += late;
        decompressedPages += pages;
        packedCopiedBytes += packedCopied;
        freshStorages += fresh;
        builtStorages += built;
    }

    public void addDictionaryFilter(long pages, long droppedRows, long decidedMorsels, long listedMorsels) {
        dictionaryPages += pages;
        dictionaryDroppedRows += droppedRows;
        dictionaryDecidedMorsels += decidedMorsels;
        dictionaryListedMorsels += listedMorsels;
    }

    public void addEarlyStoppedSort() {
        earlyStoppedSorts++;
    }

    public void addEmittedBatch(long bytes) {
        emittedBatchBytes = Math.max(emittedBatchBytes, bytes);
    }

    void addFutileWake() {
        futileWakes++;
    }

    public void addFetchDecodes(long decodes) {
        fetchDecodes += decodes;
    }

    public void addFirstObservation(long opens, long peeks, long waits) {
        firstObservationOpens += opens;
        firstObservationPeeks += peeks;
        firstObservationWaits += waits;
    }

    public void addFrameStore(long pools, long decoders, long frames, long frameBytes) {
        framePools += pools;
        frameDecoders += decoders;
        storedFrames += frames;
        storedFrameBytes += frameBytes;
    }

    void addFrames(long bytes, long pageBytes) {
        frameBytes = Math.max(frameBytes, bytes);
        framePageBytes = Math.max(framePageBytes, pageBytes);
    }

    void addHeldClaims(long claims) {
        heldClaims += claims;
    }

    public void addIndexMatchCounts(long counts) {
        indexMatchCounts += counts;
    }

    void addMorsels(long completed, long sinkBatches) {
        morsels += completed;
        this.sinkBatches += sinkBatches;
    }

    void addPages(long waits, long reservedBytes) {
        pageWaits += waits;
        reservedPageBytes = Math.max(reservedPageBytes, reservedBytes);
    }

    public void addNativeRun(long batches, long outputs) {
        nativeRunBatches += batches;
        nativeRunOutputs += outputs;
    }

    public void addReads(long bytes, long neededBytes, long lateWindows, long payloadWindows) {
        readBytes += bytes;
        neededReadBytes += neededBytes;
        this.lateWindows += lateWindows;
        this.payloadWindows += payloadWindows;
    }

    public void addRefetch(long bytes, long neededBytes, long rows, long partitionOpens) {
        refetchBytes += bytes;
        refetchNeededBytes += neededBytes;
        refetchedRows += rows;
        refetchPartitionOpens += partitionOpens;
    }

    public void addRelease(long leases, long storages) {
        collectedLeases += leases;
        releasedStorages += storages;
    }

    public void addSearch(long decodes, long rows) {
        frameDecodes += decodes;
        searchedRows += rows;
    }

    public void addLatestRows(boolean isFrameRows) {
        if (isFrameRows) {
            frameLatestRows++;
        } else {
            copiedLatestRows++;
        }
    }

    void addSegment(int driverCount, int activeDriverCount) {
        segmentCount++;
        drivers = Math.max(drivers, driverCount);
        activeDrivers = Math.max(activeDrivers, activeDriverCount);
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

    void addOverlappedPreparations(long preparations) {
        overlappedPreparations += preparations;
    }

    void addWindowCopiedBytes(long bytes) {
        windowCopiedBytes += bytes;
    }

    void clear() {
        aheadWakes = 0;
        builtStorages = 0;
        collectedLeases = 0;
        convertedColumns = 0;
        copiedLatestRows = 0;
        decodeWindows = 0;
        decompressedPages = 0;
        dictEncodedColumns = 0;
        dictionaryDecidedMorsels = 0;
        dictionaryDroppedRows = 0;
        dictionaryListedMorsels = 0;
        dictionaryPages = 0;
        activeDrivers = 0;
        drivers = 0;
        earlyStoppedSorts = 0;
        emittedBatchBytes = 0;
        fetchDecodes = 0;
        firstObservationOpens = 0;
        firstObservationPeeks = 0;
        firstObservationWaits = 0;
        frameBytes = 0;
        frameDecoders = 0;
        frameDecodes = 0;
        frameLatestRows = 0;
        framePageBytes = 0;
        framePools = 0;
        freshColumns = 0;
        freshMappings = 0;
        freshStorages = 0;
        futileWakes = 0;
        headWaits = 0;
        heldBuffers = 0;
        heldClaims = 0;
        heldPeakExcess = 0;
        indexMatchCounts = 0;
        lateWindows = 0;
        lockHoldNanos = 0;
        morsels = 0;
        sinkBatches = 0;
        nativeRunBatches = 0;
        nativeRunOutputs = 0;
        neededReadBytes = 0;
        overlappedPreparations = 0;
        packedCopiedBytes = 0;
        pageWaits = 0;
        payloadWindows = 0;
        peakRetainedBytes = 0;
        pooledBufferBytes = 0;
        readBytes = 0;
        refetchBytes = 0;
        refetchNeededBytes = 0;
        refetchPartitionOpens = 0;
        refetchedRows = 0;
        releasedStorages = 0;
        reservedPageBytes = 0;
        retainedBytes = 0;
        searchedRows = 0;
        segmentCount = 0;
        sizedBatchBytes = 0;
        sizedReadRows = 0;
        spentBuffers = 0;
        storedFrameBytes = 0;
        storedFrames = 0;
        windowCopiedBytes = 0;
    }

    void observeRetained(long bytes) {
        retainedBytes = bytes;
        peakRetainedBytes = Math.max(peakRetainedBytes, bytes);
    }
}
