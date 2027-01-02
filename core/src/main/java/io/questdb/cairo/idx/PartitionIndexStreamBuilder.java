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

package io.questdb.cairo.idx;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.Nullable;

/**
 * Shared partition-scoped index builder for modern bulk-write paths (DirectParquetSink,
 * CopySimdCsvImporter, O3PartitionJob, and Parquet ATTACH PARTITION).
 * <p>
 * Supports all 4 symbol index types ({@link IndexType#BITMAP}, {@link IndexType#POSTING},
 * {@link IndexType#POSTING_DELTA}, {@link IndexType#POSTING_EF}) and covering {@code INCLUDE (...)}
 * sidecars (including tombstoned {@code -1} slots, designated timestamp linear-prediction delta
 * encoding, all-NULL/missing columns, non-default {@code columnNameTxn}, and empty partitions).
 * <p>
 * Two internal build modes:
 * <ul>
 *   <li><b>Single-Shot Dense Fast Path</b> ({@link Factory#buildSingleBatch},
 *       {@link Factory#buildSingleBatchForColumn}, or {@code isSingleShot == true}): writes a
 *       single dense posting generation via {@link PostingIndexWriter#commitDense()} with
 *       {@code coverCount == 0}, then builds compressed stride-indexed sidecars directly from
 *       borrowed RAM pointers via {@link PostingIndexWriter#rebuildSidecars()} (zero raw
 *       {@code .pc*.0} write amp and zero {@link PostingSidecarSource} readback).</li>
 *   <li><b>Multi-Batch Streaming Mode</b> ({@code isSingleShot == false}): enables
 *       {@link PostingIndexWriter#enableCoverStreaming()}, binds borrowed batch pointers with
 *       per-batch {@code colTop} on every {@link #pushBatch} / {@link #pushBatchForColumn},
 *       commits while pointers are live, immediately releases read mappings, and seals + prunes
 *       superseded versions in {@link #finish(long)} / {@link #finishForColumn(int, long)}.</li>
 * </ul>
 * <p>
 * {@link Factory} is immutable and thread-safe. On a {@link PartitionIndexStreamBuilder} instance,
 * per-column methods ({@link #pushBatchForColumn} and {@link #finishForColumn}) are thread-safe
 * when called concurrently for distinct {@code builderIdx} slots over an immutable
 * {@code colDescAddr}; lifecycle methods ({@link #pushBatch}, {@link #finish}, {@link #abort},
 * {@link #close}) are called by the owning coordinator outside concurrent per-column fan-out.
 */
public final class PartitionIndexStreamBuilder implements QuietCloseable {
    public static final int COL_DESC_STRIDE_LONGS = 5;
    public static final int COL_DESC_STRIDE_BYTES = COL_DESC_STRIDE_LONGS * Long.BYTES;
    public static final int COL_DESC_OFFSET_DATA_ADDR = 0;
    public static final int COL_DESC_OFFSET_AUX_ADDR = Long.BYTES;
    public static final int COL_DESC_OFFSET_DATA_SIZE = 2 * Long.BYTES;
    public static final int COL_DESC_OFFSET_AUX_SIZE = 3 * Long.BYTES;
    public static final int COL_DESC_OFFSET_COL_TOP = 4 * Long.BYTES;

    private static final Log LOG = LogFactory.getLog(PartitionIndexStreamBuilder.class);

    private final Factory factory;
    private final boolean isSingleShot;
    private final ObjList<ColumnSlot> slots;
    private boolean hasPushedSingleBatch;
    private volatile boolean isAborted;
    private volatile boolean isClosed;
    private volatile boolean isFinished;

    private PartitionIndexStreamBuilder(
            Factory factory,
            Utf8Sequence partitionDir,
            boolean isSingleShot
    ) {
        this.factory = factory;
        this.isSingleShot = isSingleShot;
        final int specCount = factory.indexedCols.size();
        this.slots = new ObjList<>(specCount);
        try {
            for (int i = 0; i < specCount; i++) {
                final IndexSpec spec = factory.indexedCols.getQuick(i);
                Path slotDir = null;
                IndexWriter writer = null;
                try {
                    slotDir = new Path().of(partitionDir);
                    writer = IndexFactory.createWriter(spec.indexType, factory.configuration);
                    final ColumnSlot slot = new ColumnSlot(
                            spec,
                            slotDir,
                            writer,
                            factory.isPruneVersionsOnFinish && IndexType.isPosting(spec.indexType)
                    );
                    slots.add(slot);
                    slotDir = null;
                    writer = null;

                    slot.writer.setCommitMode(factory.commitMode);
                    if (spec.indexType == IndexType.BITMAP) {
                        slot.writer.of(
                                slot.partitionDir.trimTo(slot.partitionDirLen),
                                spec.columnName,
                                spec.columnNameTxn,
                                spec.bitmapBlockCapacity
                        );
                    } else {
                        final PostingIndexWriter posting = (PostingIndexWriter) slot.writer;
                        posting.of(
                                slot.partitionDir.trimTo(slot.partitionDirLen),
                                spec.columnName,
                                spec.columnNameTxn,
                                true
                        );
                        posting.setNextTxnAtSeal(factory.txnAtSeal);
                        if (!isSingleShot && spec.hasCovering()) {
                            posting.enableCoverStreaming();
                        }
                    }
                    slot.partitionDir.trimTo(slot.partitionDirLen);
                } catch (Throwable th) {
                    Misc.free(writer);
                    Misc.free(slotDir);
                    throw th;
                }
            }
        } catch (Throwable th) {
            closeResourcesQuietly();
            throw th;
        }
    }

    /**
     * Aborts the partition index build and closes all opened index writers without sealing.
     * Idempotent. Safe to call after an exception or before deleting a staging directory.
     */
    public void abort() {
        isAborted = true;
        closeResourcesQuietly();
    }

    /**
     * Closes all open resources. Idempotent.
     */
    @Override
    public void close() {
        closeResourcesQuietly();
    }

    /**
     * Finalizes all indexed columns of this partition: updates {@code maxValue}, seals streaming
     * posting indexes, syncs under the configured commit mode, closes all writers, and prunes
     * superseded posting generations when {@code pruneVersionsOnFinish} is enabled.
     *
     * @param totalRowCount total row count of the partition (may be 0 for an empty partition)
     */
    public void finish(long totalRowCount) {
        if (isFinished) {
            return;
        }
        if (isAborted || isClosed) {
            throw CairoException.critical(0).put("cannot finish an aborted or closed PartitionIndexStreamBuilder");
        }
        if (totalRowCount < 0) {
            abort();
            throw CairoException.critical(0).put("negative partition row count [totalRowCount=").put(totalRowCount).put(']');
        }
        try {
            for (int i = 0, n = slots.size(); i < n; i++) {
                finishSlot(slots.getQuick(i), totalRowCount);
            }
            isFinished = true;
        } catch (Throwable th) {
            isAborted = true;
            closeResourcesQuietly();
            throw th;
        } finally {
            closeResourcesQuietly();
        }
    }

    /**
     * Thread-safe per-column variant of {@link #finish(long)}. Safe to invoke concurrently across
     * worker threads for distinct {@code builderIdx} values in {@code [0, factory.getBuilderCount())}.
     * On failure, closes only this column slot's writer and marks the builder aborted without
     * touching sibling slots; the caller must still call {@link #close()} or {@link #abort()}
     * after the parallel barrier completes.
     *
     * @param builderIdx    indexed column slot in {@code [0, factory.getBuilderCount())}
     * @param totalRowCount total row count of the partition (may be 0 for an empty partition)
     */
    public void finishForColumn(int builderIdx, long totalRowCount) {
        final ColumnSlot slot = getSlotChecked(builderIdx);
        if (slot.isFinished) {
            return;
        }
        if (isAborted || isClosed || slot.isClosed) {
            throw CairoException.critical(0).put("cannot finish an aborted or closed PartitionIndexStreamBuilder");
        }
        if (totalRowCount < 0) {
            isAborted = true;
            slot.closeWriterQuietly();
            throw CairoException.critical(0).put("negative partition row count [totalRowCount=").put(totalRowCount).put(']');
        }
        try {
            finishSlot(slot, totalRowCount);
        } catch (Throwable th) {
            isAborted = true;
            slot.closeWriterQuietly();
            throw th;
        }
    }

    /**
     * Feeds one sorted batch of rows into all indexed columns of this partition.
     * <p>
     * {@code colDescAddr} points to an array of {@code descColCount * 5} native {@code long}s
     * (40 bytes per column, indexed by writer column index {@code 0..descColCount-1}):
     * {@code [dataAddr, auxAddr, dataSize, auxSize, colTop]}.
     */
    public void pushBatch(long rowOffset, int rowCount, long colDescAddr, int descColCount) {
        if (isClosed || isFinished || isAborted) {
            throw CairoException.critical(0).put("cannot push batch to a finished, aborted, or closed PartitionIndexStreamBuilder");
        }
        if (rowOffset < 0 || rowCount < 0 || descColCount < 0) {
            abort();
            throw CairoException.critical(0)
                    .put("invalid batch arguments [rowOffset=").put(rowOffset)
                    .put(", rowCount=").put(rowCount)
                    .put(", descColCount=").put(descColCount).put(']');
        }
        if (rowCount == 0) {
            return;
        }
        if (descColCount > 0 && colDescAddr == 0) {
            abort();
            throw CairoException.critical(0).put("null column descriptor address with non-zero descColCount");
        }
        if (isSingleShot && hasPushedSingleBatch) {
            abort();
            throw CairoException.critical(0).put("single-shot PartitionIndexStreamBuilder only accepts one batch");
        }

        try {
            if (isSingleShot) {
                hasPushedSingleBatch = true;
            }
            for (int i = 0, n = slots.size(); i < n; i++) {
                final ColumnSlot slot = slots.getQuick(i);
                if (isSingleShot && slot.hasPushedSingleBatch) {
                    throw CairoException.critical(0).put("single-shot PartitionIndexStreamBuilder only accepts one batch");
                }
                if (isSingleShot) {
                    slot.hasPushedSingleBatch = true;
                }
                pushBatchSlot(slot, rowOffset, rowCount, colDescAddr, descColCount);
            }
        } catch (Throwable th) {
            isAborted = true;
            closeResourcesQuietly();
            throw th;
        }
    }

    /**
     * Thread-safe per-column variant of {@link #pushBatch(long, int, long, int)}. Safe to invoke
     * concurrently across worker threads for distinct {@code builderIdx} values in
     * {@code [0, factory.getBuilderCount())} reading from an immutable {@code colDescAddr}.
     * On failure, closes only this column slot's writer and marks the builder aborted without
     * touching sibling slots; the caller must still call {@link #close()} or {@link #abort()}
     * after the parallel barrier completes.
     */
    public void pushBatchForColumn(int builderIdx, long rowOffset, int rowCount, long colDescAddr, int descColCount) {
        final ColumnSlot slot = getSlotChecked(builderIdx);
        if (isClosed || isFinished || isAborted) {
            throw CairoException.critical(0).put("cannot push batch to a finished, aborted, or closed PartitionIndexStreamBuilder");
        }
        if (slot.isFinished || slot.isClosed) {
            throw CairoException.critical(0)
                    .put("cannot push batch to a finished or closed index column slot [builderIdx=").put(builderIdx).put(']');
        }
        if (rowOffset < 0 || rowCount < 0 || descColCount < 0) {
            isAborted = true;
            slot.closeWriterQuietly();
            throw CairoException.critical(0)
                    .put("invalid batch arguments [rowOffset=").put(rowOffset)
                    .put(", rowCount=").put(rowCount)
                    .put(", descColCount=").put(descColCount).put(']');
        }
        if (rowCount == 0) {
            return;
        }
        if (descColCount > 0 && colDescAddr == 0) {
            isAborted = true;
            slot.closeWriterQuietly();
            throw CairoException.critical(0).put("null column descriptor address with non-zero descColCount");
        }
        if (isSingleShot && slot.hasPushedSingleBatch) {
            isAborted = true;
            slot.closeWriterQuietly();
            throw CairoException.critical(0).put("single-shot PartitionIndexStreamBuilder only accepts one batch");
        }

        try {
            if (isSingleShot) {
                slot.hasPushedSingleBatch = true;
            }
            pushBatchSlot(slot, rowOffset, rowCount, colDescAddr, descColCount);
        } catch (Throwable th) {
            isAborted = true;
            slot.closeWriterQuietly();
            throw th;
        }
    }

    private static boolean addIndexedRows(
            IndexWriter writer,
            IndexSpec spec,
            long rowOffset,
            long rowCount,
            long colDescAddr,
            int descColCount
    ) {
        final long endRow = rowOffset + rowCount;
        final long startRow = Math.max(rowOffset, spec.indexColumnTop);
        if (startRow >= endRow) {
            return false;
        }

        final long dataAddr;
        final long dataSize;
        final long batchColTop;
        if (colDescAddr != 0 && spec.writerColIdx < descColCount) {
            final long base = colDescAddr + (long) spec.writerColIdx * COL_DESC_STRIDE_BYTES;
            dataAddr = Unsafe.getLong(base + COL_DESC_OFFSET_DATA_ADDR);
            dataSize = Unsafe.getLong(base + COL_DESC_OFFSET_DATA_SIZE);
            batchColTop = Unsafe.getLong(base + COL_DESC_OFFSET_COL_TOP);
        } else {
            dataAddr = 0;
            dataSize = 0;
            batchColTop = Long.MAX_VALUE;
        }

        if (dataAddr == 0 || dataSize == 0 || batchColTop < 0 || batchColTop == Long.MAX_VALUE || batchColTop >= endRow) {
            for (long r = startRow; r < endRow; r++) {
                writer.add(0, r);
            }
            return true;
        }

        if (startRow < batchColTop) {
            for (long r = startRow; r < batchColTop; r++) {
                writer.add(0, r);
            }
        }

        final long dataStartRow = Math.max(startRow, batchColTop);
        final long elemCount = endRow - batchColTop;
        final long neededBytes = elemCount * Integer.BYTES;
        if (neededBytes > dataSize) {
            throw CairoException.critical(0)
                    .put("indexed symbol buffer too small [column=").put(spec.columnName)
                    .put(", neededBytes=").put(neededBytes)
                    .put(", dataSize=").put(dataSize).put(']');
        }

        long p = dataAddr + ((dataStartRow - batchColTop) << 2);
        for (long r = dataStartRow; r < endRow; r++, p += Integer.BYTES) {
            writer.add(TableUtils.toIndexKey(Unsafe.getInt(p)), r);
        }
        return true;
    }

    private static void bindCoveringColumns(
            IndexSpec spec,
            long colDescAddr,
            int descColCount,
            LongList coverAddrs,
            LongList coverAuxAddrs,
            LongList coverSizes,
            LongList coverAuxSizes,
            LongList coverTops
    ) {
        final int coverCount = spec.getCoverCount();
        coverAddrs.setAll(coverCount, 0L);
        coverAuxAddrs.setAll(coverCount, 0L);
        coverSizes.setAll(coverCount, 0L);
        coverAuxSizes.setAll(coverCount, 0L);
        coverTops.setAll(coverCount, 0L);

        for (int s = 0; s < coverCount; s++) {
            final int wIdx = spec.coveringCols.getQuick(s);
            if (wIdx < 0) {
                continue;
            }
            final int colType = spec.coveredTypes.getQuick(s);
            if (colType <= 0 || colDescAddr == 0 || wIdx >= descColCount) {
                coverTops.setQuick(s, Long.MAX_VALUE);
                continue;
            }
            final long base = colDescAddr + (long) wIdx * COL_DESC_STRIDE_BYTES;
            final long dataAddr = Unsafe.getLong(base + COL_DESC_OFFSET_DATA_ADDR);
            final long auxAddr = Unsafe.getLong(base + COL_DESC_OFFSET_AUX_ADDR);
            final long dataSize = Unsafe.getLong(base + COL_DESC_OFFSET_DATA_SIZE);
            final long auxSize = Unsafe.getLong(base + COL_DESC_OFFSET_AUX_SIZE);
            final long colTop = Unsafe.getLong(base + COL_DESC_OFFSET_COL_TOP);

            final boolean isVar = ColumnType.isVarSize(colType);
            final boolean isMissing = colTop < 0 || colTop == Long.MAX_VALUE || (isVar ? auxAddr == 0 : dataAddr == 0);
            if (isMissing) {
                coverTops.setQuick(s, Long.MAX_VALUE);
            } else {
                coverAddrs.setQuick(s, dataAddr);
                coverAuxAddrs.setQuick(s, auxAddr);
                coverSizes.setQuick(s, dataSize);
                coverAuxSizes.setQuick(s, auxSize);
                coverTops.setQuick(s, PostingIndexUtils.coveredColumnTop(colTop));
            }
        }
    }

    private static void rebuildCoveringSidecars(
            PostingIndexWriter posting,
            IndexSpec spec,
            long colDescAddr,
            int descColCount,
            int designatedTimestampWriterIdx,
            long txnAtSeal,
            LongList coverAddrs,
            LongList coverAuxAddrs,
            LongList coverSizes,
            LongList coverAuxSizes,
            LongList coverTops
    ) {
        bindCoveringColumns(
                spec,
                colDescAddr,
                descColCount,
                coverAddrs,
                coverAuxAddrs,
                coverSizes,
                coverAuxSizes,
                coverTops
        );
        posting.configureCovering(
                coverAddrs,
                coverAuxAddrs,
                coverTops,
                spec.coveredShifts,
                spec.coveringCols,
                spec.coveredTypes,
                spec.getCoverCount(),
                designatedTimestampWriterIdx
        );
        posting.setCoveredColumnNameTxns(spec.coveredColumnNameTxns);
        posting.setCoveredColumnAddrSizes(coverSizes, coverAuxSizes);
        try {
            posting.setNextTxnAtSeal(txnAtSeal);
            posting.rebuildSidecars();
        } finally {
            posting.releaseCoveredColumnReadMappings();
        }
    }

    private void closeResourcesQuietly() {
        isClosed = true;
        for (int i = 0, n = slots.size(); i < n; i++) {
            slots.getQuick(i).closeAllQuietly();
        }
    }

    private void finishSlot(ColumnSlot slot, long totalRowCount) {
        if (slot.isFinished) {
            return;
        }
        final IndexWriter writer = slot.writer;
        if (writer == null) {
            slot.isFinished = true;
            return;
        }
        final IndexSpec spec = slot.spec;
        if (spec.indexType == IndexType.BITMAP) {
            if (totalRowCount > 0) {
                writer.setMaxValue(totalRowCount - 1L);
            }
            writer.commit();
            Misc.free(writer);
            slot.writer = null;
        } else {
            final PostingIndexWriter posting = (PostingIndexWriter) writer;
            if (totalRowCount > 0 && posting.getMaxValue() < totalRowCount - 1L) {
                posting.setMaxValue(totalRowCount - 1L);
            }
            if (!isSingleShot) {
                posting.setNextTxnAtSeal(factory.txnAtSeal);
                posting.seal();
            }
            if (CommitMode.appliesColumnSync(factory.commitMode)) {
                posting.sync(factory.commitMode == CommitMode.ASYNC);
            }
            Misc.free(posting);
            slot.writer = null;
            if (slot.pruner != null && slot.partitionDir != null) {
                slot.pruner.prune(factory.ff, slot.partitionDir, slot.partitionDirLen, spec.columnName, spec.columnNameTxn);
            }
        }
        slot.isFinished = true;
    }

    private ColumnSlot getSlotChecked(int builderIdx) {
        if (builderIdx < 0 || builderIdx >= slots.size()) {
            throw CairoException.critical(0)
                    .put("invalid index builder slot [builderIdx=").put(builderIdx)
                    .put(", count=").put(slots.size()).put(']');
        }
        return slots.getQuick(builderIdx);
    }

    private void pushBatchSlot(ColumnSlot slot, long rowOffset, int rowCount, long colDescAddr, int descColCount) {
        final IndexWriter writer = slot.writer;
        if (writer == null) {
            return;
        }
        final IndexSpec spec = slot.spec;
        if (spec.indexType == IndexType.BITMAP) {
            addIndexedRows(writer, spec, rowOffset, rowCount, colDescAddr, descColCount);
        } else if (isSingleShot) {
            final PostingIndexWriter posting = (PostingIndexWriter) writer;
            final boolean hasAddedRows = addIndexedRows(posting, spec, rowOffset, rowCount, colDescAddr, descColCount);
            if (hasAddedRows) {
                posting.setMaxValue(rowOffset + rowCount - 1L);
                posting.commitDense();
                if (spec.hasCovering()) {
                    rebuildCoveringSidecars(
                            posting,
                            spec,
                            colDescAddr,
                            descColCount,
                            factory.designatedTimestampWriterIdx,
                            factory.txnAtSeal,
                            slot.coverAddrs,
                            slot.coverAuxAddrs,
                            slot.coverSizes,
                            slot.coverAuxSizes,
                            slot.coverTops
                    );
                }
            }
        } else {
            final PostingIndexWriter posting = (PostingIndexWriter) writer;
            if (spec.hasCovering()) {
                bindCoveringColumns(
                        spec,
                        colDescAddr,
                        descColCount,
                        slot.coverAddrs,
                        slot.coverAuxAddrs,
                        slot.coverSizes,
                        slot.coverAuxSizes,
                        slot.coverTops
                );
                posting.configureCovering(
                        slot.coverAddrs,
                        slot.coverAuxAddrs,
                        slot.coverTops,
                        spec.coveredShifts,
                        spec.coveringCols,
                        spec.coveredTypes,
                        spec.getCoverCount(),
                        factory.designatedTimestampWriterIdx
                );
                posting.setCoveredColumnNameTxns(spec.coveredColumnNameTxns);
                posting.setCoveredColumnAddrSizes(slot.coverSizes, slot.coverAuxSizes);
                try {
                    final boolean hasAddedRows = addIndexedRows(posting, spec, rowOffset, rowCount, colDescAddr, descColCount);
                    if (hasAddedRows) {
                        posting.setNextTxnAtSeal(factory.txnAtSeal);
                        posting.commit();
                    }
                } finally {
                    posting.releaseCoveredColumnReadMappings();
                }
            } else {
                final boolean hasAddedRows = addIndexedRows(posting, spec, rowOffset, rowCount, colDescAddr, descColCount);
                if (hasAddedRows) {
                    posting.setNextTxnAtSeal(factory.txnAtSeal);
                    posting.commit();
                }
            }
        }
    }

    /**
     * Immutable, thread-safe schema snapshot factory constructed once per bulk job or table
     * snapshot and shared across Java worker threads.
     */
    public static final class Factory {
        private final ObjList<String> colNames;
        private final long[] colNameTxns;
        private final long[] colTops;
        private final int[] colTypes;
        private final int commitMode;
        private final CairoConfiguration configuration;
        private final int designatedTimestampWriterIdx;
        private final FilesFacade ff;
        private final boolean hasCoveringIndex;
        private final ObjList<IndexSpec> indexedCols;
        private final boolean isDesignatedTimestampCovered;
        private final boolean isPruneVersionsOnFinish;
        private final boolean[] referencedCols;
        private final int tableColCount;
        private final long txnAtSeal;

        private Factory(
                CairoConfiguration configuration,
                int tableColCount,
                int designatedTimestampWriterIdx,
                ObjList<String> colNames,
                int[] colTypes,
                long[] colNameTxns,
                long[] colTops,
                ObjList<IndexSpec> indexedCols,
                boolean[] referencedCols,
                boolean hasCoveringIndex,
                boolean isDesignatedTimestampCovered,
                long txnAtSeal,
                int commitMode,
                boolean pruneVersionsOnFinish
        ) {
            this.configuration = configuration;
            this.ff = configuration.getFilesFacade();
            this.tableColCount = tableColCount;
            this.designatedTimestampWriterIdx = designatedTimestampWriterIdx;
            this.colNames = colNames;
            this.colTypes = colTypes;
            this.colNameTxns = colNameTxns;
            this.colTops = colTops;
            this.indexedCols = indexedCols;
            this.referencedCols = referencedCols;
            this.hasCoveringIndex = hasCoveringIndex;
            this.isDesignatedTimestampCovered = isDesignatedTimestampCovered;
            this.txnAtSeal = txnAtSeal;
            this.commitMode = commitMode;
            this.isPruneVersionsOnFinish = pruneVersionsOnFinish;
        }

        public static Factory create(
                CairoConfiguration configuration,
                RecordMetadata metadata,
                @Nullable long[] colNameTxns,
                long txnAtSeal,
                int commitMode,
                boolean pruneVersionsOnFinish
        ) {
            return create(configuration, metadata, colNameTxns, null, txnAtSeal, commitMode, pruneVersionsOnFinish, null);
        }

        public static Factory create(
                CairoConfiguration configuration,
                RecordMetadata metadata,
                @Nullable long[] colNameTxns,
                @Nullable long[] colTops,
                long txnAtSeal,
                int commitMode,
                boolean pruneVersionsOnFinish,
                @Nullable IntList onlyWriterIndices
        ) {
            final int metaColCount = metadata.getColumnCount();
            int maxWriterIdx = -1;
            for (int i = 0; i < metaColCount; i++) {
                final int rawW = metadata.getWriterIndex(i);
                final int wIdx = rawW >= 0 ? rawW : i;
                if (wIdx > maxWriterIdx) {
                    maxWriterIdx = wIdx;
                }
            }
            final int tableColCount = maxWriterIdx + 1;
            final ObjList<String> colNames = new ObjList<>(tableColCount);
            colNames.setPos(tableColCount);
            final int[] colTypes = new int[tableColCount];
            final long[] resolvedTxns = new long[tableColCount];
            final long[] resolvedTops = new long[tableColCount];
            for (int c = 0; c < tableColCount; c++) {
                resolvedTxns[c] = TableUtils.COLUMN_NAME_TXN_NONE;
            }

            final int tsIdx = metadata.getTimestampIndex();
            final int designatedTsWriterIdx;
            if (tsIdx >= 0 && tsIdx < metaColCount) {
                final int rawTsW = metadata.getWriterIndex(tsIdx);
                designatedTsWriterIdx = rawTsW >= 0 ? rawTsW : tsIdx;
            } else {
                designatedTsWriterIdx = -1;
            }

            for (int i = 0; i < metaColCount; i++) {
                final int colType = metadata.getColumnType(i);
                if (colType <= 0) {
                    continue;
                }
                final int rawW = metadata.getWriterIndex(i);
                final int wIdx = rawW >= 0 ? rawW : i;
                colNames.setQuick(wIdx, metadata.getColumnName(i));
                colTypes[wIdx] = colType;
                if (colNameTxns != null && wIdx < colNameTxns.length) {
                    resolvedTxns[wIdx] = colNameTxns[wIdx];
                }
                if (colTops != null && wIdx < colTops.length) {
                    resolvedTops[wIdx] = colTops[wIdx];
                }
            }

            final ObjList<IndexSpec> indexedCols = new ObjList<>();
            final boolean[] referencedCols = new boolean[tableColCount];
            boolean hasCovering = false;
            boolean isDesignatedTsCovered = false;

            for (int i = 0; i < metaColCount; i++) {
                final int colType = metadata.getColumnType(i);
                if (colType <= 0 || !ColumnType.isSymbol(colType) || !metadata.isColumnIndexed(i)) {
                    continue;
                }
                final int rawW = metadata.getWriterIndex(i);
                final int wIdx = rawW >= 0 ? rawW : i;
                if (onlyWriterIndices != null && onlyWriterIndices.indexOf(wIdx, 0, onlyWriterIndices.size()) < 0) {
                    continue;
                }
                final byte indexType = metadata.getColumnIndexType(i);
                final int rawCap = metadata.getIndexValueBlockCapacity(i);
                final int bitmapCap = rawCap > 1
                        ? Numbers.ceilPow2(rawCap)
                        : Numbers.ceilPow2(Math.max(2, configuration.getIndexValueBlockSize()));

                referencedCols[wIdx] = true;

                IntList coveringCols = null;
                LongList coveredNameTxns = null;
                IntList coveredTypes = null;
                IntList coveredShifts = null;
                final IntList rawCovering = IndexType.isPosting(indexType)
                        ? metadata.getColumnMetadata(i).getCoveringColumnIndices()
                        : null;
                if (rawCovering != null && rawCovering.size() > 0) {
                    hasCovering = true;
                    final int coverCount = rawCovering.size();
                    coveringCols = new IntList(coverCount);
                    coveredNameTxns = new LongList(coverCount);
                    coveredTypes = new IntList(coverCount);
                    coveredShifts = new IntList(coverCount);
                    for (int s = 0; s < coverCount; s++) {
                        final int covW = rawCovering.getQuick(s);
                        if (covW < 0 || covW >= tableColCount || colTypes[covW] <= 0) {
                            coveringCols.add(-1);
                            coveredNameTxns.add(TableUtils.COLUMN_NAME_TXN_NONE);
                            coveredTypes.add(-1);
                            coveredShifts.add(0);
                        } else {
                            final int covType = colTypes[covW];
                            coveringCols.add(covW);
                            coveredNameTxns.add(resolvedTxns[covW]);
                            coveredTypes.add(covType);
                            coveredShifts.add(ColumnType.isVarSize(covType) ? -1 : ColumnType.pow2SizeOf(covType));
                            referencedCols[covW] = true;
                            if (covW == designatedTsWriterIdx) {
                                isDesignatedTsCovered = true;
                            }
                        }
                    }
                }

                indexedCols.add(new IndexSpec(
                        wIdx,
                        metadata.getColumnName(i),
                        indexType,
                        bitmapCap,
                        resolvedTxns[wIdx],
                        resolvedTops[wIdx],
                        coveringCols,
                        coveredNameTxns,
                        coveredTypes,
                        coveredShifts
                ));
            }

            return new Factory(
                    configuration,
                    tableColCount,
                    designatedTsWriterIdx,
                    colNames,
                    colTypes,
                    resolvedTxns,
                    resolvedTops,
                    indexedCols,
                    referencedCols,
                    hasCovering,
                    isDesignatedTsCovered,
                    txnAtSeal,
                    commitMode,
                    pruneVersionsOnFinish
            );
        }

        /**
         * Maps only indexed and live covered {@code <col>.d}/{@code <col>.i} files from
         * {@code partitionDir}, runs the single-shot dense build for all indexed columns, and
         * unmaps all files cleanly.
         */
        public void buildNativePartitionFromDisk(LPSZ partitionDir, long rowCount) {
            buildNativePartitionFromDisk((Utf8Sequence) partitionDir, rowCount);
        }

        public void buildNativePartitionFromDisk(Path partitionDir, long rowCount) {
            buildNativePartitionFromDisk((Utf8Sequence) partitionDir, rowCount);
        }

        /**
         * Single-shot dense fast-path entrypoint: builds all indexed columns directly from
         * borrowed columnar pointers.
         */
        public void buildSingleBatch(LPSZ partitionDir, long rowCount, long colDescAddr, int descColCount) {
            buildSingleBatch((Utf8Sequence) partitionDir, rowCount, colDescAddr, descColCount);
        }

        public void buildSingleBatch(Path partitionDir, long rowCount, long colDescAddr, int descColCount) {
            buildSingleBatch((Utf8Sequence) partitionDir, rowCount, colDescAddr, descColCount);
        }

        /**
         * Thread-safe per-column single-shot dense entrypoint: builds index files for ONE
         * indexed column slot {@code builderIdx} in {@code [0, getBuilderCount())}.
         * <p>
         * Uses only stack-local scratch state ({@link Path}, {@link IndexWriter}, covering lists,
         * and {@link SupersededFilePruner}), so concurrent calls with distinct {@code builderIdx}
         * values over an immutable {@code partitionDir} and {@code colDescAddr} have zero shared
         * mutable state.
         */
        public void buildSingleBatchForColumn(
                int builderIdx,
                LPSZ partitionDir,
                long rowCount,
                long colDescAddr,
                int descColCount
        ) {
            buildSingleBatchForColumn(builderIdx, (Utf8Sequence) partitionDir, rowCount, colDescAddr, descColCount);
        }

        public void buildSingleBatchForColumn(
                int builderIdx,
                Path partitionDir,
                long rowCount,
                long colDescAddr,
                int descColCount
        ) {
            buildSingleBatchForColumn(builderIdx, (Utf8Sequence) partitionDir, rowCount, colDescAddr, descColCount);
        }

        /**
         * Number of indexed symbol column slots managed by this factory (valid range for
         * {@code builderIdx} in per-column parallel methods).
         */
        public int getBuilderCount() {
            return indexedCols.size();
        }

        public int getEffectiveCommitMode() {
            return commitMode;
        }

        public int getDesignatedTimestampWriterIdx() {
            return designatedTimestampWriterIdx;
        }

        public IndexSpec getIndexSpec(int index) {
            return indexedCols.getQuick(index);
        }

        public int getIndexedColumnCount() {
            return indexedCols.size();
        }

        public int getTableColCount() {
            return tableColCount;
        }

        public long getTxnAtSeal() {
            return txnAtSeal;
        }

        public boolean hasCoveringIndex() {
            return hasCoveringIndex;
        }

        public boolean hasIndexedColumns() {
            return indexedCols.size() > 0;
        }

        public boolean isColumnReferenced(int writerColIdx) {
            return writerColIdx >= 0 && writerColIdx < referencedCols.length && referencedCols[writerColIdx];
        }

        public boolean isDesignatedTimestampCovered() {
            return isDesignatedTimestampCovered;
        }

        public boolean isPruneVersionsOnFinish() {
            return isPruneVersionsOnFinish;
        }

        /**
         * Opens a partition-scoped builder for either single-shot dense or multi-batch streaming
         * index construction.
         */
        public PartitionIndexStreamBuilder openPartition(LPSZ partitionDir, boolean isSingleShot) {
            return new PartitionIndexStreamBuilder(this, partitionDir, isSingleShot);
        }

        public PartitionIndexStreamBuilder openPartition(Path partitionDir, boolean isSingleShot) {
            return new PartitionIndexStreamBuilder(this, partitionDir, isSingleShot);
        }

        private static void validateSingleBatchArgs(long rowCount, long colDescAddr, int descColCount) {
            if (rowCount < 0 || descColCount < 0) {
                throw CairoException.critical(0)
                        .put("invalid single-batch arguments [rowCount=").put(rowCount)
                        .put(", descColCount=").put(descColCount).put(']');
            }
            if (rowCount > 0 && descColCount > 0 && colDescAddr == 0) {
                throw CairoException.critical(0).put("null column descriptor address with non-zero descColCount");
            }
        }

        private void buildNativePartitionFromDisk(Utf8Sequence partitionDir, long rowCount) {
            try (Path dir = new Path()) {
                dir.of(partitionDir);
                buildNativePartitionFromDiskInternal(dir, rowCount);
            }
        }

        private void buildSingleBatch(Utf8Sequence partitionDir, long rowCount, long colDescAddr, int descColCount) {
            try (Path dir = new Path()) {
                dir.of(partitionDir);
                buildSingleBatchInternal(dir, rowCount, colDescAddr, descColCount);
            }
        }

        private void buildSingleBatchForColumn(
                int builderIdx,
                Utf8Sequence partitionDir,
                long rowCount,
                long colDescAddr,
                int descColCount
        ) {
            if (builderIdx < 0 || builderIdx >= indexedCols.size()) {
                throw CairoException.critical(0)
                        .put("invalid index builder slot [builderIdx=").put(builderIdx)
                        .put(", count=").put(indexedCols.size()).put(']');
            }
            validateSingleBatchArgs(rowCount, colDescAddr, descColCount);

            final IndexSpec spec = indexedCols.getQuick(builderIdx);
            final boolean isCovering = spec.hasCovering();
            final LongList coverAddrs = isCovering ? new LongList(spec.getCoverCount()) : null;
            final LongList coverAuxAddrs = isCovering ? new LongList(spec.getCoverCount()) : null;
            final LongList coverSizes = isCovering ? new LongList(spec.getCoverCount()) : null;
            final LongList coverAuxSizes = isCovering ? new LongList(spec.getCoverCount()) : null;
            final LongList coverTops = isCovering ? new LongList(spec.getCoverCount()) : null;
            final SupersededFilePruner pruner = isPruneVersionsOnFinish && IndexType.isPosting(spec.indexType)
                    ? new SupersededFilePruner()
                    : null;

            try (Path dir = new Path()) {
                dir.of(partitionDir);
                final int dirLen = dir.size();
                buildSingleColumn(
                        dir,
                        dirLen,
                        spec,
                        rowCount,
                        colDescAddr,
                        descColCount,
                        coverAddrs,
                        coverAuxAddrs,
                        coverSizes,
                        coverAuxSizes,
                        coverTops,
                        pruner
                );
            }
        }

        private void buildNativePartitionFromDiskInternal(Path dir, long rowCount) {
            if (indexedCols.size() == 0) {
                return;
            }
            if (rowCount < 0) {
                throw CairoException.critical(0).put("negative partition row count [rowCount=").put(rowCount).put(']');
            }
            if (rowCount == 0) {
                buildSingleBatchInternal(dir, 0L, 0L, 0);
                return;
            }

            final int dirLen = dir.size();
            final long colDescBytes = (long) Math.max(tableColCount, 1) * COL_DESC_STRIDE_BYTES;
            final long colDescAddr = Unsafe.malloc(colDescBytes, MemoryTag.NATIVE_DEFAULT);
            final LongList mappedAddrs = new LongList(Math.max(tableColCount * 2, 4));
            final LongList mappedSizes = new LongList(Math.max(tableColCount * 2, 4));
            try {
                for (int c = 0; c < tableColCount; c++) {
                    final long base = colDescAddr + (long) c * COL_DESC_STRIDE_BYTES;
                    Unsafe.putLong(base + COL_DESC_OFFSET_DATA_ADDR, 0L);
                    Unsafe.putLong(base + COL_DESC_OFFSET_AUX_ADDR, 0L);
                    Unsafe.putLong(base + COL_DESC_OFFSET_DATA_SIZE, 0L);
                    Unsafe.putLong(base + COL_DESC_OFFSET_AUX_SIZE, 0L);
                    Unsafe.putLong(base + COL_DESC_OFFSET_COL_TOP, Long.MAX_VALUE);
                }

                for (int c = 0; c < tableColCount; c++) {
                    if (!referencedCols[c] || colTypes[c] <= 0) {
                        continue;
                    }
                    final String colName = colNames.getQuick(c);
                    if (colName == null) {
                        continue;
                    }
                    final long colTop = colTops[c];
                    if (colTop < 0 || colTop >= rowCount) {
                        continue;
                    }
                    final int colType = colTypes[c];
                    final long nameTxn = colNameTxns[c];
                    final long base = colDescAddr + (long) c * COL_DESC_STRIDE_BYTES;

                    final long dataAddr = mapColumnFileIfPresent(
                            TableUtils.dFile(dir.trimTo(dirLen), colName, nameTxn),
                            base + COL_DESC_OFFSET_DATA_SIZE,
                            mappedAddrs,
                            mappedSizes
                    );
                    Unsafe.putLong(base + COL_DESC_OFFSET_DATA_ADDR, dataAddr);

                    long auxAddr = 0;
                    if (ColumnType.isVarSize(colType)) {
                        auxAddr = mapColumnFileIfPresent(
                                TableUtils.iFile(dir.trimTo(dirLen), colName, nameTxn),
                                base + COL_DESC_OFFSET_AUX_SIZE,
                                mappedAddrs,
                                mappedSizes
                        );
                        Unsafe.putLong(base + COL_DESC_OFFSET_AUX_ADDR, auxAddr);
                    }
                    dir.trimTo(dirLen);

                    final boolean hasMapped = ColumnType.isVarSize(colType) ? auxAddr != 0 : dataAddr != 0;
                    if (hasMapped) {
                        Unsafe.putLong(base + COL_DESC_OFFSET_COL_TOP, colTop);
                    }
                }

                buildSingleBatchInternal(dir.trimTo(dirLen), rowCount, colDescAddr, tableColCount);
            } finally {
                for (int i = 0, n = mappedAddrs.size(); i < n; i++) {
                    final long addr = mappedAddrs.getQuick(i);
                    if (addr != 0) {
                        ff.munmap(addr, mappedSizes.getQuick(i), MemoryTag.MMAP_DEFAULT);
                    }
                }
                Unsafe.free(colDescAddr, colDescBytes, MemoryTag.NATIVE_DEFAULT);
                dir.trimTo(dirLen);
            }
        }

        private void buildSingleBatchInternal(Path dir, long rowCount, long colDescAddr, int descColCount) {
            final int specCount = indexedCols.size();
            if (specCount == 0) {
                return;
            }
            validateSingleBatchArgs(rowCount, colDescAddr, descColCount);

            final int dirLen = dir.size();
            final LongList coverAddrs = hasCoveringIndex ? new LongList() : null;
            final LongList coverAuxAddrs = hasCoveringIndex ? new LongList() : null;
            final LongList coverSizes = hasCoveringIndex ? new LongList() : null;
            final LongList coverAuxSizes = hasCoveringIndex ? new LongList() : null;
            final LongList coverTops = hasCoveringIndex ? new LongList() : null;
            final SupersededFilePruner pruner = isPruneVersionsOnFinish ? new SupersededFilePruner() : null;

            try {
                for (int i = 0; i < specCount; i++) {
                    buildSingleColumn(
                            dir,
                            dirLen,
                            indexedCols.getQuick(i),
                            rowCount,
                            colDescAddr,
                            descColCount,
                            coverAddrs,
                            coverAuxAddrs,
                            coverSizes,
                            coverAuxSizes,
                            coverTops,
                            pruner
                    );
                }
            } finally {
                dir.trimTo(dirLen);
            }
        }

        private void buildSingleColumn(
                Path dir,
                int dirLen,
                IndexSpec spec,
                long rowCount,
                long colDescAddr,
                int descColCount,
                @Nullable LongList coverAddrs,
                @Nullable LongList coverAuxAddrs,
                @Nullable LongList coverSizes,
                @Nullable LongList coverAuxSizes,
                @Nullable LongList coverTops,
                @Nullable SupersededFilePruner pruner
        ) {
            final IndexWriter writer = IndexFactory.createWriter(spec.indexType, configuration);
            boolean isBuilt = false;
            try {
                writer.setCommitMode(commitMode);
                if (spec.indexType == IndexType.BITMAP) {
                    writer.of(dir.trimTo(dirLen), spec.columnName, spec.columnNameTxn, spec.bitmapBlockCapacity);
                    if (rowCount > 0) {
                        addIndexedRows(writer, spec, 0L, rowCount, colDescAddr, descColCount);
                        writer.setMaxValue(rowCount - 1L);
                    }
                    writer.commit();
                } else {
                    final PostingIndexWriter posting = (PostingIndexWriter) writer;
                    posting.of(dir.trimTo(dirLen), spec.columnName, spec.columnNameTxn, true);
                    posting.setNextTxnAtSeal(txnAtSeal);
                    if (rowCount > 0) {
                        final boolean hasAddedRows = addIndexedRows(posting, spec, 0L, rowCount, colDescAddr, descColCount);
                        if (hasAddedRows) {
                            posting.setMaxValue(rowCount - 1L);
                            posting.commitDense();
                            if (spec.hasCovering()) {
                                rebuildCoveringSidecars(
                                        posting,
                                        spec,
                                        colDescAddr,
                                        descColCount,
                                        designatedTimestampWriterIdx,
                                        txnAtSeal,
                                        coverAddrs,
                                        coverAuxAddrs,
                                        coverSizes,
                                        coverAuxSizes,
                                        coverTops
                                );
                            }
                        }
                    }
                    if (CommitMode.appliesColumnSync(commitMode)) {
                        posting.sync(commitMode == CommitMode.ASYNC);
                    }
                }
                isBuilt = true;
            } finally {
                Misc.free(writer);
                dir.trimTo(dirLen);
            }
            if (isBuilt && pruner != null && IndexType.isPosting(spec.indexType)) {
                pruner.prune(ff, dir, dirLen, spec.columnName, spec.columnNameTxn);
            }
        }

        private long mapColumnFileIfPresent(
                LPSZ file,
                long outSizeAddr,
                LongList mappedAddrs,
                LongList mappedSizes
        ) {
            if (!ff.exists(file)) {
                return 0L;
            }
            final long fd = TableUtils.openRO(ff, file, LOG);
            try {
                final long size = ff.length(fd);
                if (size < 0) {
                    throw CairoException.critical(ff.errno())
                            .put("could not read column file size [path=").put(file).put(']');
                }
                if (size == 0) {
                    return 0L;
                }
                final long addr = TableUtils.mapRO(ff, fd, size, MemoryTag.MMAP_DEFAULT);
                mappedAddrs.add(addr);
                mappedSizes.add(size);
                Unsafe.putLong(outSizeAddr, size);
                return addr;
            } finally {
                ff.close(fd);
            }
        }
    }

    /**
     * Immutable index specification for one indexed {@code SYMBOL} column.
     */
    public static final class IndexSpec {
        private final int bitmapBlockCapacity;
        private final String columnName;
        private final long columnNameTxn;
        private final @Nullable LongList coveredColumnNameTxns;
        private final @Nullable IntList coveredShifts;
        private final @Nullable IntList coveredTypes;
        private final @Nullable IntList coveringCols;
        private final long indexColumnTop;
        private final byte indexType;
        private final int writerColIdx;

        IndexSpec(
                int writerColIdx,
                String columnName,
                byte indexType,
                int bitmapBlockCapacity,
                long columnNameTxn,
                long indexColumnTop,
                @Nullable IntList coveringCols,
                @Nullable LongList coveredColumnNameTxns,
                @Nullable IntList coveredTypes,
                @Nullable IntList coveredShifts
        ) {
            this.writerColIdx = writerColIdx;
            this.columnName = columnName;
            this.indexType = indexType;
            this.bitmapBlockCapacity = bitmapBlockCapacity;
            this.columnNameTxn = columnNameTxn;
            this.indexColumnTop = indexColumnTop;
            this.coveringCols = coveringCols;
            this.coveredColumnNameTxns = coveredColumnNameTxns;
            this.coveredTypes = coveredTypes;
            this.coveredShifts = coveredShifts;
        }

        public int getBitmapBlockCapacity() {
            return bitmapBlockCapacity;
        }

        public String getColumnName() {
            return columnName;
        }

        public long getColumnNameTxn() {
            return columnNameTxn;
        }

        public int getCoverCount() {
            return coveringCols != null ? coveringCols.size() : 0;
        }

        public @Nullable LongList getCoveredColumnNameTxns() {
            return coveredColumnNameTxns;
        }

        public @Nullable IntList getCoveredShifts() {
            return coveredShifts;
        }

        public @Nullable IntList getCoveredTypes() {
            return coveredTypes;
        }

        public @Nullable IntList getCoveringCols() {
            return coveringCols;
        }

        public long getIndexColumnTop() {
            return indexColumnTop;
        }

        public byte getIndexType() {
            return indexType;
        }

        public int getWriterColIdx() {
            return writerColIdx;
        }

        public boolean hasCovering() {
            return coveringCols != null && coveringCols.size() > 0;
        }
    }

    /**
     * Per-indexed-column isolated mutable state so {@link #pushBatchForColumn} and
     * {@link #finishForColumn} can execute concurrently across distinct {@code builderIdx} slots
     * with zero shared mutable scratch buffers or {@link Path} instances.
     */
    private static final class ColumnSlot {
        final @Nullable LongList coverAddrs;
        final @Nullable LongList coverAuxAddrs;
        final @Nullable LongList coverAuxSizes;
        final @Nullable LongList coverSizes;
        final @Nullable LongList coverTops;
        final int partitionDirLen;
        final @Nullable SupersededFilePruner pruner;
        final IndexSpec spec;
        boolean hasPushedSingleBatch;
        boolean isClosed;
        boolean isFinished;
        @Nullable Path partitionDir;
        @Nullable IndexWriter writer;

        ColumnSlot(
                IndexSpec spec,
                Path partitionDir,
                IndexWriter writer,
                boolean needPruner
        ) {
            this.spec = spec;
            this.partitionDir = partitionDir;
            this.partitionDirLen = partitionDir.size();
            this.writer = writer;
            if (spec.hasCovering()) {
                final int coverCount = spec.getCoverCount();
                this.coverAddrs = new LongList(coverCount);
                this.coverAuxAddrs = new LongList(coverCount);
                this.coverSizes = new LongList(coverCount);
                this.coverAuxSizes = new LongList(coverCount);
                this.coverTops = new LongList(coverCount);
            } else {
                this.coverAddrs = null;
                this.coverAuxAddrs = null;
                this.coverSizes = null;
                this.coverAuxSizes = null;
                this.coverTops = null;
            }
            this.pruner = needPruner ? new SupersededFilePruner() : null;
        }

        void closeAllQuietly() {
            try {
                closeWriterQuietly();
            } finally {
                if (partitionDir != null) {
                    Misc.free(partitionDir);
                    partitionDir = null;
                }
            }
        }

        void closeWriterQuietly() {
            isClosed = true;
            final IndexWriter w = writer;
            if (w != null) {
                writer = null;
                try {
                    w.close();
                } catch (Throwable th) {
                    LOG.error().$("could not close index writer [error=").$(th).I$();
                }
            }
        }
    }

    private static final class SupersededFilePruner implements PostingIndexUtils.SealedFileVisitor {
        private CharSequence columnName;
        private long columnNameTxn;
        private Path dir;
        private int dirLen;
        private FilesFacade ff;
        private long liveSealTxn;

        @Override
        public void onCoverDataFile(int includeIdx, long coveredColumnNameTxn, long sealTxn) {
            if (sealTxn != liveSealTxn) {
                ff.removeQuiet(PostingIndexUtils.coverDataFileName(
                        dir.trimTo(dirLen),
                        columnName,
                        includeIdx,
                        columnNameTxn,
                        coveredColumnNameTxn,
                        sealTxn
                ));
                dir.trimTo(dirLen);
            }
        }

        @Override
        public void onValueFile(long sealTxn) {
            if (sealTxn != liveSealTxn) {
                ff.removeQuiet(PostingIndexUtils.valueFileName(
                        dir.trimTo(dirLen),
                        columnName,
                        columnNameTxn,
                        sealTxn
                ));
                dir.trimTo(dirLen);
            }
        }

        void prune(FilesFacade ff, Path dir, int dirLen, CharSequence columnName, long columnNameTxn) {
            try {
                liveSealTxn = PostingIndexUtils.readSealTxnFromKeyFile(
                        ff,
                        PostingIndexUtils.keyFileName(dir.trimTo(dirLen), columnName, columnNameTxn)
                );
                if (liveSealTxn < 0) {
                    return;
                }
                this.ff = ff;
                this.dir = dir;
                this.dirLen = dirLen;
                this.columnName = columnName;
                this.columnNameTxn = columnNameTxn;
                PostingIndexUtils.scanSealedFiles(ff, dir, dirLen, columnName, columnNameTxn, this);
            } finally {
                this.ff = null;
                this.dir = null;
                this.columnName = null;
                dir.trimTo(dirLen);
            }
        }
    }
}
