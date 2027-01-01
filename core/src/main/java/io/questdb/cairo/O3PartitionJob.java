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

package io.questdb.cairo;

import io.questdb.MessageBus;
import io.questdb.cairo.frm.FrameAlgebra;
import io.questdb.cairo.idx.IndexFactory;
import io.questdb.cairo.idx.IndexWriter;
import io.questdb.cairo.idx.PartitionIndexStreamBuilder;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.cairo.idx.PostingIndexWriter;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.cairo.frm.ColumnTopSink;
import io.questdb.cairo.frm.Frame;
import io.questdb.cairo.frm.FrameAlgebra;
import io.questdb.cairo.frm.FrameColumn;
import io.questdb.cairo.frm.file.CompositeFrameCache;
import io.questdb.cairo.frm.file.FrameFactory;
import io.questdb.cairo.frm.file.FrameImpl;
import io.questdb.cairo.vm.api.MemoryCR;
import io.questdb.cairo.wal.WalTxnClusterer;
import io.questdb.cairo.vm.api.MemoryMA;
import io.questdb.cairo.vm.api.MemoryOM;
import io.questdb.cairo.vm.api.MemoryR;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.griffin.engine.table.parquet.PartitionUpdater;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.AbstractQueueConsumerJob;
import io.questdb.mp.Sequence;
import io.questdb.std.CarrierLocal;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Mutable;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.ReadOnlyObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.tasks.O3OpenColumnTask;
import io.questdb.tasks.O3PartitionTask;

import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.io.Closeable;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;

import static io.questdb.cairo.O3OpenColumnJob.*;
import static io.questdb.cairo.TableUtils.*;
import static io.questdb.cairo.TableWriter.*;

public class O3PartitionJob extends AbstractQueueConsumerJob<O3PartitionTask> {
    // Default maximum rows per Parquet row group when configuration returns 0 (matching Rust sizing::DEFAULT_ROW_GROUP_SIZE).
    private static final int DEFAULT_PARQUET_ROW_GROUP_SIZE = 262_144;
    /**
     * Stride of the executor's result piece list: a piece's four longs, then the txn and time it last moved.
     */
    private static final int PIECES_STRIDE = 7;


    // Not final: tests swap in a guaranteed logger to assert on its messages.
    private static Log LOG = LogFactory.getLog(O3PartitionJob.class);
    // Bin cap for transaction clustering: the finest bin is a minute, widened when a partition's span
    // needs more bins than this.
    // Per-worker scratch for the composite plan; none of its lists outlive the call.
    private static final CarrierLocal<O3CompositeContext> COMPOSITE_CONTEXT =
            new CarrierLocal<>(O3CompositeContext::new);
    private static final CarrierLocal<O3ParquetMergeContext> PARQUET_MERGE_CONTEXT =
            new CarrierLocal<>(O3ParquetMergeContext::new);
    public static final Closeable THREAD_LOCAL_CLEANER = () -> {
        PARQUET_MERGE_CONTEXT.removeAndFree();
        COMPOSITE_CONTEXT.removeAndFree();
    };
    // High bit set on the column type signals the Rust parquet encoder that the symbol column contains no nulls, so it
    // can emit an all-ones RLE run for definition levels instead of checking each row.
    private static final int PARQUET_SYMBOL_NOT_NULL_HINT = Integer.MIN_VALUE;
    // Tells the Rust encoder that the designated-timestamp column's
    // primary_data is laid out as 16-byte (ts, rowId) merge-index entries
    // (timestamp at offset 0). Lets the encoder read timestamps in place
    // instead of pre-extracting a flat ts vector. Supported by all three
    // encodings used for Timestamp (Plain, DeltaBinaryPacked, RleDictionary),
    // so callers can set this unconditionally on the designated-timestamp
    // column regardless of the user-configured encoding.
    //
    // Mirrors COLUMN_TYPE_STRIDED_TIMESTAMP_16_BIT in
    // core/rust/qdbr/src/parquet_write/schema.rs - keep in sync.
    private static final int PARQUET_TIMESTAMP_STRIDED_16 = 0x4000_0000;

    public O3PartitionJob(MessageBus messageBus) {
        super(messageBus.getO3PartitionQueue(), messageBus.getO3PartitionSubSeq());
    }

    /**
     * Plans what this commit does to ONE COMPOSITE partition - the direct analogue of {@link #processParquetPartition},
     * with a piece playing the part of a row group.
     *
     * @return {@code plan}, for a fluent call at the use site
     */
    public static O3CompositeMergeStrategy.Plan processCompositePartition(
            Path pathToTable,
            int partitionIndex,
            long srcOooLo,
            long srcOooHi,
            long sortedTimestampsAddr,
            TableWriter tableWriter,
            PartitionGeometry geometry,
            @Nullable WalTxnClusterer clusterer,
            LongList boundsOut,
            LongList cutsOut,
            O3CompositeMergeStrategy.Plan plan,
            long replaceRangeTsLo,
            long replaceRangeTsHi
    ) {
        final TxReader txReader = tableWriter.getTxReader();
        final long partitionTimestamp = txReader.getPartitionTimestampByIndex(partitionIndex);
        final long srcNameTxn = txReader.getPartitionNameTxn(partitionIndex);
        // A multiple (2 by default) of the piece-count rule's target average piece size, so a pre-split cannot
        // on its own drive the partition past the piece cap effectiveMaxPieces() derives from that same number.
        // Saturated at Long.MAX_VALUE / 4, because the knob is allowed to be set high enough to turn the
        // piece-count rule off entirely, and computeCuts() doubles this again: an overflow would wrap negative
        // and turn the floor off with it.
        final CairoConfiguration configuration = tableWriter.getConfiguration();
        final long avgRowsPieceLim = configuration.getPartitionCompactionAvgRowsPieceLim();
        final int minPieceMultiple = configuration.getO3PartitionPreSplitMinPieceMultiple();
        final long minPieceRows = avgRowsPieceLim > Long.MAX_VALUE / 4 / minPieceMultiple
                ? Long.MAX_VALUE / 4
                : avgRowsPieceLim * minPieceMultiple;
        final FilesFacade ff = tableWriter.getFilesFacade();

        // Steps 1 and 2 read the designated-timestamp column only on a plain-bounds cache miss or when a cut runs.
        final long e = geometry.getE(partitionIndex);
        final long tsMapSize = e * Long.BYTES;
        final boolean wasNotComposite = !txReader.isPartitionComposite(partitionIndex);
        final CompositeFrameCache frameCache = tableWriter.getCompositeFrameCache();
        boolean hasCachedPlainBounds = false;
        long cachedPlainTsLo = 0;
        long cachedPlainTsHi = 0;
        if (wasNotComposite && frameCache != null && e > 0) {
            cutsOut.clear();
            if (frameCache.readPlainBounds(
                    partitionTimestamp,
                    srcNameTxn,
                    tableWriter.getMetadataVersion(),
                    e,
                    tableWriter.getTxn(),
                    cutsOut
            )) {
                hasCachedPlainBounds = true;
                cachedPlainTsLo = cutsOut.getQuick(0);
                cachedPlainTsHi = cutsOut.getQuick(1);
            }
            cutsOut.clear();
        }
        long tsFd = -1;
        long tsAddr = 0;
        try {
            // 1. The partition's pieces. One _geometry read, for THIS partition, and none for any other.
            boundsOut.clear();
            final int pieceCount = geometry.getPieceCount(partitionIndex);
            // A partition that is not yet composite reports its implicit piece's tsLo as the directory
            // timestamp, which is a safe routing floor but not necessarily a row it holds. Read it from
            // the cache or data, or that value gets published as the piece's permanent tsLo.
            // A plain partition records its dedup key order as a bit in _txn: its one piece claims the order under
            // the current dedup version, which is the only version the bit can stand for.
            final long plainDedupSortVersion = wasNotComposite && txReader.isPartitionDedupSorted(partitionIndex)
                    ? tableWriter.getDedupVersion()
                    : PartitionGeometryFile.DEDUP_SORT_VERSION_UNSET;
            for (int p = 0; p < pieceCount; p++) {
                final long rowOffset = geometry.getPieceRowOffset(partitionIndex, p);
                final long rowCount = geometry.getPieceRowCount(partitionIndex, p);
                long tsLo = geometry.getPieceTimestampLo(partitionIndex, p);
                long tsHi = geometry.getPieceTimestampHi(partitionIndex, p);
                if (p == 0 && wasNotComposite && rowCount > 0) {
                    if (hasCachedPlainBounds) {
                        tsLo = cachedPlainTsLo;
                        tsHi = cachedPlainTsHi;
                    } else {
                        tsFd = openTimestampColumnRO(pathToTable, partitionTimestamp, srcNameTxn, tableWriter);
                        tsAddr = TableUtils.mapRO(ff, tsFd, tsMapSize, MemoryTag.MMAP_O3);
                        tsLo = Unsafe.getLong(tsAddr + rowOffset * Long.BYTES);
                        // A partition never written as a composite records no upper bound, and an unbounded piece
                        // claims every incoming row, so it can be neither cut nor kept.
                        assert tsHi == Numbers.LONG_NULL;
                        tsHi = Unsafe.getLong(tsAddr + (rowOffset + rowCount - 1) * Long.BYTES);
                    }
                } else {
                    assert rowCount == 0 || tsHi != Numbers.LONG_NULL;
                }
                O3CompositeMergeStrategy.addPieceBounds(
                        boundsOut,
                        tsLo,
                        tsHi,
                        rowOffset,
                        rowCount,
                        geometry.getPieceWriterTxn(partitionIndex, p),
                        geometry.getPieceLastWriteMicros(partitionIndex, p),
                        wasNotComposite ? plainDedupSortVersion : geometry.getPieceDedupSortVersion(partitionIndex, p)
                );
            }

            // 2. The pre-split, applied in memory - a cut moves no bytes.
            if (clusterer != null && tableWriter.getO3ClusterTxnRanges().size() > 0) {
                final LongList clusterCuts = clusterPartition(clusterer, boundsOut, minPieceRows, tableWriter);
                for (int i = 0, n = clusterCuts.size(); i < n; i++) {
                    // A clustering cut is a TIMESTAMP with no piece index, so the piece is located afresh -
                    // which is what makes these cuts order-independent.
                    final long cutTs = clusterCuts.getQuick(i);
                    final int piece = O3CompositeMergeStrategy.findPieceContaining(boundsOut, cutTs);
                    if (piece > -1) {
                        if (tsAddr == 0) {
                            tsFd = openTimestampColumnRO(pathToTable, partitionTimestamp, srcNameTxn, tableWriter);
                            tsAddr = TableUtils.mapRO(ff, tsFd, tsMapSize, MemoryTag.MMAP_O3);
                        }
                        applyCutResolved(boundsOut, piece, cutTs, tsAddr, e, 0, 0, true);
                    }
                }
            }
            O3CompositeMergeStrategy.computeCuts(
                    boundsOut,
                    sortedTimestampsAddr,
                    srcOooLo,
                    srcOooHi,
                    minPieceRows,
                    tableWriter.getConfiguration().getO3PartitionPreSplitMaxCuts(),
                    cutsOut
            );
            // Right to left: a cut inserts a piece and shifts every index above it, so applying the highest
            // first leaves the lower cuts' indices valid. It also puts the real rows a cut spares in front of
            // the cut that promised them - the rows above it are bounded by the cut already applied - so a
            // promise the uniform-density estimate could not keep is dropped here rather than published.
            if (cutsOut.size() > 0) {
                if (tsAddr == 0) {
                    tsFd = openTimestampColumnRO(pathToTable, partitionTimestamp, srcNameTxn, tableWriter);
                    tsAddr = TableUtils.mapRO(ff, tsFd, tsMapSize, MemoryTag.MMAP_O3);
                }
                for (int c = cutsOut.size() - O3CompositeMergeStrategy.LONGS_PER_CUT;
                     c >= 0;
                     c -= O3CompositeMergeStrategy.LONGS_PER_CUT) {
                    applyCutResolved(
                            boundsOut,
                            (int) cutsOut.getQuick(c),
                            cutsOut.getQuick(c + 1),
                            tsAddr,
                            e,
                            cutsOut.getQuick(c + 2),
                            cutsOut.getQuick(c + 3),
                            true
                    );
                }
            }

            // A replace-range commit needs every piece fully inside or fully outside its declared range,
            // which two cuts at the range's edges guarantee. Each finds its piece fresh, since the
            // batch-edge cuts just shifted every index above the lowest one they touched.
            //
            // Each edge resolves by the SAME timestamp it cuts at: the high edge cuts at
            // replaceRangeTsHi + 1, so it looks pieces up by that value too. Looking it up by
            // replaceRangeTsHi instead left a piece STARTING at replaceRangeTsHi holding in-range rows,
            // because two pieces can legitimately share a boundary timestamp - computeActions' spare-tie
            // rule founds a piece at the very timestamp the piece below it ends on - and one first-match
            // lookup resolves such a tie to the earlier piece.
            //
            // Cutting EVERY piece containing the key, rather than the first, is insurance against a
            // producer that overlaps two pieces by more than a shared point: today the extra candidate
            // starts exactly at the key, and applyCutResolved declines it on its positional guard. The
            // key correction above is what repairs the tie, not the loop. Descending, because a cut
            // inserts the upper half at p + 1 and shifts only indices this walk has already visited; the
            // low edge runs to completion before the high edge, so the high edge's lower half inherits a
            // tsLo the drop pass can accept.
            if (tableWriter.isCommitReplaceMode() && replaceRangeTsLo <= replaceRangeTsHi) {
                for (int p = boundsOut.size() / O3CompositeMergeStrategy.LONGS_PER_BOUND - 1; p >= 0; p--) {
                    final long tsHi = O3CompositeMergeStrategy.getTsHi(boundsOut, p);
                    if (tsHi != Numbers.LONG_NULL
                            && O3CompositeMergeStrategy.getTsLo(boundsOut, p) <= replaceRangeTsLo
                            && replaceRangeTsLo <= tsHi) {
                        if (tsAddr == 0) {
                            tsFd = openTimestampColumnRO(pathToTable, partitionTimestamp, srcNameTxn, tableWriter);
                            tsAddr = TableUtils.mapRO(ff, tsFd, tsMapSize, MemoryTag.MMAP_O3);
                        }
                        applyCutResolved(boundsOut, p, replaceRangeTsLo, tsAddr, e, 0, 0, false);
                    }
                }
                final long hiCutTs = replaceRangeTsHi + 1;
                for (int p = boundsOut.size() / O3CompositeMergeStrategy.LONGS_PER_BOUND - 1; p >= 0; p--) {
                    final long tsHi = O3CompositeMergeStrategy.getTsHi(boundsOut, p);
                    if (tsHi != Numbers.LONG_NULL
                            && O3CompositeMergeStrategy.getTsLo(boundsOut, p) <= hiCutTs
                            && hiCutTs <= tsHi) {
                        if (tsAddr == 0) {
                            tsFd = openTimestampColumnRO(pathToTable, partitionTimestamp, srcNameTxn, tableWriter);
                            tsAddr = TableUtils.mapRO(ff, tsFd, tsMapSize, MemoryTag.MMAP_O3);
                        }
                        applyCutResolved(boundsOut, p, hiCutTs, tsAddr, e, 0, 0, false);
                    }
                }
            }
        } finally {
            if (tsAddr != 0) {
                ff.munmap(tsAddr, tsMapSize, MemoryTag.MMAP_O3);
            }
            if (tsFd != -1) {
                ff.close(tsFd);
            }
        }

        // 3. Every O3 row assigned to a piece or to a gap between pieces.
        final long physicalRows = tableWriter.isCommitReplaceMode() ? -1 : e;
        return O3CompositeMergeStrategy.computeActions(
                boundsOut,
                sortedTimestampsAddr,
                srcOooLo,
                srcOooHi,
                minPieceRows,
                physicalRows,
                tableWriter.isCommitDedupMode(),
                plan
        );
    }

    /**
     * Resolves dedup output sizes without writing or publishing the plan. Each MERGE keeps the dedup merge index it
     * was sized from, so the plan's execution merges with it instead of building it again; the caller frees what is
     * left with {@link O3CompositeMergeStrategy.Plan#freeMergeIndexes()} on every path.
     */
    public static void forecastCompositePlan(
            Path pathToTable,
            int partitionIndex,
            PartitionGeometry geometry,
            LongList bounds,
            O3CompositeMergeStrategy.Plan plan,
            long sortedTimestampsAddr,
            ReadOnlyObjList<? extends MemoryCR> oooColumns,
            TableWriter tableWriter,
            long dedupColSinkAddr
    ) {
        if (tableWriter.isCommitDedupMode()) {
            final TxReader txReader = tableWriter.getTxReader();
            final long partitionTs = txReader.getPartitionTimestampByIndex(partitionIndex);
            final long nameTxn = txReader.getPartitionNameTxn(partitionIndex);
            final long commitDedupSortVersion = tableWriter.getCommitDedupSortVersion();
            final Path partitionPath = Path.getThreadLocal(pathToTable);
            TableUtils.setPathForNativePartition(partitionPath, tableWriter.getMetadata().getTimestampType(),
                    tableWriter.getPartitionBy(), partitionTs, nameTxn);
            try (Frame source = tableWriter.getFrameFactory().openRO(partitionPath, partitionTs,
                    tableWriter.getMetadata(), tableWriter.getColumnVersionWriter(), geometry.getE(partitionIndex))) {
                for (int i = 0; i < plan.actions.size(); i++) {
                    final O3CompositeMergeStrategy.Action action = plan.actions.getQuick(i);
                    if (action.type != O3CompositeMergeStrategy.ActionType.MERGE) {
                        continue;
                    }
                    final long pieceLo = O3CompositeMergeStrategy.getRowOffset(bounds, action.pieceIndex);
                    final long pieceRows = O3CompositeMergeStrategy.getRowCount(bounds, action.pieceIndex);
                    final long pieceHi = pieceLo + pieceRows;
                    final boolean isPieceDedupSorted = commitDedupSortVersion != PartitionGeometryFile.DEDUP_SORT_VERSION_UNSET
                            && O3CompositeMergeStrategy.getDedupSortVersion(bounds, action.pieceIndex) == commitDedupSortVersion;
                    final long indexSize = (pieceRows + action.getO3RowCount()) * TIMESTAMP_MERGE_ENTRY_BYTES;
                    assert action.mergeIndexAddr == 0;
                    // Owned by the action from here on, so a throw below leaves it for the caller to free.
                    action.mergeIndexAddr = Unsafe.malloc(indexSize, MemoryTag.NATIVE_O3);
                    action.mergeIndexSize = indexSize;
                    final long indexAddr = action.mergeIndexAddr;
                    source.shift(pieceLo, pieceHi);
                    final FrameColumn timestampColumn = source.openColumn(tableWriter.getMetadata().getTimestampIndex());
                    try {
                        action.projectedRows = getDedupRows(partitionTs, nameTxn,
                                tableWriter.getColumnVersionWriter(), timestampColumn.getContiguousDataAddr(pieceHi),
                                pieceLo, pieceHi - 1, sortedTimestampsAddr, action.o3Lo, action.o3Hi,
                                oooColumns, tableWriter.getDedupCommitAddresses(), dedupColSinkAddr,
                                tableWriter, Path.getThreadLocal2(pathToTable), indexAddr, isPieceDedupSorted);
                        // SKIP discards the duplicates, so the merge reproduces the piece whatever values
                        // they carry; UPSERT reproduces it only when they carry the stored values
                        action.isProjectedNoop = action.projectedRows == pieceRows
                                && (tableWriter.isCommitDedupSkipMode() || tableWriter.checkDedupCommitIdenticalToPartition(partitionTs, nameTxn,
                                pieceHi, pieceLo, pieceHi - 1, action.o3Lo, action.o3Hi, indexAddr, action.projectedRows));
                    } finally {
                        source.releaseColumn(timestampColumn);
                    }
                }
            }
        }
        O3CompositeMergeStrategy.forecast(bounds, plan, geometry.getE(partitionIndex));
    }

    /**
     * Plans what this commit does to one partition, executes it, and publishes the result: a {@code _geometry} record
     * describing the pieces that now exist, and the sink block telling {@code _txn} the partition's new row count and
     * where that record is.
     */
    private static void processCompositePartition(
            Path pathToTable,
            int partitionIndex,
            long partitionTimestamp,
            long srcNameTxn,
            ReadOnlyObjList<? extends MemoryCR> oooColumns,
            long srcOooLo,
            long srcOooHi,
            long srcOooMax,
            long sortedTimestampsAddr,
            TableWriter tableWriter,
            long partitionUpdateSinkAddr,
            long dedupColSinkAddr,
            long oldPartitionSize,
            long o3TimestampLo,
            long o3TimestampHi
    ) {
        final O3CompositeContext ctx = COMPOSITE_CONTEXT.get();
        ctx.clear();
        final TxReader txReader = tableWriter.getTxReader();
        // tableWriter.getGeometry() is one shared instance per table and PartitionGeometry is not thread
        // safe, while several partitions of one commit run on different O3 workers. ctx.geometry is this
        // worker's own, so it can be reused call after call instead of opening a fresh file handle.
        final PartitionGeometry geometry = ctx.geometry.of(
                tableWriter.getFilesFacade(),
                txReader,
                tableWriter.getTableRoot(),
                tableWriter.getMetadata().getTimestampType(),
                tableWriter.getPartitionBy(),
                MemoryTag.NATIVE_O3
        );

        // The last partition is NOT excluded from composite replacement: processPartition routes on
        // !isParquet, srcDataMax > 0, a known partition index, WAL-or-composite and merge-append, with no
        // term for `last`, so a replace-range commit plans the last partition here like any other.
        // TableWriter raises the table-wide maxTimestamp from a replace commit's OWN rows only
        // (replaceMaxTimestamp), so a pure-delete replace that drops the highest pieces leaves
        // maxTimestamp above the last surviving row. That gap belongs to the replace bookkeeping; this
        // planner does not decide it.
        O3CompositeMergeStrategy.Plan plan = processCompositePartition(
                pathToTable,
                partitionIndex,
                srcOooLo,
                srcOooHi,
                sortedTimestampsAddr,
                tableWriter,
                geometry,
                ctx.clusterer,
                ctx.bounds,
                ctx.cuts,
                ctx.plan,
                o3TimestampLo,
                o3TimestampHi
        );

        // Only a REPLACE commit's declared range means "delete everything in here"; for an ordinary commit
        // [o3TimestampLo, o3TimestampHi] is just the batch's own span, and a piece inside it is not superseded.
        if (tableWriter.isCommitReplaceMode()) {
            for (int i = 0; i < plan.actions.size(); i++) {
                final O3CompositeMergeStrategy.Action action = plan.actions.getQuick(i);
                if (action.type != O3CompositeMergeStrategy.ActionType.KEEP && action.type != O3CompositeMergeStrategy.ActionType.MERGE) {
                    continue;
                }
                final long pieceTsLo = O3CompositeMergeStrategy.getTsLo(ctx.bounds, action.pieceIndex);
                final long pieceTsHi = O3CompositeMergeStrategy.getTsHi(ctx.bounds, action.pieceIndex);
                if (pieceTsHi == Numbers.LONG_NULL || pieceTsLo < o3TimestampLo || pieceTsHi > o3TimestampHi) {
                    continue;
                }
                if (action.type == O3CompositeMergeStrategy.ActionType.KEEP) {
                    action.setDrop(action.pieceIndex);
                } else {
                    action.setNewPiece(action.o3Lo, action.o3Hi);
                }
            }
        }

        // A DEDUP merge at a timestamp shared by two physical pieces must compare the incoming key against
        // their flattened rows, not only against the first piece computeActions assigned it to. Build and
        // merge that flat image inside this task; TableWriter must not compact and commit mid-block while
        // another partition task owns an earlier directory publication.
        if (tableWriter.isCommitDedupMode() && hasTouchingPieces(geometry, partitionIndex)) {
            // A fresh version copies every live row
            tableWriter.addO3CopyStats(true, oldPartitionSize, oldPartitionSize);
            assembleFreshDedupTouchingPartitionVersion(
                    pathToTable,
                    partitionIndex,
                    partitionTimestamp,
                    srcNameTxn,
                    oooColumns,
                    srcOooLo,
                    srcOooHi,
                    srcOooMax,
                    sortedTimestampsAddr,
                    tableWriter,
                    dedupColSinkAddr,
                    ctx,
                    partitionUpdateSinkAddr,
                    oldPartitionSize,
                    o3TimestampLo
            );
            return;
        }

        final long piecesBefore = ctx.bounds.size() / O3CompositeMergeStrategy.LONGS_PER_BOUND;
        final long eBefore = geometry.getE(partitionIndex);
        // The committed, pre-cut piece count, read before beginUpdate/commitUpdate replaces it.
        final long piecesBeforeCuts = geometry.getPieceCount(partitionIndex);
        int keepCount = 0, mergeCount = 0, newPieceCount = 0, appendCount = 0;
        // Existing rows the plan copies again: only a MERGE rewrites a piece, everything else stays in place
        long mergedPieceRows = 0;
        for (int i = 0; i < plan.actions.size(); i++) {
            final O3CompositeMergeStrategy.Action action = plan.actions.getQuick(i);
            switch (action.type) {
                case KEEP -> keepCount++;
                case MERGE -> {
                    mergeCount++;
                    mergedPieceRows += O3CompositeMergeStrategy.getRowCount(ctx.bounds, action.pieceIndex);
                }
                case NEW_PIECE -> newPieceCount++;
                case APPEND -> appendCount++;
                case DROP -> {
                }
            }
        }
        final int columnCount = tableWriter.getMetadata().getColumnCount();
        final long e;
        try {
            // The chain has nowhere left to grow, or the debug force-rewrite flag is on: assemble a fresh,
            // ordinary directory instead of letting the normal path write bytes for a plan nothing publishes.
            // Plain folders and sources already due for squash cannot take a discretionary fresh version, but
            // their dedup MERGEs still need the forecast: executeCompositePlan reserves file space by it, so a
            // MERGE that rewrites nothing grows no file, and the MERGE reuses the index the forecast builds.
            final boolean isPendingSquashSource = tableWriter.isPendingSquashSource(partitionIndex);
            final boolean isCompositeSource = txReader.isPartitionComposite(partitionIndex) && !isPendingSquashSource;
            if (isCompositeSource || (mergeCount > 0 && tableWriter.isCommitDedupMode())) {
                forecastCompositePlan(pathToTable, partitionIndex, geometry, ctx.bounds, plan,
                        sortedTimestampsAddr, oooColumns, tableWriter, dedupColSinkAddr);
            }
            // MOVE-TAIL, decided here off the plan this task already built: when the plan leaves the folder past
            // the compaction thresholds and an untouched cold prefix is worth keeping, the prefix stays in this
            // directory under a shorter geometry and the tail plus this commit's rows are written ONCE into a
            // fresh sibling partition. A valid move wins over a discretionary fresh-version rewrite; only the
            // prefix's republish needing a geometry generation stands in its way, in which case the fresh
            // version below is the reclaim.
            // Two kept pieces starting on one timestamp cannot be published as pieces, here or in a MOVE-TAIL
            // prefix, so the partition is written flat into a fresh version instead.
            final boolean hasTsLoTie = hasPlannedTsLoTie(ctx.bounds, plan, sortedTimestampsAddr);
            final int moveTailCut = isCompositeSource && !hasTsLoTie ? tableWriter.moveTailCut(partitionIndex, ctx.bounds, plan) : 0;
            if (moveTailCut > 0 && geometry.hasGenerationForNextPublish(partitionIndex, moveTailCut)) {
                // The fresh sibling copies every live row past the cut
                long tailRows = 0;
                for (int p = moveTailCut; p < piecesBefore; p++) {
                    tailRows += O3CompositeMergeStrategy.getRowCount(ctx.bounds, p);
                }
                tableWriter.addO3CopyStats(true, oldPartitionSize, tailRows);
                moveTailToFreshPartition(
                        pathToTable,
                        partitionIndex,
                        partitionTimestamp,
                        srcNameTxn,
                        oooColumns,
                        srcOooMax,
                        sortedTimestampsAddr,
                        tableWriter,
                        dedupColSinkAddr,
                        ctx.bounds,
                        plan,
                        moveTailCut,
                        ctx,
                        partitionUpdateSinkAddr,
                        oldPartitionSize
                );
                return;
            }
            if (hasTsLoTie || shouldAssembleFreshPartitionVersion(geometry, txReader, tableWriter, partitionIndex, plan, isPendingSquashSource)) {
                // A fresh version copies every live row
                tableWriter.addO3CopyStats(true, oldPartitionSize, oldPartitionSize);
                assembleFreshPartitionVersion(
                        pathToTable,
                        partitionTimestamp,
                        srcNameTxn,
                        oooColumns,
                        srcOooMax,
                        sortedTimestampsAddr,
                        tableWriter,
                        dedupColSinkAddr,
                        ctx.bounds,
                        plan,
                        ctx,
                        false,
                        partitionUpdateSinkAddr,
                        oldPartitionSize,
                        o3TimestampLo
                );
                return;
            }

            if (mergeCount > 0 || newPieceCount > 0) {
                // A plan that only appends at the partition's tail copies nothing and does not count as touching it,
                // same as in TableWriter's block budget.
                tableWriter.addO3CopyStats(true, oldPartitionSize, mergedPieceRows);
            }
            ctx.ofColumnCount(columnCount);
            ctx.sinkPartitionTimestamp = partitionTimestamp;
            ctx.isPostingIndexesPublished = false;
            // readFrom() clears ctx.transientVersions itself, so no separate reset is needed - see
            // TransientColumnVersions and executeCompositePlan's own comment.
            ctx.transientVersions.readFrom(tableWriter.getColumnVersionWriter());

            e = executeCompositePlan(
                    pathToTable,
                    partitionTimestamp,
                    srcNameTxn,
                    eBefore,
                    txReader.isPartitionComposite(partitionIndex),
                    oooColumns,
                    srcOooMax,
                    sortedTimestampsAddr,
                    tableWriter,
                    dedupColSinkAddr,
                    ctx,
                    plan
            );
        } finally {
            // The forecast's merge indexes: execution frees each one once its MERGE ran, this frees whatever a
            // throw or the fresh-version path left.
            plan.freeMergeIndexes();
        }
        // JOIN, automatically: fold whatever this plan left list-and-file-adjacent before publishing,
        // rather than leaving it for a later housekeeping commit.
        foldAdjacentPieces(ctx.pieces);

        // Does this partition END UP composite AT ALL? Pieces that TILE [0, physicalRows) with no holes are described
        // exactly by the row count, so publishing a geometry for that shape costs a file, a routing entry and a frame.
        boolean isComposite = txReader.isPartitionComposite(partitionIndex);
        if (!isComposite) {
            long tiledTo = 0;
            for (int i = 0, n = ctx.pieces.size(); i < n; i += PIECES_STRIDE) {
                if (ctx.pieces.getQuick(i + 2) != tiledTo) {
                    isComposite = true;
                    break;
                }
                tiledTo += ctx.pieces.getQuick(i + 3);
            }
            isComposite |= tiledTo != e;
        }
        // A replace-range commit that dropped every piece and added no rows leaves nothing to hold: the
        // partition is about to be removed from _txn, so nothing would point at a geometry record.
        final boolean fullyReplaced = ctx.pieces.size() == 0;
        if (fullyReplaced) {
            isComposite = false;
        }

        // Pieces are recorded by the executor in timestamp order, which is what addPiece requires.
        long liveRows = 0;
        geometry.beginUpdate(partitionIndex);
        for (int i = 0, n = ctx.pieces.size(); i < n; i += PIECES_STRIDE) {
            geometry.addPiece(
                    ctx.pieces.getQuick(i),
                    ctx.pieces.getQuick(i + 1),
                    ctx.pieces.getQuick(i + 2),
                    ctx.pieces.getQuick(i + 3),
                    ctx.pieces.getQuick(i + 4),
                    ctx.pieces.getQuick(i + 5),
                    ctx.pieces.getQuick(i + 6)
            );
            liveRows += ctx.pieces.getQuick(i + 3);
        }
        if (isComposite) {
            geometry.commitUpdate(partitionIndex, e);
        } else {
            geometry.abandonUpdate();
        }

        // The whole plan in ONE message: the numbers only mean anything against each other, and a
        // per-action log would interleave them with other partitions' and other tables'.
        final Path dirPath = Path.getThreadLocal(pathToTable);
        setPathForNativePartition(
                dirPath,
                tableWriter.getMetadata().getTimestampType(),
                tableWriter.getPartitionBy(),
                partitionTimestamp,
                srcNameTxn
        );
        // e is grow-only and every action writes at the tail, so its growth already is what this pass physically wrote.
        final long newRows = e - eBefore;
        // Genuinely new rows versus ones a MERGE recopied: the ratio is this pass's write amplification,
        // the same metric ApplyWal2TableJob's "ampl=" uses.
        final long incomingRows = srcOooHi - srcOooLo + 1;
        final double amplification = incomingRows > 0
                ? Numbers.roundUp(Numbers.roundUp(100.0 * newRows / incomingRows, 2) / 100.0, 2)
                : 0;
        LOG.info().$("merge-append composite partition [table=").$(tableWriter.getTableToken())
                .$(", dir=").$substr(tableWriter.getPathRootSize(), dirPath)
                // What the partition ENDS UP with: a plan whose pieces tile publishes no geometry, and
                // such a partition holds one piece by definition.
                .$(", pieces=").$(piecesBefore).$("->").$(isComposite ? ctx.pieces.size() / PIECES_STRIDE : (fullyReplaced ? 0 : 1))
                .$(", split=").$(piecesBefore - piecesBeforeCuts)
                .$(", keep=").$(keepCount)
                .$(", merge=").$(mergeCount)
                .$(", newPieces=").$(newPieceCount + appendCount)
                .$(", newRows=").$(incomingRows)
                .$(", totalRows=").$(liveRows)
                .$(", totalPhysicalRows=").$(e)
                .$(", ampl=").$(amplification)
                .$(", deadRows=").$(liveRows > 0 ? Math.round((e - liveRows) * 100.0 / liveRows * 100.0) / 100.0 : 0).$('%')
                .I$();

        final long geometryRef = !isComposite ? TableWriter.NO_GEOMETRY_REF : geometry.publish(
                partitionIndex,
                tableWriter.getTxn() + 1,
                Unsafe.getLong(partitionUpdateSinkAddr + PARTITION_SINK_SEQ_TXN_OFFSET),
                tableWriter.getConfiguration().getMicrosecondClock().getTicks(),
                tableWriter.getFlushCommitMode()
        );

        // The floor is the partition's OWN first piece, not the incoming o3TimestampMin, which under a rows-less
        // replace-range commit is the range's lower bound rather than a timestamp this partition holds.
        Unsafe.putLong(partitionUpdateSinkAddr, partitionTimestamp);
        Unsafe.putLong(partitionUpdateSinkAddr + Long.BYTES, fullyReplaced ? o3TimestampLo : ctx.pieces.getQuick(0));
        Unsafe.putLong(partitionUpdateSinkAddr + 2 * Long.BYTES, liveRows);
        Unsafe.putLong(partitionUpdateSinkAddr + 3 * Long.BYTES, oldPartitionSize);
        // partitionMutates stays false - the partition keeps its directory and name txn - unless a replace-range commit
        // dropped every piece, in which case it IS being removed from _txn, which is what partitionMutates routes.
        Unsafe.putLong(partitionUpdateSinkAddr + 4 * Long.BYTES, Numbers.encodeLowHighInts(
                fullyReplaced ? 1 : 0,
                ctx.isPostingIndexesPublished ? TableWriter.POSTING_INDEX_PUBLISHED : COVERING_INDEX_REBUILD
        ));
        Unsafe.putLong(partitionUpdateSinkAddr + 5 * Long.BYTES, 0);
        Unsafe.putLong(partitionUpdateSinkAddr + 7 * Long.BYTES, -1);
        Unsafe.putLong(partitionUpdateSinkAddr + 8 * Long.BYTES, geometryRef);
        // A partition that stays plain is its one piece: the piece's claim of the dedup key order, when it names the
        // current dedup version, becomes the partition's bit in _txn. A composite partition keeps the claims per piece.
        Unsafe.putLong(
                partitionUpdateSinkAddr + TableWriter.PARTITION_SINK_DEDUP_SORT_OFFSET,
                !isComposite
                        && ctx.pieces.size() == PIECES_STRIDE
                        && tableWriter.isDeduplicationEnabled()
                        && ctx.pieces.getQuick(6) == tableWriter.getDedupVersion()
                        ? TableWriter.PARTITION_SINK_DEDUP_SORT_SET
                        : 0
        );
        // Publishes ctx.columnTopAfter (see executeCompositePlan) through the sink
        // TableWriter.updateO3ColumnTops applies from; -1 means no change.
        for (int i = 0; i < columnCount; i++) {
            Unsafe.putLong(partitionUpdateSinkAddr + TableWriter.PARTITION_SINK_COL_TOP_OFFSET + (long) i * Long.BYTES, ctx.columnTopAfter[i]);
        }
    }

    /**
     * Publishes the rows a write put at {@code [fromRow, toRow)} of a partition into every COVERING posting index the
     * partition has, as one new generation per index carrying its own covered values.
     *
     * @param partitionDir  the partition directory; trimmed back to its own length on return
     * @param versions      the column versions the write left behind: tops and name txns of the indexed and the covered
     *                      columns
     * @param coverNames    scratch for the covered-column description, owned by the calling thread
     * @param coverNameTxns scratch, see {@code coverNames}
     * @param coverTops     scratch, see {@code coverNames}
     * @param coverShifts   scratch, see {@code coverNames}
     * @param coverIndices  scratch, see {@code coverNames}
     * @param coverTypes    scratch, see {@code coverNames}
     * @return true when every covering index of the partition is now complete, so the seal sweep can leave them alone;
     * false when at least one still needs the sweep's rebuild
     */
    static boolean publishCoveredIndexesForAppend(
            Path partitionDir,
            long partitionTimestamp,
            long srcNameTxn,
            long fromRow,
            long toRow,
            TableWriter tableWriter,
            ColumnVersionReader versions,
            ObjList<CharSequence> coverNames,
            LongList coverNameTxns,
            LongList coverTops,
            IntList coverShifts,
            IntList coverIndices,
            IntList coverTypes
    ) {
        return publishCoveredIndexesForAppend(
                partitionDir,
                partitionTimestamp,
                srcNameTxn,
                fromRow,
                toRow,
                tableWriter,
                versions,
                coverNames,
                coverNameTxns,
                coverTops,
                coverShifts,
                coverIndices,
                coverTypes,
                null
        );
    }

    static boolean publishCoveredIndexesForAppend(
            Path partitionDir,
            long partitionTimestamp,
            long srcNameTxn,
            long fromRow,
            long toRow,
            TableWriter tableWriter,
            ColumnVersionReader versions,
            ObjList<CharSequence> coverNames,
            LongList coverNameTxns,
            LongList coverTops,
            IntList coverShifts,
            IntList coverIndices,
            IntList coverTypes,
            @Nullable FrameImpl cachedTarget
    ) {
        final io.questdb.cairo.sql.TableMetadata metadata = tableWriter.getMetadata();
        final FilesFacade ff = tableWriter.getFilesFacade();
        final int commitMode = tableWriter.getFlushCommitMode();
        final int dirLen = partitionDir.size();
        boolean complete = true;
        for (int colIdx = 0, n = metadata.getColumnCount(); colIdx < n; colIdx++) {
            if (metadata.getColumnType(colIdx) <= 0
                    || !metadata.isColumnIndexed(colIdx)
                    || !IndexType.isPosting(metadata.getColumnIndexType(colIdx))) {
                continue;
            }
            final IntList coveringCols = metadata.getColumnMetadata(colIdx).getCoveringColumnIndices();
            if (coveringCols == null || coveringCols.size() == 0) {
                // A plain posting index writes no covered values, so the write indexed it as it went and
                // the sweep has nothing to rebuild for it either.
                continue;
            }
            final long columnTop = versions.getColumnTop(partitionTimestamp, colIdx);
            final long lo = Math.max(fromRow, columnTop);
            if (columnTop < 0 || lo >= toRow) {
                // The write put no row of this column on disk: nothing to index.
                continue;
            }
            coverNames.clear();
            coverNameTxns.clear();
            coverTops.clear();
            coverShifts.clear();
            coverIndices.clear();
            coverTypes.clear();
            for (int i = 0, m = coveringCols.size(); i < m; i++) {
                final int covCol = coveringCols.getQuick(i);
                if (covCol < 0) {
                    // A tombstoned slot: the covered column was dropped.
                    coverNames.add(null);
                    coverNameTxns.add(COLUMN_NAME_TXN_NONE);
                    coverTops.add(0);
                    coverShifts.add(0);
                    coverIndices.add(-1);
                    coverTypes.add(-1);
                    continue;
                }
                final int covType = metadata.getColumnType(covCol);
                coverNames.add(metadata.getColumnName(covCol));
                coverNameTxns.add(versions.getColumnNameTxn(partitionTimestamp, covCol));
                coverTops.add(PostingIndexUtils.coveredColumnTop(versions.getColumnTop(partitionTimestamp, covCol)));
                coverShifts.add(ColumnType.pow2SizeOf(covType));
                coverIndices.add(covCol);
                coverTypes.add(covType);
            }

            final CharSequence colName = metadata.getColumnName(colIdx);
            final long colNameTxn = versions.getColumnNameTxn(partitionTimestamp, colIdx);
            final byte indexType = metadata.getColumnIndexType(colIdx);
            final IndexWriter cachedWriter = cachedTarget != null ? cachedTarget.getKeptCoveringIndexWriter(colIdx) : null;
            final boolean isReused = cachedWriter != null;
            assert !isReused || cachedWriter.isOpen();
            final IndexWriter indexWriter = isReused
                    ? cachedWriter
                    : IndexFactory.createWriter(indexType, tableWriter.getConfiguration());
            boolean isOwnedByCache = isReused;
            boolean isAbandonOnFailure = false;
            try {
                if (!isReused) {
                    // The covered sidecar a deferred purge has to find later lives under the partition
                    // directory, which the path-based of() below does not carry. Set partition context
                    // and committed txn before of() so crash recovery drops any abandoned entries and
                    // attributes orphan purges to this partition.
                    indexWriter.setPartitionContext(partitionTimestamp, srcNameTxn, tableWriter);
                    indexWriter.setCommitMode(commitMode);
                    indexWriter.setCurrentTableTxn(tableWriter.getTxn());
                    // A column whose first row in this partition is this very write has no index files yet,
                    // since the writer that would have built them was never opened for it. Build them now.
                    final boolean isFresh = !ff.exists(IndexFactory.keyFileName(indexType, partitionDir.trimTo(dirLen), colName, colNameTxn));
                    indexWriter.of(partitionDir.trimTo(dirLen), colName, colNameTxn, isFresh);
                    tableWriter.deferPostingSealPurges(indexWriter);
                } else {
                    indexWriter.setCommitMode(commitMode);
                }
                // A LEGACY (format-0) covering head must not be extended with covered values - that writes
                // the aliased footer and re-exposes the out-of-bounds concurrent covered read. Index the
                // rows without them and report the partition incomplete so the sweep's rebuild migrates it.
                final boolean isLegacyHead = indexWriter instanceof PostingIndexWriter
                        && ((PostingIndexWriter) indexWriter).isHeadCoveringFormatLegacy();
                // An earlier attempt at this commit already indexed rows at or above lo and failed.
                final boolean hasStaleIndexedTail = indexWriter instanceof PostingIndexWriter
                        && ((PostingIndexWriter) indexWriter).hasIndexedRowsAtOrAbove(lo);
                final boolean isCoveredPublishUnsafe = isLegacyHead || hasStaleIndexedTail;
                if (!isCoveredPublishUnsafe) {
                    indexWriter.configureCovering(
                            coverNames, coverNameTxns, coverTops, coverShifts,
                            coverIndices, coverTypes, metadata.getTimestampIndex()
                    );
                }
                // getTxn()+1 is the txn this commit will land on: invisible to readers pinned on the
                // current one, and droppable by the recovery walk if the commit never gets there.
                indexWriter.setNextTxnAtSeal(tableWriter.getTxn() + 1L, tableWriter.getPostingSealSavePointCover());
                // A no-op on the normal path; it only acts on a stale tail an earlier failure left at or
                // above lo, which has to go before the same rows are recorded again.
                indexWriter.rollbackConditionally(lo);
                final LPSZ dataFile = dFile(partitionDir.trimTo(dirLen), colName, colNameTxn);
                final long fd = openRO(ff, dataFile, LOG);
                try {
                    final long mapSize = (toRow - columnTop) << 2;
                    final long addr = mapRO(ff, fd, mapSize, MemoryTag.MMAP_O3);
                    try {
                        final long base = addr + ((lo - columnTop) << 2);
                        for (long r = lo; r < toRow; r++) {
                            indexWriter.add(toIndexKey(Unsafe.getInt(base + ((r - lo) << 2))), r);
                        }
                    } finally {
                        ff.munmap(addr, mapSize, MemoryTag.MMAP_O3);
                    }
                } finally {
                    ff.close(fd);
                }
                indexWriter.setMaxValue(toRow - 1);
                indexWriter.commit();
                if (isCoveredPublishUnsafe) {
                    // One legacy or stale-tail column sends the whole partition through the sweep's rebuild;
                    // rebuilding a column this pass published is wasted work, never wrong. Neither state can
                    // arrive on a cached writer because legacy heads and failed commits evict the cache.
                    assert !isOwnedByCache;
                    complete = false;
                } else {
                    if (PostingIndexWriter.COVERING_COUNTERS_ENABLED) {
                        PostingIndexWriter.COVERING_FASTLAG_COMMIT_COUNT.incrementAndGet();
                    }
                    if (cachedTarget != null && !isOwnedByCache) {
                        cachedTarget.setKeptCoveringIndexWriter(colIdx, indexWriter);
                        isOwnedByCache = true;
                    }
                }
            } catch (Throwable th) {
                if (isOwnedByCache) {
                    cachedTarget.setKeptCoveringIndexWriter(colIdx, null);
                    isOwnedByCache = false;
                }
                isAbandonOnFailure = tableWriter.getEngine().isDataSyncFailureFatal(th)
                        || tableWriter.getEngine().isDurabilityFailed();
                throw th;
            } finally {
                partitionDir.trimTo(dirLen);
                if (isOwnedByCache) {
                    // Drop RO mappings on covered .d/.i files immediately so later preallocation trims
                    // or remaps on Windows never trip ERROR_USER_MAPPED_FILE.
                    indexWriter.releaseCoveredColumnReadMappings();
                } else if (isAbandonOnFailure) {
                    indexWriter.setPartitionContext(Long.MIN_VALUE, -1L, null);
                    indexWriter.abandon();
                } else {
                    Misc.free(indexWriter);
                }
            }
        }
        return complete;
    }

    /**
     * Executes a plan against one partition, and returns the {@code E} it left behind - the partition's new physical
     * extent, which is where the next write to it will append.
     */
    private static long executeCompositePlan(
            Path pathToTable,
            long partitionTimestamp,
            long srcNameTxn,
            long partitionE,
            boolean wasComposite,
            ReadOnlyObjList<? extends MemoryCR> oooColumns,
            long srcOooMax,
            long sortedTimestampsAddr,
            TableWriter tableWriter,
            long dedupColSinkAddr,
            O3CompositeContext ctx,
            O3CompositeMergeStrategy.Plan plan
    ) {
        final LongList bounds = ctx.bounds;
        final LongList piecesOut = ctx.pieces;
        final TransientColumnVersions transientVersions = ctx.transientVersions;
        final Path partitionPath = ctx.srcPath;
        final LongList o3RangesScratch = ctx.o3Ranges;
        final LongList pieceRangesScratch = ctx.pieceRanges;
        final TableWriterMetadata metadata = (TableWriterMetadata) tableWriter.getMetadata();
        final FrameFactory frameFactory = tableWriter.getFrameFactory();
        final int commitMode = tableWriter.getFlushCommitMode();
        final long upcomingTableTxn = tableWriter.getTxn() + 1;
        final long nowMicros = tableWriter.getConfiguration().getMicrosecondClock().getTicks();
        // The incoming rows of a dedup commit arrive sorted by key within each timestamp, so a piece that holds
        // only them can promise that order; UNSET when the commit does not deduplicate.
        final long commitDedupSortVersion = tableWriter.getCommitDedupSortVersion();
        final TimestampDriver timestampDriver = ColumnType.getTimestampDriver(metadata.getTimestampType());
        partitionPath.of(pathToTable);
        TableUtils.setPathForNativePartition(
                partitionPath,
                metadata.getTimestampType(),
                tableWriter.getPartitionBy(),
                partitionTimestamp,
                srcNameTxn
        );
        final int partitionPathLen = partitionPath.size();

        final ObjList<O3CompositeMergeStrategy.Action> actions = plan.actions;
        final int actionCount = actions.size();
        piecesOut.clear();
        long e = partitionE;
        // Valid only when plan.appendActionIndex > -1: the extended piece's new tsHi and rowCount, worked
        // out here so the loop below can just record them when it reaches that action's position.
        long appendTsHi = 0;
        long appendRowCount = 0;

        // What the plan writes, worked out before it writes anything: the extent it reaches - exact, as the forecast
        // sized every dedup MERGE - and the source rows it reads, so every column file can be grown once, up front,
        // instead of once per action per column. Space reserved and not written stays on disk when the trim is
        // refused, as on Windows while a reader maps the file.
        long eMax = partitionE;
        o3RangesScratch.clear();
        pieceRangesScratch.clear();
        for (int i = 0; i < actionCount; i++) {
            final O3CompositeMergeStrategy.Action action = actions.getQuick(i);
            // A MERGE the dedup forecast found identical to its piece writes nothing below, just like a KEEP.
            switch (action.isProjectedNoop ? O3CompositeMergeStrategy.ActionType.KEEP : action.type) {
                case APPEND, NEW_PIECE -> {
                    eMax += action.getO3RowCount();
                    o3RangesScratch.add(action.o3Lo, action.o3Hi + 1);
                }
                case MERGE -> {
                    final long pieceLo = O3CompositeMergeStrategy.getRowOffset(bounds, action.pieceIndex);
                    final long pieceRows = O3CompositeMergeStrategy.getRowCount(bounds, action.pieceIndex);
                    eMax += action.projectedRows > -1 ? action.projectedRows : pieceRows + action.getO3RowCount();
                    o3RangesScratch.add(action.o3Lo, action.o3Hi + 1);
                    pieceRangesScratch.add(pieceLo, pieceLo + pieceRows);
                }
                case KEEP, DROP -> {
                    // Nothing is written.
                }
            }
        }

        // The writer keeps the frames of the partitions inserts keep landing on open across commits; a plan that
        // finds its partition there, certified by the commit right before this one, starts with every column file
        // open and mapped. Null: the cache is off, or every slot is busy with another partition's plan, and this one
        // runs on frames of its own.
        final CompositeFrameCache frameCache = tableWriter.getCompositeFrameCache();
        final CompositeFrameCache.Entry cacheEntry = frameCache != null
                ? frameCache.acquire(partitionTimestamp, srcNameTxn, tableWriter.getMetadataVersion(), partitionE, tableWriter.getTxn())
                : null;
        Frame target = null;
        // ONE read-only view of the partition for every MERGE below, opened at the extent this plan starts
        // from: every piece a MERGE reads lies below it. Each MERGE shifts it onto its piece rather than
        // opening a frame of its own.
        Frame source = null;
        boolean success = false;
        boolean coveredIndexesPublished = true;
        boolean isSkipTrimOnFailure = false;
        final boolean isFloorUsedBytesToFileLength = wasComposite && tableWriter.isCheckpointInProgress();
        try (Frame o3 = frameFactory.openROFromMemoryColumns(oooColumns, metadata, srcOooMax, sortedTimestampsAddr)) {
            if (cacheEntry != null && cacheEntry.isPopulated()) {
                cacheEntry.getTarget().reopenRW(metadata, transientVersions, ctx, partitionE);
                cacheEntry.getTarget().setFloorUsedBytesToFileLength(isFloorUsedBytesToFileLength);
                cacheEntry.getSource().reopenRO(metadata, transientVersions, partitionE);
                target = cacheEntry.getTarget();
                source = cacheEntry.getSource();
                // Consecutive commits hit the same cached partition: enable geometric preallocation up to the
                // writer's append page size so steady-state appends amortize fallocate and mremap calls.
                cacheEntry.getTarget().setMaxPreallocSize(tableWriter.getDataAppendPageSize());
            } else {
                target = frameFactory.openRW(partitionPath, partitionTimestamp, metadata, transientVersions, ctx, partitionE);
                if (target instanceof FrameImpl frameImpl) {
                    frameImpl.setFloorUsedBytesToFileLength(isFloorUsedBytesToFileLength);
                }
                // Covering posting columns are indexed afterwards by this plan, once every column of the
                // partition is on disk - see publishCoveredIndexesForAppend.
                target.setDeferCoveredIndexing(true);
                // Every action below writes the same column files: open each one once for the whole plan, not once
                // per action. The source's columns open at the first MERGE and are mapped once, over the extent.
                target.setKeepColumnsOpen(true);
                source = frameFactory.openRO(partitionPath, partitionTimestamp, metadata, transientVersions, partitionE);
                source.setKeepColumnsOpen(true);
                if (cacheEntry != null) {
                    // The cache owns both frames from here on, and closes them when it lets the partition go.
                    frameCache.fill(cacheEntry, target, source);
                }
            }
            target.setPostingSealPurgeSink(tableWriter, srcNameTxn, tableWriter.getTxn(), tableWriter.getPostingSealSavePointCover());
            if (eMax > partitionE) {
                target.reserve(
                        eMax,
                        o3,
                        o3RangesScratch,
                        pieceRangesScratch.size() > 0 ? source : null,
                        pieceRangesScratch
                );
            }
            if (plan.appendActionIndex > -1) {
                final O3CompositeMergeStrategy.Action append = actions.getQuick(plan.appendActionIndex);
                final long o3Rows = append.getO3RowCount();
                FrameAlgebra.append(target, o3, append.o3Lo, append.o3Hi + 1, upcomingTableTxn, commitMode);
                tableWriter.addPhysicallyWrittenRows(o3Rows);
                e += o3Rows;
                appendTsHi = getTimestampIndexValue(sortedTimestampsAddr, append.o3Hi);
                appendRowCount = O3CompositeMergeStrategy.getRowCount(bounds, append.pieceIndex) + o3Rows;
            }
            for (int i = 0; i < actionCount; i++) {
                final O3CompositeMergeStrategy.Action action = actions.getQuick(i);
                final long o3Rows = action.getO3RowCount();
                LOG.debug().$("composite action [table=").$safe(tableWriter.getTableToken().getTableName())
                        .$(", partitionTs=").$ts(timestampDriver, partitionTimestamp)
                        .$(", i=").$(i).$('/').$(actionCount)
                        .$(", action=").$(action.type)
                        .$(", pieceIndex=").$(action.pieceIndex)
                        .$(", pieceLo=").$(action.pieceIndex > -1 ? O3CompositeMergeStrategy.getRowOffset(bounds, action.pieceIndex) : -1)
                        .$(", pieceRows=").$(action.pieceIndex > -1 ? O3CompositeMergeStrategy.getRowCount(bounds, action.pieceIndex) : -1)
                        .$(", o3Lo=").$(action.o3Lo)
                        .$(", o3Hi=").$(action.o3Hi)
                        .$(", o3Rows=").$(o3Rows)
                        .$(", e=").$(e)
                        .I$();
                switch (action.type) {
                    case APPEND -> // The write already happened above, before this loop, so only the piece record is
                        // added here: the original piece's tsLo and rowOffset, extended tsHi and rowCount. The
                        // extended piece keeps its key order only when the appended rows carry the same one
                        // and start past its last timestamp.
                            addNewPiece(
                                    piecesOut,
                                    O3CompositeMergeStrategy.getTsLo(bounds, action.pieceIndex),
                                    appendTsHi,
                                    O3CompositeMergeStrategy.getRowOffset(bounds, action.pieceIndex),
                                    appendRowCount,
                                    upcomingTableTxn,
                                    nowMicros,
                                    PartitionGeometry.foldedDedupSortVersion(
                                            O3CompositeMergeStrategy.getDedupSortVersion(bounds, action.pieceIndex),
                                            O3CompositeMergeStrategy.getRowCount(bounds, action.pieceIndex),
                                            O3CompositeMergeStrategy.getTsHi(bounds, action.pieceIndex),
                                            commitDedupSortVersion,
                                            o3Rows,
                                            getTimestampIndexValue(sortedTimestampsAddr, action.o3Lo)
                                    )
                            );
                    case DROP -> {
                        // The replace range covers this piece and no O3 rows landed on it: nothing is read
                        // or written, and unlike KEEP the piece is not carried into piecesOut.
                    }
                    case KEEP -> // Nothing is read and nothing is written. The piece keeps the file rows it already
                        // had, which is the entire point of the action.
                            addNewPiece(
                                    piecesOut,
                                    O3CompositeMergeStrategy.getTsLo(bounds, action.pieceIndex),
                                    O3CompositeMergeStrategy.getTsHi(bounds, action.pieceIndex),
                                    O3CompositeMergeStrategy.getRowOffset(bounds, action.pieceIndex),
                                    O3CompositeMergeStrategy.getRowCount(bounds, action.pieceIndex),
                                    O3CompositeMergeStrategy.getWriterTxn(bounds, action.pieceIndex),
                                    O3CompositeMergeStrategy.getLastWriteMicros(bounds, action.pieceIndex),
                                    O3CompositeMergeStrategy.getDedupSortVersion(bounds, action.pieceIndex)
                            );
                    case NEW_PIECE -> {
                        final long at = e;
                        FrameAlgebra.append(target, o3, action.o3Lo, action.o3Hi + 1, upcomingTableTxn, commitMode);
                        tableWriter.addPhysicallyWrittenRows(o3Rows);
                        e += o3Rows;
                        // A new piece is founded at the first timestamp it carries - nothing below that
                        // routes to it - and it holds only the batch, in the key order dedup gave it.
                        addNewPiece(
                                piecesOut,
                                getTimestampIndexValue(sortedTimestampsAddr, action.o3Lo),
                                getTimestampIndexValue(sortedTimestampsAddr, action.o3Hi),
                                at,
                                o3Rows,
                                upcomingTableTxn,
                                nowMicros,
                                commitDedupSortVersion
                        );
                    }
                    case MERGE -> {
                        final long pieceRows = O3CompositeMergeStrategy.getRowCount(bounds, action.pieceIndex);
                        final long pieceLo = O3CompositeMergeStrategy.getRowOffset(bounds, action.pieceIndex);
                        final long pieceHi = pieceLo + pieceRows;
                        final boolean isPieceDedupSorted = commitDedupSortVersion != PartitionGeometryFile.DEDUP_SORT_VERSION_UNSET
                                && O3CompositeMergeStrategy.getDedupSortVersion(bounds, action.pieceIndex) == commitDedupSortVersion;
                        final long at = e;
                        // Both sides added together: the merge's output when nothing dedups, its ceiling otherwise.
                        final long maxMergeRows = pieceRows + o3Rows;
                        long mergeRows = maxMergeRows;
                        // A dedup MERGE merges with the index the forecast sized it with.
                        final boolean isForecastIndex = action.mergeIndexAddr != 0;
                        final long indexSize = isForecastIndex ? 0 : maxMergeRows * TIMESTAMP_MERGE_ENTRY_BYTES;
                        final long mergeIndexAddr = isForecastIndex
                                ? action.mergeIndexAddr
                                : Unsafe.malloc(indexSize, MemoryTag.NATIVE_O3);
                        boolean isNoop = false;
                        try {
                            // Reads exactly what a frame opened at pieceHi read: no column top reaches past it.
                            source.shift(pieceLo, pieceHi);
                            // The column stays OPEN across both calls below: releasing a per-operation column
                            // releases its mapping, and the merge index walks straight into the freed address.
                            final FrameColumn timestampColumn = source.openColumn(metadata.getTimestampIndex());
                            try {
                                final long pieceTimestampAddr = timestampColumn.getContiguousDataAddr(pieceHi);
                                if (isForecastIndex) {
                                    mergeRows = action.projectedRows;
                                    final long duplicates = maxMergeRows - mergeRows;
                                    if (duplicates > 0) {
                                        tableWriter.addDedupRowsRemoved(duplicates);
                                    }
                                    isNoop = action.isProjectedNoop;
                                } else {
                                    // The forecast sizes every dedup MERGE and leaves it the index, so only a
                                    // merge that keeps every row gets here.
                                    assert !tableWriter.isCommitDedupMode();
                                    Vect.mergeTwoLongIndexesAsc(
                                            pieceTimestampAddr,
                                            pieceLo,
                                            pieceRows,
                                            sortedTimestampsAddr + action.o3Lo * TIMESTAMP_MERGE_ENTRY_BYTES,
                                            o3Rows,
                                            mergeIndexAddr
                                    );
                                }
                                if (!isNoop) {
                                    if (commitDedupSortVersion != PartitionGeometryFile.DEDUP_SORT_VERSION_UNSET && !isPieceDedupSorted) {
                                        // The unsorted-source merge keeps the piece's row order and adds the new
                                        // keys of a timestamp after its rows. Every row of the piece goes through
                                        // the index, so ordering the index puts the whole image in key order.
                                        orderDedupMergeIndexKeys(
                                                partitionTimestamp,
                                                srcNameTxn,
                                                tableWriter.getColumnVersionWriter(),
                                                pieceHi - 1,
                                                oooColumns,
                                                tableWriter.getDedupCommitAddresses(),
                                                dedupColSinkAddr,
                                                tableWriter,
                                                Path.getThreadLocal2(pathToTable),
                                                mergeIndexAddr,
                                                mergeRows,
                                                true
                                        );
                                    }
                                    FrameAlgebra.merge(
                                            target,
                                            source,
                                            pieceLo,
                                            pieceHi,
                                            o3,
                                            action.o3Lo,
                                            action.o3Hi + 1,
                                            mergeIndexAddr,
                                            mergeRows,
                                            upcomingTableTxn,
                                            commitMode
                                    );
                                }
                            } finally {
                                source.releaseColumn(timestampColumn);
                            }
                        } finally {
                            if (isForecastIndex) {
                                action.freeMergeIndex();
                            } else {
                                Unsafe.free(mergeIndexAddr, indexSize, MemoryTag.NATIVE_O3);
                            }
                        }
                        if (isNoop) {
                            // Degrades to KEEP: the piece stays at its file rows, the files do not grow,
                            // and its bounds cannot have moved - every incoming row matched one it holds.
                            addNewPiece(
                                    piecesOut,
                                    O3CompositeMergeStrategy.getTsLo(bounds, action.pieceIndex),
                                    O3CompositeMergeStrategy.getTsHi(bounds, action.pieceIndex),
                                    pieceLo,
                                    pieceRows,
                                    O3CompositeMergeStrategy.getWriterTxn(bounds, action.pieceIndex),
                                    O3CompositeMergeStrategy.getLastWriteMicros(bounds, action.pieceIndex),
                                    O3CompositeMergeStrategy.getDedupSortVersion(bounds, action.pieceIndex)
                            );
                            continue;
                        }
                        tableWriter.addPhysicallyWrittenRows(mergeRows);
                        e += mergeRows;
                        // The merged image spans BOTH sides, so its bounds are the outer pair. A dedup merge
                        // wrote it through an index in key order, whatever order the piece had before.
                        addNewPiece(
                                piecesOut,
                                Math.min(
                                        O3CompositeMergeStrategy.getTsLo(bounds, action.pieceIndex),
                                        getTimestampIndexValue(sortedTimestampsAddr, action.o3Lo)
                                ),
                                Math.max(
                                        O3CompositeMergeStrategy.getTsHi(bounds, action.pieceIndex),
                                        getTimestampIndexValue(sortedTimestampsAddr, action.o3Hi)
                                ),
                                at,
                                mergeRows,
                                upcomingTableTxn,
                                nowMicros,
                                commitDedupSortVersion
                        );
                    }
                }
            }
            // Once for the whole plan, however many of its actions wrote each column file.
            target.sync();
            if (e > partitionE) {
                target.sealPostingIndexes(
                        tableWriter.getConfiguration().getPostingSealGenThreshold(),
                        upcomingTableTxn,
                        commitMode
                );
            }
            if (piecesOut.size() > 0 && e > partitionE) {
                coveredIndexesPublished = publishCoveredIndexesForAppend(
                        partitionPath.trimTo(partitionPathLen),
                        partitionTimestamp,
                        srcNameTxn,
                        partitionE,
                        e,
                        tableWriter,
                        transientVersions,
                        ctx.coverNames,
                        ctx.coverNameTxns,
                        ctx.coverTops,
                        ctx.coverShifts,
                        ctx.coverIndices,
                        ctx.coverTypes,
                        cacheEntry != null && target instanceof FrameImpl frameImpl ? frameImpl : null
                );
            }
            ctx.isPostingIndexesPublished = piecesOut.size() > 0 && coveredIndexesPublished;
            success = true;
        } catch (Throwable th) {
            isSkipTrimOnFailure = tableWriter.getEngine().isDataSyncFailureFatal(th);
            throw th;
        } finally {
            final boolean isKeepCached = success && coveredIndexesPublished;
            if (cacheEntry != null) {
                if (!cacheEntry.isPopulated()) {
                    // The open failed before the frames were handed to the cache: they are still this plan's own.
                    if ((isSkipTrimOnFailure || tableWriter.getEngine().isDurabilityFailed()) && target instanceof FrameImpl frameImpl) {
                        frameImpl.resetReservation(false);
                    }
                    Misc.free(source);
                    Misc.free(target);
                }
                // Kept for the next commit when the plan went through; a plan that failed part-way or deferred to
                // the posting seal sweep leaves frames that must close so the sweep has exclusive ownership.
                boolean hasPlainBounds = false;
                long plainTsLo = 0;
                long plainTsHi = 0;
                if (isKeepCached && !wasComposite && piecesOut.size() > 0 && e > 0) {
                    long tiledTo = 0;
                    boolean isTiled = true;
                    for (int i = 0, n = piecesOut.size(); i < n; i += PIECES_STRIDE) {
                        if (piecesOut.getQuick(i + 2) != tiledTo) {
                            isTiled = false;
                            break;
                        }
                        tiledTo += piecesOut.getQuick(i + 3);
                    }
                    if (isTiled && tiledTo == e) {
                        hasPlainBounds = true;
                        plainTsLo = piecesOut.getQuick(0);
                        plainTsHi = piecesOut.getQuick(piecesOut.size() - PIECES_STRIDE + 1);
                    }
                }
                frameCache.release(cacheEntry, isKeepCached, isSkipTrimOnFailure, e, hasPlainBounds, plainTsLo, plainTsHi);
            } else {
                if ((isSkipTrimOnFailure || tableWriter.getEngine().isDurabilityFailed()) && target instanceof FrameImpl frameImpl) {
                    frameImpl.resetReservation(false);
                }
                Misc.free(source);
                Misc.free(target);
            }
        }
        return e;
    }

    /**
     * Flattens a touching composite partition into a task-local staging directory, then performs one dedup merge of
     * the flat image and the O3 slice.  The staging directory uses a future name transaction only as an addressable
     * scratch path; the final directory still uses this task's normal new-name transaction and the staging directory
     * is removed before the sink publishes anything.
     */
    private static void assembleFreshDedupTouchingPartitionVersion(
            Path pathToTable,
            int partitionIndex,
            long partitionTimestamp,
            long srcNameTxn,
            ReadOnlyObjList<? extends MemoryCR> oooColumns,
            long srcOooLo,
            long srcOooHi,
            long srcOooMax,
            long sortedTimestampsAddr,
            TableWriter tableWriter,
            long dedupColSinkAddr,
            O3CompositeContext ctx,
            long partitionUpdateSinkAddr,
            long oldPartitionSize,
            long o3TimestampLo
    ) {
        final TableWriterMetadata metadata = (TableWriterMetadata) tableWriter.getMetadata();
        final FrameFactory frameFactory = tableWriter.getFrameFactory();
        final FilesFacade ff = tableWriter.getFilesFacade();
        final int commitMode = tableWriter.getFlushCommitMode();
        final long upcomingTableTxn = tableWriter.getTxn() + 1;
        final long stagingNameTxn = tableWriter.getTxn() + 1;
        final int columnCount = metadata.getColumnCount();
        final long sourceExtent = ctx.geometry.getE(partitionIndex);
        final long sourceTimestampLo = O3CompositeMergeStrategy.getTsLo(ctx.bounds, 0);
        long sourceRows = 0;
        for (int i = 0, n = ctx.bounds.size(); i < n; i += O3CompositeMergeStrategy.LONGS_PER_BOUND) {
            sourceRows += O3CompositeMergeStrategy.getRowCount(ctx.bounds, i / O3CompositeMergeStrategy.LONGS_PER_BOUND);
        }

        boolean stagingCreated = false;
        try (Path stagingPath = new Path()) {
            stagingPath.of(pathToTable);
            setPathForNativePartition(
                    stagingPath,
                    metadata.getTimestampType(),
                    tableWriter.getPartitionBy(),
                    partitionTimestamp,
                    stagingNameTxn
            );
            createDirsOrFail(ff, stagingPath, tableWriter.getConfiguration().getMkDirMode());
            stagingCreated = true;

            ctx.ofColumnCount(columnCount);
            ctx.sinkPartitionTimestamp = partitionTimestamp;
            ctx.srcColumnVersions.readFrom(tableWriter.getColumnVersionWriter());
            ctx.transientVersions.readFrom(tableWriter.getColumnVersionWriter());
            final Path sourcePath = ctx.srcPath.of(pathToTable);
            setPathForNativePartition(
                    sourcePath,
                    metadata.getTimestampType(),
                    tableWriter.getPartitionBy(),
                    partitionTimestamp,
                    srcNameTxn
            );
            try (
                    Frame target = frameFactory.openRW(stagingPath, partitionTimestamp, metadata, ctx.transientVersions, ctx, 0);
                    Frame source = frameFactory.openRO(sourcePath, partitionTimestamp, metadata, ctx.srcColumnVersions, sourceExtent)
            ) {
                // One piece after another into the same files: open each column file once, not once per piece.
                target.setKeepColumnsOpen(true);
                source.setKeepColumnsOpen(true);
                ctx.pieceRanges.clear();
                for (int i = 0, n = ctx.bounds.size(); i < n; i += O3CompositeMergeStrategy.LONGS_PER_BOUND) {
                    final int pieceIndex = i / O3CompositeMergeStrategy.LONGS_PER_BOUND;
                    final long rowCount = O3CompositeMergeStrategy.getRowCount(ctx.bounds, pieceIndex);
                    final long rowOffset = O3CompositeMergeStrategy.getRowOffset(ctx.bounds, pieceIndex);
                    ctx.pieceRanges.add(rowOffset, rowOffset + rowCount);
                }
                target.reserve(sourceRows, source, ctx.pieceRanges, null, null);
                for (int i = 0, n = ctx.bounds.size(); i < n; i += O3CompositeMergeStrategy.LONGS_PER_BOUND) {
                    final int pieceIndex = i / O3CompositeMergeStrategy.LONGS_PER_BOUND;
                    final long rowCount = O3CompositeMergeStrategy.getRowCount(ctx.bounds, pieceIndex);
                    final long rowOffset = O3CompositeMergeStrategy.getRowOffset(ctx.bounds, pieceIndex);
                    source.shift(rowOffset, rowOffset + rowCount);
                    FrameAlgebra.append(target, source, rowOffset, rowOffset + rowCount, upcomingTableTxn, commitMode);
                    tableWriter.addPhysicallyWrittenRows(rowCount);
                }
                // No sync: the staging image is scratch, read back by the merge below and removed before anything
                // is published. The merge's own directory is what gets synced.
            }

            // The flatten put the pieces in timestamp order and left the dead rows behind, so the leading NULL
            // run of a column added to this partition after it went composite is not the run the original
            // directory records. The staged image's OWN tops - the ones ctx staged while writing it - are what
            // the merge below has to read it back with.
            ctx.srcColumnVersions.readFrom(ctx.transientVersions);

            // The staging image is timestamp-ordered and physically contiguous, so one MERGE compares every
            // matching key exactly once, including copies that used to straddle a touching-piece boundary.
            ctx.bounds.clear();
            O3CompositeMergeStrategy.addPieceBounds(
                    ctx.bounds,
                    sourceTimestampLo,
                    Numbers.LONG_NULL,
                    0,
                    sourceRows,
                    upcomingTableTxn,
                    tableWriter.getConfiguration().getMicrosecondClock().getTicks()
            );
            ctx.plan.actions.clear();
            final O3CompositeMergeStrategy.Action action = new O3CompositeMergeStrategy.Action();
            action.setMerge(0, srcOooLo, srcOooHi);
            ctx.plan.actions.add(action);
            ctx.plan.appendActionIndex = -1;
            assembleFreshPartitionVersion(
                    pathToTable,
                    partitionTimestamp,
                    stagingNameTxn,
                    oooColumns,
                    srcOooMax,
                    sortedTimestampsAddr,
                    tableWriter,
                    dedupColSinkAddr,
                    ctx.bounds,
                    ctx.plan,
                    ctx,
                    true,
                    partitionUpdateSinkAddr,
                    oldPartitionSize,
                    o3TimestampLo
            );
        } finally {
            if (stagingCreated) {
                final Path stagingPath = Path.getThreadLocal(pathToTable);
                setPathForNativePartition(
                        stagingPath,
                        metadata.getTimestampType(),
                        tableWriter.getPartitionBy(),
                        partitionTimestamp,
                        stagingNameTxn
                );
                // Critical: a leftover staging directory can be adopted by a later transaction's fresh partition version.
                if (ff.exists(stagingPath.slash().$()) && !ff.rmdir(stagingPath, false)) {
                    LOG.critical().$("could not remove touching-dedup staging directory [path=").$(stagingPath).$(", errno=").$(ff.errno()).I$();
                }
            }
        }
    }

    /**
     * Merges the incoming O3 batch into a partition whose {@code _geometry} chain has no generation left by folding
     * every existing piece plus this commit's rows into ONE fresh directory in timestamp order - merging and compacting
     * in the one pass, off the same plan {@link O3CompositeMergeStrategy} already produced.
     *
     * @param hasPreloadedSrcColumnVersions see {@link #writeFreshPartitionDirectory}
     */
    private static void assembleFreshPartitionVersion(
            Path pathToTable,
            long partitionTimestamp,
            long srcNameTxn,
            ReadOnlyObjList<? extends MemoryCR> oooColumns,
            long srcOooMax,
            long sortedTimestampsAddr,
            TableWriter tableWriter,
            long dedupColSinkAddr,
            LongList bounds,
            O3CompositeMergeStrategy.Plan plan,
            O3CompositeContext ctx,
            boolean hasPreloadedSrcColumnVersions,
            long partitionUpdateSinkAddr,
            long oldPartitionSize,
            long o3TimestampLo
    ) {
        final TableWriterMetadata metadata = (TableWriterMetadata) tableWriter.getMetadata();
        // The CURRENT (pre-increment) txn names both the fresh directory and, once the sink is consumed,
        // the attachedPartitions entry pointing at it.
        final long newNameTxn = tableWriter.getTxn();
        final long firstTsLo = getFirstActionTimestamp(bounds, plan, 0, sortedTimestampsAddr);
        final long e = writeFreshPartitionDirectory(
                pathToTable,
                partitionTimestamp,
                srcNameTxn,
                partitionTimestamp,
                newNameTxn,
                oooColumns,
                srcOooMax,
                sortedTimestampsAddr,
                tableWriter,
                dedupColSinkAddr,
                bounds,
                plan,
                0,
                ctx,
                hasPreloadedSrcColumnVersions
        );

        LOG.info().$("assembled fresh composite partition version [table=").$(tableWriter.getTableToken())
                .$(", ts=").$ts(ColumnType.getTimestampDriver(metadata.getTimestampType()), partitionTimestamp)
                .$(", srcNameTxn=").$(srcNameTxn)
                .$(", newNameTxn=").$(newNameTxn)
                .$(", rows=").$(e)
                .I$();

        Unsafe.putLong(partitionUpdateSinkAddr, partitionTimestamp);
        Unsafe.putLong(partitionUpdateSinkAddr + Long.BYTES, e > 0 ? firstTsLo : o3TimestampLo);
        Unsafe.putLong(partitionUpdateSinkAddr + 2 * Long.BYTES, e);
        Unsafe.putLong(partitionUpdateSinkAddr + 3 * Long.BYTES, oldPartitionSize);
        // partitionMutates=1: the same signal a classic O3 rewrite publishes, so
        // o3ConsumePartitionUpdateSink bumps the name txn, queues srcNameTxn for purge and reseals.
        Unsafe.putLong(partitionUpdateSinkAddr + 4 * Long.BYTES, Numbers.encodeLowHighInts(1, 0));
        Unsafe.putLong(partitionUpdateSinkAddr + 5 * Long.BYTES, 0);
        Unsafe.putLong(partitionUpdateSinkAddr + 7 * Long.BYTES, -1);
        Unsafe.putLong(partitionUpdateSinkAddr + 8 * Long.BYTES, TableWriter.NO_GEOMETRY_REF);
        // Publishes ctx.columnTopAfter; -1 means no change.
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            Unsafe.putLong(partitionUpdateSinkAddr + TableWriter.PARTITION_SINK_COL_TOP_OFFSET + (long) i * Long.BYTES, ctx.columnTopAfter[i]);
        }
    }

    /**
     * The timestamp the first row of actions {@code [actionLo, n)} lands on, or {@link Numbers#LONG_NULL} when they
     * write nothing. Actions run in timestamp order, so it is the first non-DROP action's floor: its piece's {@code
     * tsLo}, its O3 slice's first timestamp, or for a MERGE - whose image spans both sides - the lower of the two.
     */
    private static long getFirstActionTimestamp(LongList bounds, O3CompositeMergeStrategy.Plan plan, int actionLo, long sortedTimestampsAddr) {
        for (int i = actionLo, n = plan.actions.size(); i < n; i++) {
            final O3CompositeMergeStrategy.Action action = plan.actions.getQuick(i);
            switch (action.type) {
                case APPEND, KEEP -> {
                    return O3CompositeMergeStrategy.getTsLo(bounds, action.pieceIndex);
                }
                case NEW_PIECE -> {
                    return getTimestampIndexValue(sortedTimestampsAddr, action.o3Lo);
                }
                case MERGE -> {
                    return Math.min(
                            O3CompositeMergeStrategy.getTsLo(bounds, action.pieceIndex),
                            getTimestampIndexValue(sortedTimestampsAddr, action.o3Lo)
                    );
                }
                case DROP -> {
                    // Writes nothing.
                }
            }
        }
        return Numbers.LONG_NULL;
    }

    /**
     * MOVE-TAIL (PARTITION_COMPACTION.md), inside the partition task: leaves the clean front of the directory
     * untouched and writes the tail pieces {@code [cut, n)} together with this commit's rows ONCE into a fresh sibling
     * partition, in timestamp order. The prefix keeps its directory, name txn and E under a geometry holding pieces
     * {@code [0, cut)} alone; the sink reports the result as a split, which {@code o3ConsumePartitionUpdateSink}
     * inserts the sibling for and applies the prefix's new size and geometry reference to.
     * <p>
     * {@code cut} comes from {@link O3CompositeMergeStrategy#moveTailCut}, which guarantees the prefix is the plan's
     * leading KEEP actions, every prefix piece ends below everything this commit writes, and the last prefix piece
     * ends strictly below the first tail piece - so the two partitions never share a timestamp.
     * <p>
     * Nothing is published until the writer consumes the sink, so a failure part-way removes the sibling's directory
     * and leaves the prefix exactly as it was.
     */
    private static void moveTailToFreshPartition(
            Path pathToTable,
            int partitionIndex,
            long partitionTimestamp,
            long srcNameTxn,
            ReadOnlyObjList<? extends MemoryCR> oooColumns,
            long srcOooMax,
            long sortedTimestampsAddr,
            TableWriter tableWriter,
            long dedupColSinkAddr,
            LongList bounds,
            O3CompositeMergeStrategy.Plan plan,
            int cut,
            O3CompositeContext ctx,
            long partitionUpdateSinkAddr,
            long oldPartitionSize
    ) {
        final TableWriterMetadata metadata = (TableWriterMetadata) tableWriter.getMetadata();
        final PartitionGeometry geometry = ctx.geometry;
        final FilesFacade ff = tableWriter.getFilesFacade();
        // The sibling's floor: the first timestamp the tail actions write. Above the last prefix piece by
        // moveTailCut's construction, and the sink consumer names the sibling's directory with the current txn.
        final long tailPartitionTimestamp = getFirstActionTimestamp(bounds, plan, cut, sortedTimestampsAddr);
        final long tailNameTxn = tableWriter.getTxn();
        assert tailPartitionTimestamp > partitionTimestamp
                && tailPartitionTimestamp > O3CompositeMergeStrategy.getTsHi(bounds, cut - 1);
        final long e = geometry.getE(partitionIndex);
        long prefixRows = 0;
        for (int p = 0; p < cut; p++) {
            prefixRows += O3CompositeMergeStrategy.getRowCount(bounds, p);
        }

        final long tailRows;
        final long geometryRef;
        boolean published = false;
        try {
            tailRows = writeFreshPartitionDirectory(
                    pathToTable,
                    partitionTimestamp,
                    srcNameTxn,
                    tailPartitionTimestamp,
                    tailNameTxn,
                    oooColumns,
                    srcOooMax,
                    sortedTimestampsAddr,
                    tableWriter,
                    dedupColSinkAddr,
                    bounds,
                    plan,
                    cut,
                    ctx,
                    false
            );

            // The prefix keeps its name txn, E and actual file ranges, holes and nonzero offsets included.
            ctx.pieces.clear();
            for (int p = 0; p < cut; p++) {
                addNewPiece(
                        ctx.pieces,
                        O3CompositeMergeStrategy.getTsLo(bounds, p),
                        O3CompositeMergeStrategy.getTsHi(bounds, p),
                        O3CompositeMergeStrategy.getRowOffset(bounds, p),
                        O3CompositeMergeStrategy.getRowCount(bounds, p),
                        O3CompositeMergeStrategy.getWriterTxn(bounds, p),
                        O3CompositeMergeStrategy.getLastWriteMicros(bounds, p),
                        O3CompositeMergeStrategy.getDedupSortVersion(bounds, p)
                );
            }
            foldAdjacentPieces(ctx.pieces);
            geometry.beginUpdate(partitionIndex);
            for (int i = 0, n = ctx.pieces.size(); i < n; i += PIECES_STRIDE) {
                geometry.addPiece(
                        ctx.pieces.getQuick(i),
                        ctx.pieces.getQuick(i + 1),
                        ctx.pieces.getQuick(i + 2),
                        ctx.pieces.getQuick(i + 3),
                        ctx.pieces.getQuick(i + 4),
                        ctx.pieces.getQuick(i + 5),
                        ctx.pieces.getQuick(i + 6)
                );
            }
            geometry.commitUpdate(partitionIndex, e);
            // E must not move: assert what commitUpdate's own max() already enforces, defensively.
            assert geometry.getE(partitionIndex) == e;
            geometryRef = geometry.publish(
                    partitionIndex,
                    tableWriter.getTxn() + 1,
                    Unsafe.getLong(partitionUpdateSinkAddr + PARTITION_SINK_SEQ_TXN_OFFSET),
                    tableWriter.getConfiguration().getMicrosecondClock().getTicks(),
                    tableWriter.getFlushCommitMode()
            );
            published = true;
        } finally {
            if (!published) {
                final Path tailPath = Path.getThreadLocal(pathToTable);
                setPathForNativePartition(
                        tailPath,
                        metadata.getTimestampType(),
                        tableWriter.getPartitionBy(),
                        tailPartitionTimestamp,
                        tailNameTxn
                );
                // Critical: the retry of this commit names its sibling the same way, and would adopt the leftover.
                if (ff.exists(tailPath.slash().$()) && !ff.rmdir(tailPath, false)) {
                    LOG.critical().$("could not remove the moved tail's directory [path=").$(tailPath).$(", errno=").$(ff.errno()).I$();
                }
            }
        }

        final Path prefixDir = Path.getThreadLocal(pathToTable);
        setPathForNativePartition(prefixDir, metadata.getTimestampType(), tableWriter.getPartitionBy(), partitionTimestamp, srcNameTxn);
        LOG.info().$("moved composite tail to a fresh partition [table=").$(tableWriter.getTableToken())
                .$(", dir=").$substr(tableWriter.getPathRootSize(), prefixDir)
                .$(", tailTs=").$ts(ColumnType.getTimestampDriver(metadata.getTimestampType()), tailPartitionTimestamp)
                .$(", tailNameTxn=").$(tailNameTxn)
                .$(", tailRows=").$(tailRows)
                .$(", prefixRows=").$(prefixRows)
                .$(", deadRows=").$(e - prefixRows)
                .$(", cutPiece=").$(cut).$('/').$(bounds.size() / O3CompositeMergeStrategy.LONGS_PER_BOUND)
                .I$();

        // A split, the way the classic O3 split reports one: slot 0 names the sibling, slot 2 is the prefix's new
        // size and slot 5 the sibling's. The prefix's own files are untouched, so slot 6 - the partition whose
        // posting indexes are resealed and whose column versions seed the sibling's - names the sibling too: it
        // was written with the table's default column name txns, like every fresh directory, and the prefix's
        // index covers physical rows that have not moved.
        Unsafe.putLong(partitionUpdateSinkAddr, tailPartitionTimestamp);
        Unsafe.putLong(partitionUpdateSinkAddr + Long.BYTES, O3CompositeMergeStrategy.getTsLo(bounds, 0));
        Unsafe.putLong(partitionUpdateSinkAddr + 2 * Long.BYTES, prefixRows);
        Unsafe.putLong(partitionUpdateSinkAddr + 3 * Long.BYTES, oldPartitionSize);
        Unsafe.putLong(partitionUpdateSinkAddr + 4 * Long.BYTES, Numbers.encodeLowHighInts(0, COVERING_INDEX_REBUILD));
        Unsafe.putLong(partitionUpdateSinkAddr + 5 * Long.BYTES, tailRows);
        Unsafe.putLong(partitionUpdateSinkAddr + 6 * Long.BYTES, tailPartitionTimestamp);
        Unsafe.putLong(partitionUpdateSinkAddr + 7 * Long.BYTES, -1);
        Unsafe.putLong(partitionUpdateSinkAddr + 8 * Long.BYTES, geometryRef);
        // The sibling's column tops, from ctx's sink; -1 means the column was not written, which the writer
        // records as a top of 0 on a split.
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            Unsafe.putLong(partitionUpdateSinkAddr + TableWriter.PARTITION_SINK_COL_TOP_OFFSET + (long) i * Long.BYTES, ctx.columnTopAfter[i]);
        }
    }

    /**
     * Writes actions {@code [actionLo, n)} of the plan into ONE fresh directory at {@code dstPartitionTimestamp} under
     * {@code dstNameTxn}, in timestamp order: pieces copied in, this commit's rows merged or appended, off the same
     * plan {@link O3CompositeMergeStrategy} produced. The result is a plain directory holding exactly the rows written,
     * with no dead rows and no {@code _geometry} file. Its column tops are reported through {@code ctx}, whose {@code
     * columnTopAfter} the caller publishes through the partition-update sink.
     *
     * @param hasPreloadedSrcColumnVersions true when the caller has already loaded {@code ctx.srcColumnVersions} with
     *                                      the view that describes {@code srcNameTxn}'s directory. The live {@code
     *                                      ColumnVersionWriter} describes the partition's COMMITTED directory, so a
     *                                      caller reading anything else - a task-local staging image, whose tops are
     *                                      its own - has to load that view itself and pass true here.
     * @return the rows the directory holds
     */
    private static long writeFreshPartitionDirectory(
            Path pathToTable,
            long partitionTimestamp,
            long srcNameTxn,
            long dstPartitionTimestamp,
            long dstNameTxn,
            ReadOnlyObjList<? extends MemoryCR> oooColumns,
            long srcOooMax,
            long sortedTimestampsAddr,
            TableWriter tableWriter,
            long dedupColSinkAddr,
            LongList bounds,
            O3CompositeMergeStrategy.Plan plan,
            int actionLo,
            O3CompositeContext ctx,
            boolean hasPreloadedSrcColumnVersions
    ) {
        final TableWriterMetadata metadata = (TableWriterMetadata) tableWriter.getMetadata();
        final FrameFactory frameFactory = tableWriter.getFrameFactory();
        final int commitMode = tableWriter.getFlushCommitMode();
        final long upcomingTableTxn = tableWriter.getTxn() + 1;

        // Owned by ctx rather than Path.getThreadLocal(), because this reference has to survive every
        // FrameAlgebra call below - see O3CompositeContext#srcPath.
        final Path srcPath = ctx.srcPath.of(pathToTable);
        TableUtils.setPathForNativePartition(
                srcPath, metadata.getTimestampType(), tableWriter.getPartitionBy(), partitionTimestamp, srcNameTxn
        );

        long e = 0;
        // -1 until some action reports a column-top change through target's sink; read by
        // TableWriter.updateO3ColumnTops via the partition-update sink once every action below has run.
        ctx.ofColumnCount(metadata.getColumnCount());
        ctx.sinkPartitionTimestamp = dstPartitionTimestamp;
        // Scoped, not resource-managed: dstPath belongs to ctx and outlives this call - see
        // O3CompositeContext#dstPath - so the block only keeps the name from leaking past its use.
        {
            final Path dstPath = ctx.dstPath.of(pathToTable);
            TableUtils.setPathForNativePartition(
                    dstPath, metadata.getTimestampType(), tableWriter.getPartitionBy(), dstPartitionTimestamp, dstNameTxn
            );
            createDirsOrFail(tableWriter.getFilesFacade(), dstPath, tableWriter.getConfiguration().getMkDirMode());

            // Neither frame may touch the live tableWriter.getColumnVersionWriter(), which worker threads share.
            if (!hasPreloadedSrcColumnVersions) {
                ctx.srcColumnVersions.readFrom(tableWriter.getColumnVersionWriter());
            }
            ctx.transientVersions.readFrom(tableWriter.getColumnVersionWriter());
            // Every piece lies below the highest piece end, so one source frame opened there serves them all.
            long srcExtent = 0;
            for (int i = 0, n = bounds.size() / O3CompositeMergeStrategy.LONGS_PER_BOUND; i < n; i++) {
                srcExtent = Math.max(
                        srcExtent,
                        O3CompositeMergeStrategy.getRowOffset(bounds, i) + O3CompositeMergeStrategy.getRowCount(bounds, i)
                );
            }
            try (
                    Frame target = frameFactory.openRW(dstPath, dstPartitionTimestamp, metadata, ctx.transientVersions, ctx, 0);
                    Frame o3 = frameFactory.openROFromMemoryColumns(oooColumns, metadata, srcOooMax, sortedTimestampsAddr);
                    Frame source = frameFactory.openRO(srcPath, partitionTimestamp, metadata, ctx.srcColumnVersions, srcExtent)
            ) {
                // Every action below writes the same fresh column files and reads the same source ones: open each
                // file once for the whole rewrite rather than once per piece. Each action shifts the source onto
                // its piece in place of opening a frame at the piece's end.
                target.setKeepColumnsOpen(true);
                source.setKeepColumnsOpen(true);
                target.setPostingSealPurgeSink(tableWriter, dstNameTxn);
                final ObjList<O3CompositeMergeStrategy.Action> actions = plan.actions;
                long eMax = 0;
                ctx.o3Ranges.clear();
                ctx.pieceRanges.clear();
                for (int i = actionLo, actionCount = actions.size(); i < actionCount; i++) {
                    final O3CompositeMergeStrategy.Action action = actions.getQuick(i);
                    switch (action.type) {
                        case APPEND -> {
                            final long pieceRows = O3CompositeMergeStrategy.getRowCount(bounds, action.pieceIndex);
                            final long pieceLo = O3CompositeMergeStrategy.getRowOffset(bounds, action.pieceIndex);
                            eMax += pieceRows + action.getO3RowCount();
                            ctx.pieceRanges.add(pieceLo, pieceLo + pieceRows);
                            ctx.o3Ranges.add(action.o3Lo, action.o3Hi + 1);
                        }
                        case DROP -> {
                            // Nothing is written.
                        }
                        case KEEP -> {
                            final long pieceRows = O3CompositeMergeStrategy.getRowCount(bounds, action.pieceIndex);
                            final long pieceLo = O3CompositeMergeStrategy.getRowOffset(bounds, action.pieceIndex);
                            eMax += pieceRows;
                            ctx.pieceRanges.add(pieceLo, pieceLo + pieceRows);
                        }
                        case NEW_PIECE -> {
                            eMax += action.getO3RowCount();
                            ctx.o3Ranges.add(action.o3Lo, action.o3Hi + 1);
                        }
                        case MERGE -> {
                            final long pieceRows = O3CompositeMergeStrategy.getRowCount(bounds, action.pieceIndex);
                            final long pieceLo = O3CompositeMergeStrategy.getRowOffset(bounds, action.pieceIndex);
                            eMax += pieceRows + action.getO3RowCount();
                            ctx.pieceRanges.add(pieceLo, pieceLo + pieceRows);
                            ctx.o3Ranges.add(action.o3Lo, action.o3Hi + 1);
                        }
                    }
                }
                target.reserve(eMax, o3, ctx.o3Ranges, source, ctx.pieceRanges);
                for (int i = actionLo, actionCount = actions.size(); i < actionCount; i++) {
                    final O3CompositeMergeStrategy.Action action = actions.getQuick(i);
                    final long o3Rows = action.getO3RowCount();
                    switch (action.type) {
                        case APPEND -> {
                            // No shared-tail write order to protect here, so this is simply KEEP's piece
                            // copy followed by NEW_PIECE's O3 append, folded into one action.
                            final long pieceRows = O3CompositeMergeStrategy.getRowCount(bounds, action.pieceIndex);
                            final long pieceLo = O3CompositeMergeStrategy.getRowOffset(bounds, action.pieceIndex);
                            final long pieceHi = pieceLo + pieceRows;
                            source.shift(pieceLo, pieceHi);
                            FrameAlgebra.append(target, source, pieceLo, pieceHi, upcomingTableTxn, commitMode);
                            tableWriter.addPhysicallyWrittenRows(pieceRows);
                            e += pieceRows;
                            FrameAlgebra.append(target, o3, action.o3Lo, action.o3Hi + 1, upcomingTableTxn, commitMode);
                            tableWriter.addPhysicallyWrittenRows(o3Rows);
                            e += o3Rows;
                        }
                        case DROP -> {
                            // A replace-range commit's declared range covers this piece and this commit put
                            // no O3 rows of its own on it: it contributes nothing to the fresh directory
                            // either.
                        }
                        case KEEP -> {
                            final long pieceRows = O3CompositeMergeStrategy.getRowCount(bounds, action.pieceIndex);
                            final long pieceLo = O3CompositeMergeStrategy.getRowOffset(bounds, action.pieceIndex);
                            final long pieceHi = pieceLo + pieceRows;
                            // Unlike executeCompositePlan's KEEP, every piece has to be copied in, not
                            // just the ones this commit's rows touch.
                            source.shift(pieceLo, pieceHi);
                            FrameAlgebra.append(target, source, pieceLo, pieceHi, upcomingTableTxn, commitMode);
                            tableWriter.addPhysicallyWrittenRows(pieceRows);
                            e += pieceRows;
                        }
                        case NEW_PIECE -> {
                            FrameAlgebra.append(target, o3, action.o3Lo, action.o3Hi + 1, upcomingTableTxn, commitMode);
                            tableWriter.addPhysicallyWrittenRows(o3Rows);
                            e += o3Rows;
                        }
                        case MERGE -> {
                            final long pieceRows = O3CompositeMergeStrategy.getRowCount(bounds, action.pieceIndex);
                            final long pieceLo = O3CompositeMergeStrategy.getRowOffset(bounds, action.pieceIndex);
                            final long pieceHi = pieceLo + pieceRows;
                            final long maxMergeRows = pieceRows + o3Rows;
                            long mergeRows = maxMergeRows;
                            // The forecast's dedup index, when it built one, is the index this merge would build:
                            // both read the same source directory under the same column versions.
                            final boolean isForecastIndex = action.mergeIndexAddr != 0;
                            final long indexSize = isForecastIndex ? 0 : maxMergeRows * TIMESTAMP_MERGE_ENTRY_BYTES;
                            final long mergeIndexAddr = isForecastIndex
                                    ? action.mergeIndexAddr
                                    : Unsafe.malloc(indexSize, MemoryTag.NATIVE_O3);
                            try {
                                source.shift(pieceLo, pieceHi);
                                final FrameColumn timestampColumn = source.openColumn(metadata.getTimestampIndex());
                                try {
                                    final long pieceTimestampAddr = timestampColumn.getContiguousDataAddr(pieceHi);
                                    if (isForecastIndex) {
                                        mergeRows = action.projectedRows;
                                        final long duplicates = maxMergeRows - mergeRows;
                                        if (duplicates > 0) {
                                            tableWriter.addDedupRowsRemoved(duplicates);
                                        }
                                        // As below, a fully-duplicate merge still lands in the fresh directory.
                                    } else if (tableWriter.isCommitDedupMode()) {
                                        final long commitDedupSortVersion = tableWriter.getCommitDedupSortVersion();
                                        final boolean isPieceDedupSorted = commitDedupSortVersion != PartitionGeometryFile.DEDUP_SORT_VERSION_UNSET
                                                && O3CompositeMergeStrategy.getDedupSortVersion(bounds, action.pieceIndex) == commitDedupSortVersion;
                                        mergeRows = getDedupRows(
                                                partitionTimestamp,
                                                srcNameTxn,
                                                ctx.srcColumnVersions,
                                                pieceTimestampAddr,
                                                pieceLo,
                                                pieceHi - 1,
                                                sortedTimestampsAddr,
                                                action.o3Lo,
                                                action.o3Hi,
                                                oooColumns,
                                                tableWriter.getDedupCommitAddresses(),
                                                dedupColSinkAddr,
                                                tableWriter,
                                                Path.getThreadLocal2(pathToTable),
                                                mergeIndexAddr,
                                                isPieceDedupSorted
                                        );
                                        final long duplicates = maxMergeRows - mergeRows;
                                        if (duplicates > 0) {
                                            tableWriter.addDedupRowsRemoved(duplicates);
                                        }
                                        // A fully-duplicate merge does NOT degrade to a no-write here:
                                        // the piece's rows still have to land in the fresh directory.
                                    } else {
                                        Vect.mergeTwoLongIndexesAsc(
                                                pieceTimestampAddr,
                                                pieceLo,
                                                pieceRows,
                                                sortedTimestampsAddr + action.o3Lo * TIMESTAMP_MERGE_ENTRY_BYTES,
                                                o3Rows,
                                                mergeIndexAddr
                                        );
                                    }
                                    FrameAlgebra.merge(
                                            target,
                                            source,
                                            pieceLo,
                                            pieceHi,
                                            o3,
                                            action.o3Lo,
                                            action.o3Hi + 1,
                                            mergeIndexAddr,
                                            mergeRows,
                                            upcomingTableTxn,
                                            commitMode
                                    );
                                } finally {
                                    source.releaseColumn(timestampColumn);
                                }
                            } finally {
                                if (isForecastIndex) {
                                    action.freeMergeIndex();
                                } else {
                                    Unsafe.free(mergeIndexAddr, indexSize, MemoryTag.NATIVE_O3);
                                }
                            }
                            tableWriter.addPhysicallyWrittenRows(mergeRows);
                            e += mergeRows;
                        }
                    }
                }
                // Once for the whole directory, however many of the actions wrote each column file.
                target.sync();
            }
        }

        return e;
    }

    /**
     * Whether this commit should assemble a fresh, non-composite version instead of growing the partition's {@code
     * _geometry} chain.
     */
    private static boolean shouldAssembleFreshPartitionVersion(
            PartitionGeometry geometry,
            TxReader txReader,
            TableWriter tableWriter,
            int partitionIndex,
            O3CompositeMergeStrategy.Plan plan,
            boolean isPendingSquashSource
    ) {
        // The geometry ref packs four bits of generation, and a generation whose file still holds a record is one a
        // pinned reader may resolve out of, so it is not one a chain may open on or rotate to. With none left,
        // PartitionGeometry.publish throws - on a WAL apply that suspends the table, and RESUME re-throws, because
        // nothing reclaims a stray _geometry file in a directory that stays put. A fresh partition version is the
        // reclaim: a directory under a new nameTxn holds no _geometry file at all, so it starts with all sixteen
        // generations free. Asked here, before executeCompositePlan moves a byte, so the answer picks which path
        // writes this commit rather than having to unwind one that already wrote it. It covers the chain START of a
        // partition that is not composite yet as well as the rotation of one that is, which is why it precedes the
        // composite guard below.
        if (!geometry.hasGenerationForNextPublish(partitionIndex, plan.actions.size())) {
            final long committedRef = txReader.getGeometryRef(partitionIndex);
            LOG.info().$("assembling fresh partition version: geometry generations exhausted [table=")
                    .$(tableWriter.getTableToken())
                    .$(", partitionIndex=").$(partitionIndex)
                    // -1 when the partition is not composite yet, i.e. this commit would have STARTED the chain.
                    .$(", generation=").$(committedRef == -1L ? -1 : TxReader.geometryGeneration(committedRef))
                    .$(", generations=").$(TxReader.PARTITION_GEOMETRY_MAX_GENERATION + 1)
                    .I$();
            return true;
        }
        if (!txReader.isPartitionComposite(partitionIndex) || isPendingSquashSource) {
            return false;
        }
        return tableWriter.wouldBreachCompactionThresholds(partitionIndex, plan);
    }

    /**
     * Clusters the block's transaction ranges against ONE partition and returns the timestamps it is worth cutting at:
     * over all the transactions being applied together, which stretches of the partition does the work leave alone? No
     * single batch can see those cold stretches.
     */
    private static LongList clusterPartition(
            WalTxnClusterer clusterer,
            LongList bounds,
            long minPieceRows,
            TableWriter tableWriter
    ) {
        final int pieceCount = bounds.size() / O3CompositeMergeStrategy.LONGS_PER_BOUND;
        final long t0 = O3CompositeMergeStrategy.getTsLo(bounds, 0);
        final long t1 = O3CompositeMergeStrategy.getTsHi(bounds, pieceCount - 1);
        long rowCount = 0;
        for (int p = 0; p < pieceCount; p++) {
            rowCount += O3CompositeMergeStrategy.getRowCount(bounds, p);
        }

        clusterer.clear();
        final LongList txnRanges = tableWriter.getO3ClusterTxnRanges();
        for (int i = 0, n = txnRanges.size(); i < n; i += 2) {
            clusterer.addTxnRange(txnRanges.getQuick(i), txnRanges.getQuick(i + 1));
        }
        final CairoConfiguration configuration = tableWriter.getConfiguration();
        final long minBinDuration = Math.max(1, ColumnType.getTimestampDriver(tableWriter.getMetadata().getTimestampType())
                .fromMicros(configuration.getO3PartitionClusterBinWidth()));
        return clusterer.computeCuts(
                t0,
                t1,
                minBinDuration,
                configuration.getO3PartitionClusterMaxBins(),
                minPieceRows,
                rowCount
        );
    }

    /**
     * Resolves {@code cutTs} to a row of the piece by searching its own slice of the designated-timestamp column, then
     * cuts there.
     *
     * @param minRowsBelow         drop the cut when fewer real rows than this sit below it, whatever the estimate promised
     * @param minRowsAbove         drop the cut when fewer real rows than this sit above it
     * @param isSparingTouchedTail drop the cut when its upper half would start on the next piece's tsLo. Pieces may
     *                             TOUCH - the dedup-free tie rule founds a piece at the very timestamp the piece below
     *                             it ends on - but the geometry orders them by tsLo and refuses two founded at one
     *                             timestamp. A pre-split gains nothing from carving off that tie tail: a batch at the
     *                             shared timestamp is spared by the lower piece and merges into the one above. A
     *                             replace-range cut passes false: it has to carve the tail out to drop it. When the
     *                             carved half lies above the range it is kept instead, and the plan is written as a
     *                             fresh version - see {@link #hasPlannedTsLoTie}.
     * @return true when the cut was applied
     */
    private static boolean applyCutResolved(
            LongList bounds,
            int piece,
            long cutTs,
            long tsAddr,
            long e,
            long minRowsBelow,
            long minRowsAbove,
            boolean isSparingTouchedTail
    ) {
        final long rowOffset = O3CompositeMergeStrategy.getRowOffset(bounds, piece);
        final long rowCount = O3CompositeMergeStrategy.getRowCount(bounds, piece);
        if (rowCount < 2) {
            return false;
        }
        // tsAddr is mapped for exactly [0, e) file rows, and a piece reaching past e reads off the end -
        // on macOS the native binary search SIGBUSes rather than throwing, losing every Java-level detail.
        if (rowOffset < 0 || rowOffset + rowCount > e) {
            throw CairoException.critical(0).put("composite cut piece exceeds mapped extent [piece=").put(piece)
                    .put(", rowOffset=").put(rowOffset).put(", rowCount=").put(rowCount)
                    .put(", e=").put(e).put(", pieceCount=").put(bounds.size() / O3CompositeMergeStrategy.LONGS_PER_BOUND)
                    .put(']');
        }
        // SCAN_UP gives the FIRST row at or above cutTs - the insertion point on a miss, the lowest equal
        // row on a hit - so rows sharing the cut's timestamp are never split across the halves. A cut
        // outside the piece resolves to 0 or rowCount, which applyCut declines.
        final long row = Vect.boundedBinarySearch64Bit(
                tsAddr,
                cutTs,
                rowOffset,
                rowOffset + rowCount - 1,
                Vect.BIN_SEARCH_SCAN_UP
        );
        if (row <= rowOffset || row >= rowOffset + rowCount) {
            return false;
        }
        final long below = row - rowOffset;
        if (below < minRowsBelow || rowCount - below < minRowsAbove) {
            return false;
        }
        final long upperTsLo = Unsafe.getLong(tsAddr + row * Long.BYTES);
        final int pieceCount = bounds.size() / O3CompositeMergeStrategy.LONGS_PER_BOUND;
        if (isSparingTouchedTail && piece + 1 < pieceCount && O3CompositeMergeStrategy.getTsLo(bounds, piece + 1) == upperTsLo) {
            return false;
        }
        // Each half is bounded by its OWN rows, so a cut across a data gap leaves the gap owned by neither.
        return O3CompositeMergeStrategy.applyCut(
                bounds,
                piece,
                below,
                Unsafe.getLong(tsAddr + (row - 1) * Long.BYTES),
                upperTsLo
        );
    }

    private static long openTimestampColumnRO(
            Path pathToTable,
            long partitionTimestamp,
            long srcNameTxn,
            TableWriter tableWriter
    ) {
        final RecordMetadata metadata = tableWriter.getMetadata();
        final Path path = Path.getThreadLocal2(pathToTable);
        TableUtils.setPathForNativePartition(
                path,
                metadata.getTimestampType(),
                tableWriter.getPartitionBy(),
                partitionTimestamp,
                srcNameTxn
        );
        return TableUtils.openRO(
                tableWriter.getFilesFacade(),
                dFile(path, metadata.getColumnName(metadata.getTimestampIndex()), COLUMN_NAME_TXN_NONE),
                LOG
        );
    }

    /**
     * Records one piece of the geometry being built: {@code tsLo}, {@code tsHi}, {@code rowOffset},
     * {@code rowCount}, {@code writerTxn}, {@code lastWriteMicros}, {@code dedupSortVersion}, in the order
     * {@link PartitionGeometry#addPiece} takes them.
     */
    private static void addNewPiece(
            LongList piecesOut,
            long tsLo,
            long tsHi,
            long rowOffset,
            long rowCount,
            long writerTxn,
            long lastWriteMicros,
            long dedupSortVersion
    ) {
        piecesOut.add(tsLo, tsHi);
        piecesOut.add(rowOffset, rowCount);
        piecesOut.add(writerTxn, lastWriteMicros);
        piecesOut.add(dedupSortVersion);
    }

    /**
     * JOIN, inline: folds every run of list-adjacent pieces that are ALSO file-adjacent ({@code rowOffset == prevOffset
     * + prevCount}) into one, in a single forward pass.
     */
    static void foldAdjacentPieces(LongList pieces) {
        PartitionGeometry.foldAdjacentPieces(pieces, PIECES_STRIDE);
    }

    /**
     * Builds a replace-commit merge index for one row group: existing rows below replaceLo,
     * the O3 slice [o3Lo, o3Hi], then existing rows above replaceHi. Uses the layout of
     * {@link Vect#mergeTwoLongIndexesAsc} (bit 63 marks an existing row).
     *
     * @return the number of entries written to destAddr
     */
    public static long createReplaceMergeIndex(
            long srcTimestampAddr,
            long srcRowCount,
            long sortedTimestampsAddr,
            long o3Lo,
            long o3Hi,
            long replaceLo,
            long replaceHi,
            long destAddr
    ) {
        assert replaceLo <= replaceHi;
        final long prefixCount = replaceLo == Long.MIN_VALUE
                ? 0
                : Vect.boundedBinarySearch64Bit(srcTimestampAddr, replaceLo - 1, 0, srcRowCount - 1, Vect.BIN_SEARCH_SCAN_DOWN) + 1;
        final long suffixLo = Vect.boundedBinarySearch64Bit(srcTimestampAddr, replaceHi, 0, srcRowCount - 1, Vect.BIN_SEARCH_SCAN_DOWN) + 1;
        long written = 0;
        if (prefixCount > 0) {
            // An empty O3 index makes the native merge emit the existing rows only;
            // destAddr doubles as a valid, unread index pointer.
            Vect.mergeTwoLongIndexesAsc(srcTimestampAddr, 0, prefixCount, destAddr, 0, destAddr);
            written = prefixCount;
        }
        final long o3Count = o3Hi - o3Lo + 1;
        if (o3Count > 0) {
            Vect.memcpy(
                    destAddr + written * TIMESTAMP_MERGE_ENTRY_BYTES,
                    sortedTimestampsAddr + o3Lo * TIMESTAMP_MERGE_ENTRY_BYTES,
                    o3Count * TIMESTAMP_MERGE_ENTRY_BYTES
            );
            written += o3Count;
        }
        final long suffixCount = srcRowCount - suffixLo;
        if (suffixCount > 0) {
            final long suffixDest = destAddr + written * TIMESTAMP_MERGE_ENTRY_BYTES;
            Vect.mergeTwoLongIndexesAsc(srcTimestampAddr, suffixLo, suffixCount, suffixDest, 0, suffixDest);
            written += suffixCount;
        }
        return written;
    }

    /**
     * The O3-commit-only wrapper around {@link #processParquetPartition0}: applies it, then finishes the bookkeeping
     * (error count, done latch, partition-update counter) that coordinates this partition task with the rest of the
     * parallel commit.
     */
    public static void processParquetPartition(
            Path pathToTable,
            int timestampType,
            int partitionBy,
            ReadOnlyObjList<? extends MemoryCR> oooColumns,
            long srcOooLo,
            long srcOooHi,
            long partitionTimestamp,
            long sortedTimestampsAddr,
            TableWriter tableWriter,
            long srcNameTxn,
            long txn,
            long seqTxn,
            long partitionUpdateSinkAddr,
            long dedupColSinkAddr,
            long o3TimestampMin,
            O3Basket o3Basket,
            long newPartitionSize,
            long oldPartitionSize,
            long replaceLo,
            long replaceHi
    ) {
        try {
            processParquetPartition0(
                    pathToTable,
                    timestampType,
                    partitionBy,
                    oooColumns,
                    srcOooLo,
                    srcOooHi,
                    partitionTimestamp,
                    sortedTimestampsAddr,
                    tableWriter,
                    srcNameTxn,
                    txn,
                    seqTxn,
                    partitionUpdateSinkAddr,
                    dedupColSinkAddr,
                    o3TimestampMin,
                    o3Basket,
                    newPartitionSize,
                    oldPartitionSize,
                    replaceLo,
                    replaceHi
            );
        } catch (Throwable th) {
            tableWriter.o3BumpErrorCount(th);
        } finally {
            tableWriter.o3CountDownDoneLatch();
            tableWriter.o3ClockDownPartitionUpdateCount();
        }
    }

    /**
     * Decides update-vs-rewrite for a Parquet partition and applies it: decodes the existing row groups, computes a
     * merge plan against the O3 range {@code [srcOooLo, srcOooHi]} (which may be empty), and either updates the
     * existing {@code .parquet} file in place or rewrites it into a fresh txn-named directory.
     */
    static void processParquetPartition0(
            Path pathToTable,
            int timestampType,
            int partitionBy,
            ReadOnlyObjList<? extends MemoryCR> oooColumns,
            long srcOooLo,
            long srcOooHi,
            long partitionTimestamp,
            long sortedTimestampsAddr,
            TableWriter tableWriter,
            long srcNameTxn,
            long txn,
            long seqTxn,
            long partitionUpdateSinkAddr,
            long dedupColSinkAddr,
            long o3TimestampMin,
            O3Basket o3Basket,
            long newPartitionSize,
            long oldPartitionSize,
            long replaceLo,
            long replaceHi
    ) {
        // Number of rows to insert from the O3 segment into this partition.
        final TableRecordMetadata tableWriterMetadata = tableWriter.getMetadata();
        final TimestampDriver timestampDriver = ColumnType.getTimestampDriver(timestampType);
        Path path = Path.getThreadLocal(pathToTable);
        setPathForParquetPartition(path, timestampType, partitionBy, partitionTimestamp, srcNameTxn);

        final int partitionIndex = tableWriter.getPartitionIndexByTimestamp(partitionTimestamp);
        final long parquetFileSize = tableWriter.getPartitionParquetFileSize(partitionIndex);
        // rows the dedup or the replace range removed from the partition
        long removedRowCount = 0;
        final boolean isReplace = replaceLo <= replaceHi;
        // No-op and removal replace commits write no file; the outer finally publishes the result.
        boolean isReplaceNoop = false;
        boolean isReplaceRemoval = false;
        // the timestamp of the first row of the partition after a replace commit
        long resultMinTimestamp = Long.MAX_VALUE;
        long newParquetSize = parquetFileSize;
        long newParquetMetaFileSize;
        // whether the output is a new partition directory, decided as the output opens, see isOutputOpen
        boolean isRewrite = false;
        // Whether the merge opened its output, a new partition directory for a rewrite or the parquet
        // file and _pm of the partition for an in-place update. A SKIP commit that writes no row leaves
        // it closed, see isSkipMode below.
        boolean isOutputOpen = false;
        CairoConfiguration cairoConfiguration = tableWriter.getConfiguration();
        FilesFacade ff = tableWriter.getFilesFacade();
        final boolean isSync = tableWriter.getFlushCommitMode() != CommitMode.NOSYNC;
        final boolean isPowerLossDurable = CommitMode.isPowerLossDurable(tableWriter.getFlushCommitMode());
        final O3ParquetMergeContext ctx = PARQUET_MERGE_CONTEXT.get();
        ctx.clear();
        final ParquetPartitionDecoder partitionDecoder = ctx.getPartitionDecoder(cairoConfiguration);
        final RowGroupBuffers rowGroupBuffers = ctx.getRowGroupBuffers();
        final DirectIntList parquetColumns = ctx.getParquetColumns();
        final ParquetMetaFileReader parquetMetaReader = ctx.getParquetMetaReader();
        final PartitionUpdater partitionUpdater = ctx.getPartitionUpdater();
        long parquetSize = parquetFileSize;
        try {
            int parquetNameLen = path.size();
            int partitionDirLen = parquetNameLen - TableUtils.PARQUET_PARTITION_NAME.length() - 1;
            path.trimTo(partitionDirLen).concat(TableUtils.PARQUET_METADATA_FILE_NAME).$();

            ParquetMetaFileReader.openAndMapRO(ff, path.$(), parquetMetaReader);
            if (parquetMetaReader.getAddr() == 0 || !parquetMetaReader.resolveFooter(parquetFileSize)) {
                throw CairoException.critical(0)
                        .put("_pm tail does not match current parquet file size [path=").put(path)
                        .put(", parquetFileSize=").put(parquetFileSize).put(']');
            }
            parquetSize = parquetMetaReader.getParquetFileSize();
            path.trimTo(partitionDirLen).concat(TableUtils.PARQUET_PARTITION_NAME).$();

            long parquetAddr = 0;
            try {
                parquetAddr = TableUtils.mapRO(ff, path.$(), LOG, parquetSize, MemoryTag.MMAP_PARQUET_PARTITION_DECODER);
                partitionDecoder.of(
                        parquetMetaReader,
                        parquetAddr,
                        parquetSize,
                        MemoryTag.NATIVE_PARQUET_PARTITION_UPDATER
                );
                final ParquetMetaFileReader parquetMeta = partitionDecoder.metadata();
                final int parquetColumnCount = parquetMeta.getColumnCount();
                final int rowGroupCount = parquetMeta.getRowGroupCount();
                final long unusedBytes = parquetMeta.getUnusedBytes();

                // Build column-ID mapping between table schema and parquet file.
                // This allows O3 merge to work after ADD/DROP COLUMN: columns are
                // matched by their writer index (stored in QdbMeta, with legacy
                // field_id fallback), not by position.
                final int columnCount = tableWriterMetadata.getColumnCount();
                final IntIntHashMap parquetColIdToIdx = ctx.getParquetColIdToIdx();
                for (int i = 0; i < parquetColumnCount; i++) {
                    parquetColIdToIdx.put(partitionDecoder.metadata().getColumnId(i), i);
                }
                final IntList tableToParquetIdx = ctx.getTableToParquetIdx(columnCount);
                boolean hasMissingColumns = false;
                boolean hasTypeConvertedColumns = false;
                int mappedParquetColumns = 0;
                for (int i = 0; i < columnCount; i++) {
                    if (tableWriterMetadata.getColumnType(i) < 0) {
                        continue;
                    }
                    final int origWriterIndex = tableWriterMetadata.getColumnMetadata(i).getOriginalWriterIndex();
                    int parquetIdx = parquetColIdToIdx.get(origWriterIndex);
                    // Every parquet writer stores the column under its original writer index,
                    // so a type-converted column keeps matching by that index even after a
                    // rewrite has already materialized the new type. Compare the stored type
                    // as well, otherwise every O3 merge would rewrite the whole partition.
                    if (parquetIdx >= 0
                            && origWriterIndex != tableWriterMetadata.getColumnMetadata(i).getWriterIndex()
                            && (parquetMeta.getColumnType(parquetIdx) & ~ParquetColumnTypeConverter.PARQUET_SYMBOL_NOT_NULL_HINT)
                            != tableWriterMetadata.getColumnType(i)) {
                        hasTypeConvertedColumns = true;
                    }
                    tableToParquetIdx.setQuick(i, parquetIdx);
                    if (parquetIdx < 0) {
                        hasMissingColumns = true;
                    } else {
                        mappedParquetColumns++;
                    }
                }
                // Detect schema changes: missing columns (ADD COLUMN), extra
                // columns in the parquet file (DROP COLUMN), or type-converted
                // columns (ALTER COLUMN TYPE). All require a rewrite with the
                // updated target schema.
                final boolean hasExtraColumns = mappedParquetColumns < parquetColumnCount;
                final boolean hasSchemaChange = hasMissingColumns || hasExtraColumns || hasTypeConvertedColumns;
                // Legacy files (written before BOOLEAN/BYTE/SHORT/CHAR/SYMBOL became Optional) store these
                // no-null-sentinel columns as Required (parquet max def level 0, pages carry no
                // definition-level stream). A rewrite migrates the footer to Optional but raw-copies
                // non-overlapping row groups verbatim, leaving Required pages under an Optional footer,
                // which the reader then mis-decodes (value bytes consumed as def levels). When the source
                // carries any such column, force a full rewrite that re-encodes every row group through
                // the conversion path under the migrated Optional schema, so no Required page survives.
                // New (already Optional) files report a positive max def level and keep the raw-copy path.
                // Similarly, when a schema change installs a new target schema whose array encoding
                // (raw BYTE_ARRAY vs nested Parquet LIST) disagrees with an existing array column in
                // the source file, raw-copying untouched row groups would place raw chunks under a
                // LIST footer (or vice versa); force a full re-encode in that case too.
                final boolean forceFullReencode = hasLegacyRequiredNoSentinelColumn(partitionDecoder.metadata(), parquetColumnCount)
                        || (hasSchemaChange && hasMismatchedArrayEncoding(
                        parquetMeta,
                        tableWriterMetadata,
                        tableToParquetIdx,
                        cairoConfiguration.isPartitionEncoderParquetRawArrayEncoding()
                ));
                // QuestDB 9.3.4 - 10.0.1 merged O3 rows in place without resetting the column tops in _cv. The
                // rewrite path heals such a partition: its commit zeroes every column top and the indexes are
                // rebuilt from row 0 in the new directory.
                final boolean hasStaleColumnTops = hasStaleColumnTops(tableWriter, tableWriterMetadata, parquetMeta, tableToParquetIdx, partitionTimestamp);

                assert rowGroupCount > 0;

                final int timestampIndex = tableWriterMetadata.getTimestampIndex();
                final int timestampColumnType = tableWriterMetadata.getColumnType(timestampIndex);
                assert ColumnType.isTimestamp(timestampColumnType);

                // The row group size of the initial partition encoder, the merge strategy sizes row groups by it
                final int rowGroupSize = normalizeParquetRowGroupSize(cairoConfiguration.getPartitionEncoderParquetRowGroupSize());
                final long rowGroupMaxBytes = cairoConfiguration.getPartitionEncoderParquetRowGroupMaxBytes();

                // When a timestamp value straddles a row-group boundary that the O3 batch
                // also lands on, computeMergeActions coalesces the tied row groups into a
                // single multi-group MERGE. That merge re-encodes fewer (or differently
                // sized) row groups than it consumed. The update-mode MERGE path does not
                // remove the absorbed row groups, so it requires the rewrite path.
                //
                // Coalescing only matters for deduplicating commits: it exists so a dedup
                // key at the shared timestamp is compared against every existing copy
                // across the tied groups. Without dedup computeMergeActions gives the O3 rows
                // at the shared timestamp to the last tied group, after every stored row of
                // that timestamp, as native does, so a non-deduplicating commit must NOT pay
                // the forced rewrite. This gate must stay in lockstep with the
                // coalesceBoundaryTies flag passed to computeMergeActions below.
                final boolean isCommitDedup = tableWriter.isCommitDedupMode();
                final int tieTimestampParquetIdx = tableToParquetIdx.getQuick(timestampIndex);
                final boolean hasCoalescableTie = isCommitDedup
                        && tieTimestampParquetIdx >= 0
                        && hasCoalescableBoundaryTie(
                        partitionDecoder,
                        parquetMeta,
                        rowGroupCount,
                        tieTimestampParquetIdx,
                        sortedTimestampsAddr,
                        srcOooLo,
                        srcOooHi
                );

                // Build row group bounds for merge strategy computation.
                // Use the parquet-side column index (not the table-side index)
                // because the decoder resolves columns by their position in the
                // parquet file schema, which may differ after ADD/DROP COLUMN.
                // Read timestamp statistics when available (fast path). Fall back
                // to rowGroupMinTimestamp/rowGroupMaxTimestamp which decode actual
                // data when statistics are absent
                final int timestampParquetIdx = tableToParquetIdx.getQuick(timestampIndex);
                assert timestampParquetIdx >= 0 : "timestamp column missing from parquet file";
                final LongList rowGroupBounds = ctx.getRowGroupBounds();
                parquetColumns.clear();
                parquetColumns.add(timestampParquetIdx);
                parquetColumns.add(timestampColumnType);

                long partitionMaxTimestamp = Long.MIN_VALUE;
                for (int rg = 0; rg < rowGroupCount; rg++) {
                    final long rgMin, rgMax;
                    final ParquetMetaFileReader meta = partitionDecoder.metadata();
                    final int statFlags = meta.getChunkStatFlags(rg, timestampParquetIdx);
                    final boolean hasTimestampStats = (statFlags & 0x03) == 0x03 && (statFlags & 0x18) == 0x18;
                    if (hasTimestampStats) {
                        rgMin = meta.getChunkMinStat(rg, timestampParquetIdx);
                        rgMax = meta.getChunkMaxStat(rg, timestampParquetIdx);
                    } else {
                        rgMin = partitionDecoder.rowGroupMinTimestamp(rg, timestampParquetIdx);
                        rgMax = partitionDecoder.rowGroupMaxTimestamp(rg, timestampParquetIdx);
                    }
                    O3ParquetMergeStrategy.addRowGroupBounds(rowGroupBounds, rgMin, rgMax, meta.getRowGroupSize(rg));
                    partitionMaxTimestamp = Math.max(partitionMaxTimestamp, rgMax);
                }
                parquetColumns.clear();

                // Compute merge actions (scratch lists are reused across calls within the same partition)
                final ObjList<O3ParquetMergeStrategy.MergeAction> actionsBuf = ctx.getActionsBuf();
                int actionCount = O3ParquetMergeStrategy.computeMergeActions(
                        rowGroupBounds,
                        sortedTimestampsAddr,
                        srcOooLo,
                        srcOooHi,
                        rowGroupSize / 4,
                        rowGroupSize,
                        actionsBuf,
                        ctx.getRgO3Ranges(),
                        ctx.getGapO3Ranges(),
                        // Must match the hasCoalescableTie rewrite gate above: update-mode
                        // MERGE cannot remove absorbed row groups. Ties matter only with O3 rows.
                        isCommitDedup && srcOooLo <= srcOooHi,
                        replaceLo,
                        replaceHi
                );

                boolean hasDrop = false;
                if (isReplace) {
                    // Downgrade a filter-only MERGE whose range holds none of the row group's
                    // rows to a COPY, so it does not re-encode the row group unchanged.
                    // computeMergeActions makes a filter-only MERGE only of a row group the range
                    // intersects without covering, so when the range holds the row group's min or
                    // max row, that row is in range: only a range strictly inside the row group
                    // needs its timestamps decoded.
                    parquetColumns.clear();
                    parquetColumns.add(timestampParquetIdx);
                    parquetColumns.add(timestampColumnType);
                    for (int i = 0; i < actionCount; i++) {
                        final O3ParquetMergeStrategy.MergeAction action = actionsBuf.getQuick(i);
                        if (action.type == O3ParquetMergeStrategy.ActionType.MERGE && action.getO3RowCount() == 0) {
                            assert action.rowGroupIndex == action.rowGroupIndexHi;
                            final int rg = action.rowGroupIndex;
                            final long rgMin = O3ParquetMergeStrategy.getRowGroupMin(rowGroupBounds, rg);
                            final long rgMax = O3ParquetMergeStrategy.getRowGroupMax(rowGroupBounds, rg);
                            assert rgMin <= replaceHi && rgMax >= replaceLo;
                            if (rgMin < replaceLo && rgMax > replaceHi) {
                                final int rgRowCount = (int) O3ParquetMergeStrategy.getRowGroupRowCount(rowGroupBounds, rg);
                                if (!hasRowInReplaceRange(partitionDecoder, rowGroupBuffers, parquetColumns, rg, rgRowCount, replaceLo, replaceHi)) {
                                    action.setCopyRowGroupSlice(rg, 0, rgRowCount - 1);
                                }
                            }
                        }
                    }
                    parquetColumns.clear();

                    boolean isAllDropped = true;
                    boolean isAllCopied = true;
                    for (int i = 0; i < actionCount; i++) {
                        final O3ParquetMergeStrategy.ActionType type = actionsBuf.getQuick(i).type;
                        hasDrop |= type == O3ParquetMergeStrategy.ActionType.DROP;
                        isAllDropped &= type == O3ParquetMergeStrategy.ActionType.DROP;
                        isAllCopied &= type == O3ParquetMergeStrategy.ActionType.COPY_ROW_GROUP_SLICE;
                    }
                    if (isAllCopied) {
                        // The range misses every row and brings no rows (COPY_O3 would
                        // break isAllCopied): leave the partition as it is.
                        isReplaceNoop = true;
                        resultMinTimestamp = O3ParquetMergeStrategy.getRowGroupMin(rowGroupBounds, 0);
                        O3ParquetCounters.onReplaceNoop();
                        LOG.info().$("parquet replace commit leaves partition unchanged [table=").$(tableWriter.getTableToken())
                                .$(", partition=").$ts(timestampDriver, partitionTimestamp)
                                .I$();
                        return;
                    }
                    if (isAllDropped) {
                        isReplaceRemoval = true;
                        O3ParquetCounters.onReplaceRemoval();
                        LOG.info().$("parquet replace commit removes partition [table=").$(tableWriter.getTableToken())
                                .$(", partition=").$ts(timestampDriver, partitionTimestamp)
                                .I$();
                        return;
                    }
                }

                // Whether the commit rewrites the file instead of updating it in place, whatever
                // bytes it leaves dead. The dead-bytes gate decides the rest where the output
                // opens, see isDeadBytesOverLimit().
                // A single-row-group file always triggers a rewrite: any O3 merge
                // replaces its only row group, leaving 100% of the original payload
                // as dead bytes.
                // Schema mismatch (hasSchemaChange) also forces rewrite: in update
                // mode, untouched row groups would retain the old column layout while
                // the footer schema uses the new target schema, producing a malformed
                // Parquet file.
                // An index whose committed name is at or above txn forces a rewrite too: the
                // in-place rebuild would name its new version txn, see isForeignParquetIndex().
                final boolean isRewriteForced = hasSchemaChange
                        || forceFullReencode
                        || hasStaleColumnTops
                        || rowGroupCount == 1
                        || hasCoalescableTie
                        || hasForeignParquetIndex(tableWriter, tableWriterMetadata, partitionTimestamp, txn)
                        || hasLiveIndexUnderColumnTop(tableWriter, tableWriterMetadata, ff, path, partitionTimestamp, oldPartitionSize);
                // the bytes of the file that are dead after the commit: the output adds the bytes
                // that the commit leaves dead when it opens, see getProjectedDeadBytes()
                long projectedUnusedBytes = unusedBytes;

                // the last O3 row at or below the partition max, srcOooLo - 1 when there is none
                final long o3HiUpToPartitionMax = srcOooLo <= srcOooHi
                        ? Vect.boundedBinarySearchIndexT(sortedTimestampsAddr, partitionMaxTimestamp, srcOooLo, srcOooHi, Vect.BIN_SEARCH_SCAN_DOWN)
                        : srcOooLo - 1;

                // Execute merge actions.
                // metadataPosition tracks the final row group index in the output file.
                // Actions are in timestamp order: each action except DROP occupies one
                // position. In end(), replacements (MERGE) and removals (DROP) apply in
                // original index space first, then insertions (COPY_O3 / MERGE split
                // chunks) in ascending final position via Vec::insert.
                //
                // mergeDstBufs holds reusable destination buffers shared across MERGE actions.
                // Layout per column: [primaryAddr, primarySize, secondaryAddr, secondarySize].
                // Buffers grow as needed and are freed after all actions complete.
                final int colCount = tableWriterMetadata.getColumnCount();
                final LongList mergeDstBufs = ctx.getMergeDstBufs(colCount);
                // the getters zero the lists, a row group merge that a step below prepares and keeps lives in them
                final LongList nullBufs = ctx.getNullBufs(colCount);
                final LongList srcPtrs = ctx.getSrcPtrs(colCount);
                final PartitionDescriptor chunkDescriptor = ctx.getChunkDescriptor();
                int metadataPosition = 0;
                // the output row where the current action starts
                long outputRowOffset = 0;
                try {
                    // The output keeps the column tops below this row count, see computeColumnTopRowLimit(). When the
                    // count needs the stored timestamps of a row group, it prepares the first stage of the merge of that
                    // row group and keeps it: the UPSERT identity check and the merge loop complete it, and no step
                    // decodes those timestamps again.
                    final long columnTopRowLimit = computeColumnTopRowLimit(
                            actionsBuf,
                            rowGroupBounds,
                            sortedTimestampsAddr,
                            srcOooLo,
                            isCommitDedup,
                            replaceLo,
                            replaceHi,
                            parquetColumns,
                            oooColumns,
                            tableWriter,
                            partitionDecoder,
                            timestampIndex,
                            partitionTimestamp,
                            tableWriterMetadata,
                            dedupColSinkAddr,
                            tableToParquetIdx,
                            nullBufs,
                            srcPtrs,
                            ctx
                    );

                    // In SKIP mode the dedup keeps every existing row and drops each O3 row
                    // that matches one, so a MERGE whose O3 rows the dedup all drops
                    // reproduces its row groups as they are. Such a merge decodes only the
                    // designated timestamp and the dedup key columns, and leaves the row
                    // groups as they are: an update keeps them in place, a rewrite copies
                    // them. The partition output opens at the first action that writes rows,
                    // a MERGE that keeps an O3 row or a COPY_O3. When no action does, the
                    // partition stays as it is, with no file written, as a native partition
                    // does in TableWriter. Other commits write every merged row group, the
                    // output opens upfront.
                    // An UPSERT commit runs in SKIP mode too when every O3 row at or below the
                    // partition max replaces a row with identical values: keeping the stored row
                    // gives the same rows, and native turns such a commit into a noop or an
                    // append, which keeps every column top. Such a commit then leaves the
                    // partition as it is instead of re-encoding the row groups it resends, and
                    // the columns without a NULL value (BOOLEAN, BYTE, SHORT) keep their tops,
                    // which a merge would turn into 0/false. When the commit runs in SKIP mode,
                    // the merge loop leaves every MERGE up to the max as
                    // stored and completes what the check prepared of the MERGE that also takes
                    // the O3 rows past the max. When a later MERGE changes the partition, the
                    // merge loop leaves the row groups of the identical MERGEs before it as they
                    // are, unless they hold a NULL of such a column that their merge writes as
                    // 0/false, and completes what the check prepared of the MERGE where it stops,
                    // when it merges nothing before it. Either way it does not decode that row
                    // group again. Whether the merge of the first MERGE writes such NULLs, which
                    // may be the rows of the kept column top, the partition updater tells once
                    // the output opens.
                    // A rewrite that copies row groups through ParquetRowGroupMaterializer
                    // decodes them into the buffers of the columns past the keys, so the check
                    // keeps those columns only when it does not.
                    // The dead-bytes gate decides where the output opens, once the commit knows
                    // which MERGEs leave their row groups as stored, see getProjectedDeadBytes().
                    final boolean isSkipMode = tableWriter.isCommitDedupSkipMode()
                            || (isCommitDedup
                            && columnTopRowLimit != Long.MAX_VALUE
                            && isUpsertIdenticalUpToPartitionMax(
                            actionsBuf,
                            actionCount,
                            o3HiUpToPartitionMax,
                            hasTypeConvertedColumns || forceFullReencode,
                            rowGroupSize,
                            parquetColumns,
                            oooColumns,
                            sortedTimestampsAddr,
                            tableWriter,
                            partitionDecoder,
                            timestampIndex,
                            partitionTimestamp,
                            tableWriterMetadata,
                            dedupColSinkAddr,
                            tableToParquetIdx,
                            nullBufs,
                            srcPtrs,
                            ctx
                    ));
                    // the UPSERT identity check is done, the merge it or computeColumnTopRowLimit() kept may sort its keys
                    sortPendingMergeKeys(tableWriter, dedupColSinkAddr, ctx);
                    if (!isSkipMode) {
                        // Every DROP and every MERGE but the ones the identity check leaves as stored. The partition
                        // updater settles the kept-top MERGE only once the output opens, so the projection does not
                        // count it even when the merge loop merges it below: a lower bound
                        projectedUnusedBytes = unusedBytes + getProjectedDeadBytes(actionsBuf, 0, actionCount, parquetMeta, ctx);
                        isRewrite = isRewriteForced || isDeadBytesOverLimit(projectedUnusedBytes, parquetSize, cairoConfiguration);
                        if (isReplace && isRewrite) {
                            // In rewrite mode, convert MERGE actions whose existing row groups are
                            // completely covered by [replaceLo, replaceHi] into DROP + clean
                            // rowGroupSize-chunked COPY_O3 actions, coalescing adjacent O3 ranges
                            // across dropped row groups so wide/full replaces neither decode doomed
                            // rows nor fragment into tiny gap row groups.
                            actionCount = coalesceFullyReplacedActions(
                                    actionsBuf,
                                    actionCount,
                                    rowGroupBounds,
                                    replaceLo,
                                    replaceHi,
                                    rowGroupSize,
                                    ctx.getCoalesceActionsBuf()
                            );
                            for (int i = 0; i < actionCount; i++) {
                                if (actionsBuf.getQuick(i).type == O3ParquetMergeStrategy.ActionType.DROP) {
                                    hasDrop = true;
                                    break;
                                }
                            }
                        }
                        // set before the call, so that the cleanup covers an output that opened partially
                        isOutputOpen = true;
                        openParquetOutput(
                                path,
                                pathToTable,
                                timestampType,
                                partitionBy,
                                partitionTimestamp,
                                srcNameTxn,
                                txn,
                                seqTxn,
                                isRewrite,
                                parquetFileSize,
                                parquetSize,
                                unusedBytes,
                                projectedUnusedBytes,
                                hasDrop,
                                hasSchemaChange,
                                hasStaleColumnTops,
                                forceFullReencode,
                                timestampIndex,
                                columnTopRowLimit,
                                parquetMetaReader,
                                partitionUpdater,
                                tableWriter,
                                ctx
                        );
                        final int keptTopMergeAction = ctx.getKeptTopMergeAction();
                        if (keptTopMergeAction > -1 && !isKeptTopMergeUnchanged(actionsBuf.getQuick(keptTopMergeAction), parquetMeta, partitionUpdater)) {
                            // The merge of the first MERGE writes its NULLs as 0/false, see
                            // isUpsertIdenticalUpToPartitionMax(): the merge loop merges it, and then the MERGE where
                            // the identity check stopped from the start, in the buffers of what the check kept
                            ctx.mergeKeptTopMergeAction();
                            ctx.freeRowGroupMerge();
                        }
                    }
                    for (int i = 0; i < actionCount; i++) {
                        final O3ParquetMergeStrategy.MergeAction action = actionsBuf.getQuick(i);
                        final boolean isMerge = action.type == O3ParquetMergeStrategy.ActionType.MERGE;
                        // whether the UPSERT identity check found that the merge reproduces the row groups as
                        // stored, see isUpsertIdenticalUpToPartitionMax()
                        final boolean isUnchangedMerge = isMerge && ctx.isUnchangedMergeAction(i);
                        try {
                            // Whether the action writes rows: a COPY_O3 does, a MERGE does unless in
                            // SKIP mode the dedup drops all of its O3 rows, see isSkipMode.
                            boolean isWrite = action.type == O3ParquetMergeStrategy.ActionType.COPY_O3;
                            int rgSize = 0;
                            long mergeDuplicates = 0;
                            // whether the first stage of the merge prepared the designated timestamp and the
                            // dedup key columns only, see mergeRowGroupWrite()
                            boolean isMergeKeyColumnsOnly = isSkipMode;
                            if (isMerge) {
                                // A coalesced action spans row groups [rowGroupIndex..rowGroupIndexHi]
                                // (a single group when they are equal). Sum their row counts so the
                                // merge decodes and dedups the whole run as one unit.
                                long rgRowCount = 0;
                                for (int g = action.rowGroupIndex; g <= action.rowGroupIndexHi; g++) {
                                    rgRowCount += partitionDecoder.metadata().getRowGroupSize(g);
                                }
                                assert rgRowCount <= Integer.MAX_VALUE;
                                rgSize = (int) rgRowCount;
                                LOG.info()
                                        .$("parquet merge row group [table=").$(tableWriter.getTableToken())
                                        .$(", partition=").$ts(timestampDriver, partitionTimestamp)
                                        .$(", rg=").$(action.rowGroupIndex)
                                        .$(", rgHi=").$(action.rowGroupIndexHi)
                                        .$(", dataRows=").$(rgSize)
                                        .$(", o3Rows=").$(action.getO3RowCount())
                                        .$(", rgMin=").$ts(timestampDriver, O3ParquetMergeStrategy.getRowGroupMin(rowGroupBounds, action.rowGroupIndex))
                                        .$(", rgMax=").$ts(timestampDriver, O3ParquetMergeStrategy.getRowGroupMax(rowGroupBounds, action.rowGroupIndexHi))
                                        .I$();
                                if (isUnchangedMerge) {
                                    // every O3 row of the merge replaces a stored row
                                    mergeDuplicates = action.getO3RowCount();
                                } else if (i == ctx.getPreparedMergeActionIndex()) {
                                    // computeColumnTopRowLimit() or the UPSERT identity check prepared the merge, see
                                    // isUpsertIdenticalUpToPartitionMax()
                                    mergeDuplicates = ctx.getPreparedMergeDuplicateCount();
                                    isMergeKeyColumnsOnly = ctx.isPreparedMergeKeyColumnsOnly();
                                } else {
                                    mergeDuplicates = mergeRowGroupPrepare(
                                            parquetColumns,
                                            oooColumns,
                                            sortedTimestampsAddr,
                                            tableWriter,
                                            partitionDecoder,
                                            rgSize,
                                            action.rowGroupIndex,
                                            action.rowGroupIndexHi,
                                            timestampIndex,
                                            partitionTimestamp,
                                            action.o3Lo,
                                            action.o3Hi,
                                            tableWriterMetadata,
                                            dedupColSinkAddr,
                                            tableToParquetIdx,
                                            nullBufs,
                                            srcPtrs,
                                            isSkipMode,
                                            isSkipMode,
                                            replaceLo,
                                            replaceHi,
                                            ctx
                                    );
                                }
                                // a replace merge removes the stored rows in its range, which are no dedup duplicates
                                if (mergeDuplicates > 0 && !isReplace) {
                                    tableWriter.addDedupRowsRemoved(mergeDuplicates);
                                }
                                removedRowCount += mergeDuplicates;
                                isWrite = !isUnchangedMerge && (!isSkipMode || mergeDuplicates < action.getO3RowCount());
                                if (resultMinTimestamp == Long.MAX_VALUE) {
                                    // the first merged row, or the first stored row of a row group the merge keeps
                                    resultMinTimestamp = isWrite
                                            ? Unsafe.getLong(ctx.getMergeIndexAddr())
                                            : O3ParquetMergeStrategy.getRowGroupMin(rowGroupBounds, action.rowGroupIndex);
                                }
                            }

                            if (isWrite && !isOutputOpen) {
                                // The actions before this one dropped all their O3 rows, and removedRowCount
                                // includes the duplicates of this one. When it counts every O3 row at or below
                                // the partition max, the commit only appends past the partition end: native
                                // turns such a commit into an append, which keeps every column top
                                final long o3RowsUpToPartitionMax = o3HiUpToPartitionMax - srcOooLo + 1;
                                // The actions before this one wrote nothing, and the dedup of a later MERGE runs
                                // after the output opens: the projection counts this action alone, a lower bound
                                projectedUnusedBytes = unusedBytes + getProjectedDeadBytes(actionsBuf, i, i + 1, parquetMeta, ctx);
                                isRewrite = isRewriteForced || isDeadBytesOverLimit(projectedUnusedBytes, parquetSize, cairoConfiguration);
                                // set before the call, so that the cleanup covers an output that opened partially
                                isOutputOpen = true;
                                openParquetOutput(
                                        path,
                                        pathToTable,
                                        timestampType,
                                        partitionBy,
                                        partitionTimestamp,
                                        srcNameTxn,
                                        txn,
                                        seqTxn,
                                        isRewrite,
                                        parquetFileSize,
                                        parquetSize,
                                        unusedBytes,
                                        projectedUnusedBytes,
                                        hasDrop,
                                        hasSchemaChange,
                                        hasStaleColumnTops,
                                        forceFullReencode,
                                        timestampIndex,
                                        removedRowCount == o3RowsUpToPartitionMax ? Long.MAX_VALUE : columnTopRowLimit,
                                        parquetMetaReader,
                                        partitionUpdater,
                                        tableWriter,
                                        ctx
                                );
                                if (isRewrite) {
                                    // the row groups of the actions before this one are unchanged, the
                                    // new file starts with them
                                    copyUnchangedRowGroupsToRewrite(
                                            actionsBuf,
                                            i,
                                            ctx,
                                            partitionDecoder,
                                            partitionUpdater,
                                            tableWriterMetadata,
                                            tableToParquetIdx,
                                            rowGroupBounds,
                                            tableWriter,
                                            partitionTimestamp,
                                            hasSchemaChange,
                                            hasTypeConvertedColumns,
                                            forceFullReencode
                                    );
                                }
                            }

                            switch (action.type) {
                                case MERGE -> {
                                    if (isWrite) {
                                        final int numOutputRGs = mergeRowGroupWrite(
                                                chunkDescriptor,
                                                partitionUpdater,
                                                parquetColumns,
                                                oooColumns,
                                                tableWriter,
                                                partitionDecoder,
                                                rgSize,
                                                action.rowGroupIndex,
                                                action.rowGroupIndexHi,
                                                timestampIndex,
                                                action.o3Lo,
                                                action.o3Hi,
                                                tableWriterMetadata,
                                                rowGroupSize,
                                                rowGroupMaxBytes,
                                                metadataPosition,
                                                outputRowOffset,
                                                mergeDstBufs,
                                                tableToParquetIdx,
                                                nullBufs,
                                                srcPtrs,
                                                isMergeKeyColumnsOnly,
                                                ctx
                                        );
                                        tableWriter.addPhysicallyWrittenRows(rgSize + action.getO3RowCount() - mergeDuplicates);
                                        metadataPosition += numOutputRGs;
                                        outputRowOffset += rgSize + action.getO3RowCount() - mergeDuplicates;
                                    } else {
                                        LOG.info()
                                                .$(isUnchangedMerge
                                                        ? "parquet row group unchanged, o3 rows identical to stored rows [table="
                                                        : "parquet row group unchanged, dedup dropped all o3 rows [table=")
                                                .$(tableWriter.getTableToken())
                                                .$(", partition=").$ts(timestampDriver, partitionTimestamp)
                                                .$(", rg=").$(action.rowGroupIndex)
                                                .$(", rgHi=").$(action.rowGroupIndexHi)
                                                .I$();
                                        if (isRewrite && isOutputOpen) {
                                            long rowGroupRowOffset = outputRowOffset;
                                            for (int rg = action.rowGroupIndex; rg <= action.rowGroupIndexHi; rg++) {
                                                copyRowGroupToRewrite(
                                                        ctx,
                                                        partitionDecoder,
                                                        partitionUpdater,
                                                        rg,
                                                        metadataPosition++,
                                                        rowGroupRowOffset,
                                                        tableWriterMetadata,
                                                        tableToParquetIdx,
                                                        rowGroupBounds,
                                                        tableWriter,
                                                        partitionTimestamp,
                                                        hasSchemaChange,
                                                        hasTypeConvertedColumns,
                                                        forceFullReencode
                                                );
                                                rowGroupRowOffset += partitionDecoder.metadata().getRowGroupSize(rg);
                                            }
                                        } else {
                                            // An update keeps the row groups in place. A rewrite whose output
                                            // is not open yet copies them when the output opens.
                                            metadataPosition += action.rowGroupIndexHi - action.rowGroupIndex + 1;
                                        }
                                        outputRowOffset += rgSize;
                                    }
                                }
                                case COPY_ROW_GROUP_SLICE -> {
                                    if (resultMinTimestamp == Long.MAX_VALUE) {
                                        resultMinTimestamp = O3ParquetMergeStrategy.getRowGroupMin(rowGroupBounds, action.rowGroupIndex);
                                    }
                                    final long copyRgRowCount = partitionDecoder.metadata().getRowGroupSize(action.rowGroupIndex);
                                    // The merge strategy always produces full-range COPY_ROW_GROUP_SLICE
                                    // actions (the entire row group). Partial slicing is not supported.
                                    assert action.rgLo == 0 && action.rgHi == copyRgRowCount - 1
                                            : "partial row group slice not supported, rg=" + action.rowGroupIndex
                                            + " range=[" + action.rgLo + "," + action.rgHi + "] size=" + copyRgRowCount;
                                    if (isRewrite && isOutputOpen) {
                                        // Rewrite mode: every row group must be written to the new file.
                                        copyRowGroupToRewrite(
                                                ctx,
                                                partitionDecoder,
                                                partitionUpdater,
                                                action.rowGroupIndex,
                                                metadataPosition,
                                                outputRowOffset,
                                                tableWriterMetadata,
                                                tableToParquetIdx,
                                                rowGroupBounds,
                                                tableWriter,
                                                partitionTimestamp,
                                                hasSchemaChange,
                                                hasTypeConvertedColumns,
                                                forceFullReencode
                                        );
                                    }
                                    // Update mode: full row groups stay in place, nothing to do. A rewrite
                                    // whose output is not open yet copies the row group when the output opens.
                                    metadataPosition++;
                                    outputRowOffset += copyRgRowCount;
                                }
                                case COPY_O3 -> {
                                    if (resultMinTimestamp == Long.MAX_VALUE) {
                                        resultMinTimestamp = getTimestampIndexValue(sortedTimestampsAddr, action.o3Lo);
                                    }
                                    final long o3RowCount = action.o3Hi - action.o3Lo + 1;
                                    final long estimatedBytes = estimateO3RangeBytes(oooColumns, tableWriterMetadata, action.o3Lo, action.o3Hi);
                                    final int o3Chunks = getByteChunkCount(o3RowCount, estimatedBytes, rowGroupMaxBytes);
                                    final long baseChunkSize = o3RowCount / o3Chunks;
                                    final long extraRows = o3RowCount % o3Chunks;
                                    long chunkLo = action.o3Lo;
                                    for (int chunk = 0; chunk < o3Chunks; chunk++) {
                                        final long chunkRows = baseChunkSize + (chunk < extraRows ? 1 : 0);
                                        final long chunkHi = chunkLo + chunkRows - 1;
                                        LOG.info()
                                                .$("parquet add row group from o3 [table=").$(tableWriter.getTableToken())
                                                .$(", partition=").$ts(timestampDriver, partitionTimestamp)
                                                .$(", rows=").$(chunkRows)
                                                .$(", o3Min=").$ts(timestampDriver, Unsafe.getLong(sortedTimestampsAddr + chunkLo * TIMESTAMP_MERGE_ENTRY_BYTES))
                                                .$(", o3Max=").$ts(timestampDriver, Unsafe.getLong(sortedTimestampsAddr + chunkHi * TIMESTAMP_MERGE_ENTRY_BYTES))
                                                .I$();
                                        copyO3ToRowGroup(
                                                ctx,
                                                partitionUpdater,
                                                oooColumns,
                                                sortedTimestampsAddr,
                                                tableWriter,
                                                timestampIndex,
                                                chunkLo,
                                                chunkHi,
                                                tableWriterMetadata,
                                                metadataPosition,
                                                outputRowOffset
                                        );
                                        tableWriter.addPhysicallyWrittenRows(chunkRows);
                                        metadataPosition++;
                                        outputRowOffset += chunkRows;
                                        chunkLo = chunkHi + 1;
                                    }
                                }
                                case DROP -> {
                                    // replace commits only, which open the output upfront
                                    assert isOutputOpen;
                                    final long droppedRows = partitionDecoder.metadata().getRowGroupSize(action.rowGroupIndex);
                                    if (!isRewrite) {
                                        // Update mode: the next footer omits the row group, its
                                        // bytes become unused space. Rewrite mode: not copying
                                        // the row group removes it.
                                        partitionUpdater.removeRowGroup(action.rowGroupIndex);
                                    }
                                    // metadataPosition and outputRowOffset stay: a DROP produces no output row group
                                    LOG.info()
                                            .$("parquet drop row group [table=").$(tableWriter.getTableToken())
                                            .$(", partition=").$ts(timestampDriver, partitionTimestamp)
                                            .$(", rg=").$(action.rowGroupIndex)
                                            .$(", rows=").$(droppedRows)
                                            .$(", inPlace=").$(!isRewrite)
                                            .I$();
                                    O3ParquetCounters.onDrop(!isRewrite);
                                    removedRowCount += droppedRows;
                                }
                            }
                        } finally {
                            // an unchanged merge prepared nothing, the merge that the identity check kept for a
                            // later action stays
                            if (isMerge && !isUnchangedMerge) {
                                ctx.freeRowGroupMerge();
                            }
                        }
                    }
                } finally {
                    // the merge that computeColumnTopRowLimit() or the UPSERT identity check kept, when a step
                    // before the merge loop reached it failed; the merges of the loop free their own
                    ctx.freeRowGroupMerge();
                    chunkDescriptor.clear();
                    for (int bufIdx = 0; bufIdx < colCount; bufIdx++) {
                        int bi4 = bufIdx * 4;
                        for (int slot = 0; slot < 4; slot += 2) {
                            if (mergeDstBufs.getQuick(bi4 + slot) != 0) {
                                Unsafe.free(mergeDstBufs.getQuick(bi4 + slot), mergeDstBufs.getQuick(bi4 + slot + 1), MemoryTag.NATIVE_O3);
                                mergeDstBufs.setQuick(bi4 + slot, 0);
                                mergeDstBufs.setQuick(bi4 + slot + 1, 0);
                            }
                        }
                    }
                }

                if (!isOutputOpen) {
                    // SKIP mode: the dedup dropped every O3 row of the partition, or an UPSERT
                    // resent rows the partition holds, and the merge wrote nothing. The finally
                    // block below tells TableWriter to leave the partition as it is.
                    O3ParquetCounters.onDedupIdentical();
                    LOG.info().$("deduplication resulted in noop [table=").$(tableWriter.getTableToken())
                            .$(", partition=").$ts(timestampDriver, partitionTimestamp)
                            .I$();
                    return;
                }

                // metadataPosition is the final row group count. Dropping every row
                // group without inserting any is a partition removal (isReplaceRemoval).
                assert metadataPosition > 0;
                newParquetSize = partitionUpdater.updateFileMetadata();
                newParquetMetaFileSize = partitionUpdater.getResultParquetMetaFileSize();
                final long resultUnusedBytes = partitionUpdater.getResultUnusedBytes();
                O3ParquetCounters.onPartitionWritten(isRewrite);
                LOG.info()
                        .$("parquet o3 partition [table=").$(tableWriter.getTableToken())
                        .$(", partition=").$ts(timestampDriver, partitionTimestamp)
                        .$(", rowGroups=").$(metadataPosition)
                        .$(", fileSize=").$size(newParquetSize)
                        .$(", unusedBytes=").$size(resultUnusedBytes)
                        .$(", unusedPct=").$(newParquetSize > 0 ? (100.0 * resultUnusedBytes / newParquetSize) : 0)
                        .$(", projectedUnusedBytes=").$size(projectedUnusedBytes)
                        .$(", partitionMutates=").$(isRewrite)
                        .I$();

                // Update indexes (all BITMAP, POSTING*, and covering sidecars in 1 shared decode pass).
                // In rewrite mode, the new file is in a txn-named directory.
                final long txnName = isRewrite ? txn : srcNameTxn;
                path.of(pathToTable);
                setPathForParquetPartition(path, timestampType, partitionBy, partitionTimestamp, txnName);
                updateParquetIndexes(
                        partitionBy,
                        partitionTimestamp,
                        tableWriter,
                        txnName,
                        txn,
                        newPartitionSize - removedRowCount,
                        newParquetSize,
                        newParquetMetaFileSize,
                        pathToTable,
                        path,
                        ff,
                        ctx,
                        partitionDecoder,
                        tableWriterMetadata,
                        parquetColumns,
                        rowGroupBuffers,
                        ctx.getRowGroupOrder(),
                        ctx.getRowGroupIndexRowLos(),
                        isRewrite
                );

                // Data before metadata: fsync the parquet data file before the
                // _pm header is published below, so a power loss cannot leave a
                // committed _pm pointing at data-file bytes still in the page
                // cache. Both barriers of commitParquetMeta target _pm (footer,
                // then header), not the data file. Only the power-loss-durable
                // modes pay it: ASYNC promises nothing on a power loss and, as
                // on the base release, flushes _pm alone.
                if (isPowerLossDurable) {
                    final long parquetNameTxn = isRewrite ? txn : srcNameTxn;
                    path.of(pathToTable);
                    setPathForParquetPartition(path, timestampType, partitionBy, partitionTimestamp, parquetNameTxn);
                    TableUtils.fsyncFileDurable(ff, path.$());
                }

                // Publish the new _pm last. In sync modes an incremental update
                // first fsyncs the appended footer while the old header is still
                // authoritative, patches the header (the MVCC commit signal),
                // then fsyncs again before _txn can commit. A first-barrier
                // failure leaves the old header intact. After the patch, the
                // appended footer is already durable, so a second-barrier failure
                // is safe whether the old or new header reaches disk: _txn is
                // unchanged and a pinned reader can walk back to the committed
                // footer (see commit_parquet_meta).
                //
                // isSync is the writer's own grade, not the instance-wide mode: _pm
                // is a structural site, eager under ADAPTIVE, and a table held at
                // SYNC until it enrols in adaptive still takes the barrier here.
                partitionUpdater.commitParquetMeta(isSync);
            } catch (Throwable e) {
                if (isRewrite && isOutputOpen) {
                    // Rewrite mode: original is intact. Remove the new directory.
                    Path newPath = Path.getThreadLocal2(pathToTable);
                    setPathForNativePartition(newPath, timestampType, partitionBy, partitionTimestamp, txn);
                    if (!ff.rmdir(newPath.slash())) {
                        LOG.error().$("could not remove new partition directory after failed rewrite [path=").$(newPath).I$();
                    }
                }
                throw e;
            } finally {
                if (parquetAddr != 0) {
                    ff.munmap(parquetAddr, parquetSize, MemoryTag.MMAP_PARQUET_PARTITION_DECODER);
                }
            }
        } catch (Throwable th) {
            LOG.error().$("process partition error [table=").$(tableWriter.getTableToken())
                    .$(", e=").$(th)
                    .I$();
            // Release the Rust-owned file descriptors immediately so that
            // the truncation below (update mode) does not compete with them,
            // and on Windows the file is not locked by stale fds.
            partitionUpdater.close();
            if (!isRewrite && isOutputOpen) {
                // Update mode: truncate the parquet data file back to its
                // pre-merge size. _pm is never truncated (see below).
                path.of(pathToTable);
                setPathForParquetPartition(path, timestampType, partitionBy, partitionTimestamp, srcNameTxn);
                try {
                    // Swallow any error (openRW throws on an FS fault): the rethrow below
                    // must still happen so the caller can react (e.g. suspend the table
                    // for an O3 commit). A failed truncate leaves
                    // the failed update's appended bytes as a dead tail past the committed
                    // parquetSize, which is harmless -- the committed _txn size is unchanged,
                    // so readers ignore it and the next update overwrites it.
                    long fd = TableUtils.openRW(ff, path.$(), LOG, cairoConfiguration.getWriterFileOpenOpts());
                    if (!ff.truncate(fd, parquetSize)) {
                        LOG.error().$("could not truncate partition file [path=").$(path).I$();
                    }
                    ff.close(fd);
                } catch (Throwable dataErr) {
                    LOG.error().$("could not truncate parquet data file on rollback [path=").$(path).$(", e=").$(dataErr).I$();
                }

                if (parquetMetaReader.getAddr() != 0) {
                    // Leave _pm un-truncated, header unrestored. A failure before
                    // commitParquetMeta leaves the header at the committed footer;
                    // a failure inside it either leaves the old header (tail
                    // barrier failed) or may leave the header at the new, already
                    // durable footer (header barrier failed). Either way the
                    // committed _txn size is unchanged, so a reader walks the
                    // MVCC chain back to the committed footer and the failed
                    // update's bytes sit past it as a dead tail the next update
                    // overwrites.
                    // Truncating would pull pages from under a concurrent reader's
                    // mmap and SIGBUS the JVM -- the hazard this change removes.
                    path.of(pathToTable);
                    setPathForParquetPartitionMetadata(path.slash(), timestampType, partitionBy, partitionTimestamp, srcNameTxn);
                    try {
                        // Make the leftover _pm tail durable, but swallow any error:
                        // the rethrow below must still happen so the caller can react.
                        // fsyncAndClose closes the fd even on failure (no leak), and a
                        // non-durable dead tail is harmless -- the next update rewrites it.
                        // In sync and adaptive the failed flush has already stopped the
                        // engine where it was raised.
                        long fd = TableUtils.openRW(ff, path.$(), LOG, cairoConfiguration.getWriterFileOpenOpts());
                        if (isSync) {
                            ff.fsyncAndClose(fd);
                        } else {
                            ff.close(fd);
                        }
                    } catch (Throwable pmErr) {
                        LOG.error().$("could not fsync _pm tail on rollback [path=").$(path).$(", e=").$(pmErr).I$();
                    }
                }
            }
            // Rewrite mode: original is intact, new dir already removed by the inner catch.
            // This kernel does not own the O3-commit-only error bookkeeping (o3ErrorCount) --
            // rethrow so the O3-commit wrapper above decides for itself how to react.
            throw th;
        } finally {
            // Release the reader's native handle (which borrows from the mmap) before munmap.
            // See ParquetMetaFileReader lifecycle contract.
            ctx.releaseResources();
            final long parquetMetaAddr = parquetMetaReader.getAddr();
            final long parquetMetaSize = parquetMetaReader.getFileSize();
            parquetMetaReader.clear();
            if (parquetMetaAddr != 0) {
                ff.munmap(parquetMetaAddr, parquetMetaSize, MemoryTag.MMAP_PARQUET_METADATA_READER);
            }
            if (isOutputOpen) {
                Unsafe.putLong(partitionUpdateSinkAddr, partitionTimestamp);
                Unsafe.putLong(partitionUpdateSinkAddr + Long.BYTES, isReplace ? resultMinTimestamp : o3TimestampMin);
                Unsafe.putLong(partitionUpdateSinkAddr + 2 * Long.BYTES, newPartitionSize - removedRowCount);
                Unsafe.putLong(partitionUpdateSinkAddr + 3 * Long.BYTES, oldPartitionSize);
                // flags: lowInt = partitionMutates (0 when rewritten, 1 when mutated in place),
                // highInt = POSTING_INDEX_PUBLISHED: updateParquetIndexes already built and sealed
                // all posting and covering sidecar indexes in one shared decode pass.
                Unsafe.putLong(partitionUpdateSinkAddr + 4 * Long.BYTES, Numbers.encodeLowHighInts(isRewrite ? 0 : 1, POSTING_INDEX_PUBLISHED));
                Unsafe.putLong(partitionUpdateSinkAddr + 5 * Long.BYTES, 0); // o3SplitPartitionSize
                Unsafe.putLong(partitionUpdateSinkAddr + 7 * Long.BYTES, newParquetSize); // update parquet partition file size
            } else if (isReplaceNoop) {
                updatePartitionSink(partitionUpdateSinkAddr, partitionTimestamp, resultMinTimestamp, oldPartitionSize, oldPartitionSize, 0);
            } else if (isReplaceRemoval) {
                updatePartitionSink(partitionUpdateSinkAddr, partitionTimestamp, Long.MAX_VALUE, 0, oldPartitionSize, 1);
            } else {
                // No file of the partition changed, as the native merge does when dedup drops every
                // O3 row: o3ConsumePartitionUpdateSink() leaves the partition as it is.
                updatePartitionSink(partitionUpdateSinkAddr, partitionTimestamp, Long.MAX_VALUE, -1, oldPartitionSize, 0);
            }
        }
    }

    /**
     * Copies every live row group of a Parquet partition into a fresh {@code data.parquet} and {@code _pm} in {@code
     * dstPartitionDir}, dropping the dead bytes in-place O3 updates left behind.
     *
     * @param commitMode      the grade for the new {@code _pm}'s barrier, resolved through the engine's durability
     *                        policy ({@link CairoEngine#getResolvedCommitMode()}), never the configured mode: a
     *                        replica under ADAPTIVE takes no barrier here
     * @param srcPartitionDir the live partition directory, {@code <partition>.<nameTxn>}; trimmed back on return
     * @param dstPartitionDir the staging directory to build into, created here; trimmed back on return
     * @param fallbackSeqTxn  stamped into the new {@code _pm} only when the source footer carries no
     *                        seqTxn of its own (a pre-upgrade file); pass the reader snapshot's table seqTxn
     * @param command         carries the source generation in ({@link ParquetPartitionSwapCommand#getExpectedParquetFileSize})
     *                        and the build's result out ({@link ParquetPartitionSwapCommand#setResult})
     */
    static void compactParquetPartition(
            CairoConfiguration configuration,
            int commitMode,
            FilesFacade ff,
            TableToken tableToken,
            TableRecordMetadata metadata,
            TableUtils.SymbolTableProvider symbolTableProvider,
            Path srcPartitionDir,
            Path dstPartitionDir,
            long fallbackSeqTxn,
            ParquetPartitionSwapCommand command
    ) {
        final long parquetFileSize = command.getExpectedParquetFileSize();
        final long partitionTimestamp = command.getPartitionTimestamp();
        final O3ParquetMergeContext ctx = PARQUET_MERGE_CONTEXT.get();
        ctx.clear();
        final ParquetPartitionDecoder partitionDecoder = ctx.getPartitionDecoder(configuration);
        final ParquetMetaFileReader parquetMetaReader = ctx.getParquetMetaReader();
        final PartitionUpdater partitionUpdater = ctx.getPartitionUpdater();
        final int srcDirLen = srcPartitionDir.size();
        final int dstDirLen = dstPartitionDir.size();
        long parquetAddr = 0;
        long parquetSize = 0;
        boolean isBuilt = false;
        try {
            srcPartitionDir.concat(PARQUET_METADATA_FILE_NAME).$();
            ParquetMetaFileReader.openAndMapRO(ff, srcPartitionDir.$(), parquetMetaReader);
            if (parquetMetaReader.getAddr() == 0 || !parquetMetaReader.resolveFooter(parquetFileSize)) {
                throw CairoException.critical(0)
                        .put("_pm tail does not match current parquet file size [path=").put(srcPartitionDir)
                        .put(", parquetFileSize=").put(parquetFileSize).put(']');
            }
            parquetSize = parquetMetaReader.getParquetFileSize();
            // Compaction rewrites the bytes without changing a row, so the rebuilt footer carries the
            // source footer's own seqTxn: the cold-storage upload dedup compares that against the durable
            // manifest, and the caller's table seqTxn would lift the local version above the durable copy's.
            // A pre-upgrade footer carries no seqTxn (-1); fall back to the table seqTxn there, the same
            // way StoragePolicyJob heals a legacy partition.
            final long srcSeqTxn = parquetMetaReader.getResolvedSeqTxn();
            final long seqTxn = srcSeqTxn > 0 ? srcSeqTxn : fallbackSeqTxn;
            srcPartitionDir.trimTo(srcDirLen).concat(PARQUET_PARTITION_NAME).$();
            parquetAddr = TableUtils.mapRO(ff, srcPartitionDir.$(), LOG, parquetSize, MemoryTag.MMAP_PARQUET_PARTITION_DECODER);
            partitionDecoder.of(parquetMetaReader, parquetAddr, parquetSize, MemoryTag.NATIVE_PARQUET_PARTITION_UPDATER);
            final ParquetMetaFileReader parquetMeta = partitionDecoder.metadata();
            final int parquetColumnCount = parquetMeta.getColumnCount();
            final int rowGroupCount = parquetMeta.getRowGroupCount();
            assert rowGroupCount > 0;

            // The same column-id mapping as processParquetPartition0: columns match by writer index, not
            // by position, so an ADD, DROP or ALTER TYPE shows up as a schema change here.
            final int columnCount = metadata.getColumnCount();
            final IntIntHashMap parquetColIdToIdx = ctx.getParquetColIdToIdx();
            for (int i = 0; i < parquetColumnCount; i++) {
                parquetColIdToIdx.put(parquetMeta.getColumnId(i), i);
            }
            final IntList tableToParquetIdx = ctx.getTableToParquetIdx(columnCount);
            boolean hasMissingColumns = false;
            boolean hasTypeConvertedColumns = false;
            int mappedParquetColumns = 0;
            for (int i = 0; i < columnCount; i++) {
                if (metadata.getColumnType(i) < 0) {
                    continue;
                }
                final int origWriterIndex = metadata.getColumnMetadata(i).getOriginalWriterIndex();
                final int parquetIdx = parquetColIdToIdx.get(origWriterIndex);
                if (parquetIdx >= 0 && origWriterIndex != metadata.getColumnMetadata(i).getWriterIndex()) {
                    hasTypeConvertedColumns = true;
                }
                tableToParquetIdx.setQuick(i, parquetIdx);
                if (parquetIdx < 0) {
                    hasMissingColumns = true;
                } else {
                    mappedParquetColumns++;
                }
            }
            final boolean hasSchemaChange = hasMissingColumns || mappedParquetColumns < parquetColumnCount || hasTypeConvertedColumns;
            final boolean rawArrayEncoding = configuration.isPartitionEncoderParquetRawArrayEncoding();
            final boolean byteStreamSplitEnabled = configuration.isPartitionEncoderParquetByteStreamSplitEnabled();
            final boolean forceFullReencode = hasLegacyRequiredNoSentinelColumn(parquetMeta, parquetColumnCount)
                    || (hasSchemaChange && hasMismatchedArrayEncoding(parquetMeta, metadata, tableToParquetIdx, rawArrayEncoding));
            final boolean isFullyMaterialized = hasSchemaChange || forceFullReencode;

            final int timestampIndex = metadata.getTimestampIndex();
            final int compressionCodec = configuration.getPartitionEncoderParquetCompressionCodec();
            final int compressionLevel = configuration.getPartitionEncoderParquetCompressionLevel();
            final int rowGroupSize = configuration.getPartitionEncoderParquetRowGroupSize();
            final int dataPageSize = configuration.getPartitionEncoderParquetDataPageSize();
            final boolean statisticsEnabled = configuration.isPartitionEncoderParquetStatisticsEnabled();
            final double bloomFilterFpp = configuration.getPartitionEncoderParquetBloomFilterFpp();
            final double minCompressionRatio = configuration.getPartitionEncoderParquetMinCompressionRatio();
            final int opts = configuration.getWriterFileOpenOpts();

            // All three descriptors are handed to Rust, which closes them when the updater is destroyed.
            int readerFdOs = -1, writerFdOs = -1, parquetMetaFdOs = -1;
            long readerFd = -1, writerFd = -1, parquetMetaFd = -1;
            try {
                readerFd = TableUtils.openRONoCache(ff, srcPartitionDir.$(), LOG);
                readerFdOs = Files.detach(readerFd);
                readerFd = -1;
                if (ff.mkdirs(dstPartitionDir.slash(), configuration.getMkDirMode()) != 0) {
                    throw CairoException.critical(ff.errno())
                            .put("could not create parquet compaction staging directory [path=").put(dstPartitionDir).put(']');
                }
                dstPartitionDir.trimTo(dstDirLen).concat(PARQUET_PARTITION_NAME).$();
                writerFd = TableUtils.openRWFresh(ff, dstPartitionDir.$(), LOG, opts);
                writerFdOs = Files.detach(writerFd);
                writerFd = -1;
                dstPartitionDir.trimTo(dstDirLen).concat(PARQUET_METADATA_FILE_NAME).$();
                parquetMetaFd = TableUtils.openRWFresh(ff, dstPartitionDir.$(), LOG, opts);
                parquetMetaFdOs = Files.detach(parquetMetaFd);
                parquetMetaFd = -1;
            } catch (Throwable e) {
                O3Utils.close(ff, readerFd);
                if (readerFdOs != -1) {
                    Files.closeDetached(readerFdOs);
                }
                O3Utils.close(ff, writerFd);
                if (writerFdOs != -1) {
                    Files.closeDetached(writerFdOs);
                }
                O3Utils.close(ff, parquetMetaFd);
                if (parquetMetaFdOs != -1) {
                    Files.closeDetached(parquetMetaFdOs);
                }
                throw e;
            }

            // Same arguments as processParquetPartition0's rewrite branch: a fresh data file (write size 0)
            // and a fresh _pm (parse anchor 0), appended from the source _pm's header.
            partitionUpdater.of(
                    srcPartitionDir.$(),
                    readerFdOs,
                    parquetSize,
                    writerFdOs,
                    0L,
                    timestampIndex,
                    ParquetCompression.packCompressionCodecLevel(compressionCodec, compressionLevel),
                    statisticsEnabled,
                    rawArrayEncoding,
                    rowGroupSize,
                    dataPageSize,
                    bloomFilterFpp,
                    minCompressionRatio,
                    parquetMetaFdOs,
                    0L,
                    parquetMetaReader.getFileSize(),
                    parquetFileSize,
                    seqTxn,
                    byteStreamSplitEnabled
            );
            partitionUpdater.setSourceParquetMeta(parquetMetaReader.getAddr(), parquetMetaReader.getResolvedFileSize());
            // compaction moves no row: the output keeps every column top, as the source has it
            partitionUpdater.setColumnTopRowLimit(Long.MAX_VALUE);
            if (isFullyMaterialized) {
                ParquetRowGroupMaterializer.setTargetSchema(ctx, partitionUpdater, metadata, symbolTableProvider);
            }
            // compaction copies every row group in order, so a row group lands where it starts in the source
            long outputRowOffset = 0;
            for (int rg = 0; rg < rowGroupCount; rg++) {
                if (hasTypeConvertedColumns || forceFullReencode) {
                    ParquetRowGroupMaterializer.materialize(
                            ctx,
                            partitionDecoder,
                            partitionUpdater,
                            rg,
                            rg,
                            outputRowOffset,
                            metadata,
                            tableToParquetIdx,
                            symbolTableProvider
                    );
                } else if (hasSchemaChange) {
                    copyRowGroupWithNullColumns(partitionUpdater, rg, metadata, tableToParquetIdx);
                } else {
                    // the copy keeps the rows and their order, and with them the dedup version they claim
                    partitionUpdater.copyRowGroup(rg, parquetMeta);
                }
                outputRowOffset += parquetMeta.getRowGroupSize(rg);
            }
            final long newParquetSize = partitionUpdater.updateFileMetadata();
            final long resultUnusedBytes = partitionUpdater.getResultUnusedBytes();
            partitionUpdater.commitParquetMeta(commitMode != CommitMode.NOSYNC);
            LOG.info().$("parquet partition compacted off reader snapshot [table=").$(tableToken)
                    .$(", partition=").$ts(ColumnType.getTimestampDriver(metadata.getTimestampType()), partitionTimestamp)
                    .$(", rowGroups=").$(rowGroupCount)
                    .$(", fileSize=").$size(parquetSize)
                    .$(", newFileSize=").$size(newParquetSize)
                    .$(", unusedBytes=").$size(resultUnusedBytes)
                    .$(", fullyMaterialized=").$(isFullyMaterialized)
                    .I$();
            // The copy uses the identity index row map; index files built over another map do not describe it.
            command.setResult(newParquetSize, isFullyMaterialized, parquetMeta.hasIndexRowMap());
            isBuilt = true;
        } finally {
            if (parquetAddr != 0) {
                ff.munmap(parquetAddr, parquetSize, MemoryTag.MMAP_PARQUET_PARTITION_DECODER);
            }
            // Release the reader's native handle (which borrows from the mmap) before munmap.
            // See ParquetMetaFileReader lifecycle contract.
            ctx.releaseResources();
            final long parquetMetaAddr = parquetMetaReader.getAddr();
            final long parquetMetaSize = parquetMetaReader.getFileSize();
            parquetMetaReader.clear();
            if (parquetMetaAddr != 0) {
                ff.munmap(parquetMetaAddr, parquetMetaSize, MemoryTag.MMAP_PARQUET_METADATA_READER);
            }
            srcPartitionDir.trimTo(srcDirLen);
            dstPartitionDir.trimTo(dstDirLen);
            if (!isBuilt && ff.exists(dstPartitionDir.$()) && !ff.rmdir(dstPartitionDir, false)) {
                LOG.error().$("could not remove staging directory after failed parquet compaction [path=").$(dstPartitionDir).I$();
            }
        }
    }

    public static void processPartition(
            Path pathToTable,
            int partitionBy,
            ObjList<MemoryMA> columns,
            ReadOnlyObjList<? extends MemoryCR> oooColumns,
            long srcOooLo,
            long srcOooHi,
            long srcOooMax,
            long o3TimestampMin,
            long partitionTimestamp,
            long maxTimestamp,
            long srcDataMax,
            long srcNameTxn,
            boolean last,
            long txn,
            long seqTxn,
            long sortedTimestampsAddr,
            TableWriter tableWriter,
            AtomicInteger columnCounter,
            O3Basket o3Basket,
            long newPartitionSize,
            final long oldPartitionSize,
            long partitionUpdateSinkAddr,
            long dedupColSinkAddr,
            boolean isParquet,
            long o3TimestampLo,
            long o3TimestampHi
    ) {
        // is out of order data hitting the last partition?
        // if so we do not need to re-open files and write to existing file descriptors
        final RecordMetadata metadata = tableWriter.getMetadata();
        final int timestampIndex = metadata.getTimestampIndex();
        final TimestampDriver timestampDriver = ColumnType.getTimestampDriver(metadata.getTimestampType());

        // The partition is handed over WHOLE, exactly as a parquet one is below: one task, one partition, working out
        // its own internal structure.
        final int compositeIndex = tableWriter.getTxReader().getPartitionIndex(partitionTimestamp);
        // A NON-WAL table does not found composite partitions: the pre-split that makes the structure worth having
        // hangs off the WAL transaction block, so it would take the costs and none of the benefit.
        final boolean isCompositeOrWal = tableWriter.getMetadata().isWalEnabled()
                || (compositeIndex > -1 && tableWriter.getTxReader().isPartitionComposite(compositeIndex));
        if (!isParquet
                && srcDataMax > 0
                && compositeIndex > -1
                && isCompositeOrWal
                && tableWriter.getConfiguration().isO3PartitionMergeAppendEnabled()) {
            try {
                processCompositePartition(
                        pathToTable,
                        compositeIndex,
                        partitionTimestamp,
                        srcNameTxn,
                        oooColumns,
                        srcOooLo,
                        srcOooHi,
                        srcOooMax,
                        sortedTimestampsAddr,
                        tableWriter,
                        partitionUpdateSinkAddr,
                        dedupColSinkAddr,
                        oldPartitionSize,
                        o3TimestampLo,
                        o3TimestampHi
                );
            } catch (Throwable e) {
                LOG.error().$("process composite partition error [table=").$(tableWriter.getTableToken())
                        .$(", e=").$(e)
                        .I$();
                tableWriter.o3BumpErrorCount(e);
            } finally {
                tableWriter.o3ClockDownPartitionUpdateCount();
                tableWriter.o3CountDownDoneLatch();
            }
            return;
        }

        if (isParquet) {
            if (srcDataMax < 1) {
                // Brand-new partition on a FORMAT PARQUET table: there is no
                // existing parquet file to update, so the standard parquet O3
                // path (which assumes a file + _pm exist) cannot run. Emit a
                // fresh parquet file directly from the O3 buffers instead.
                if (tableWriter.isCommitReplaceMode()) {
                    // o3TimestampMin is replaceRangeLo in replace mode; the new
                    // partition starts at its first row.
                    assert srcOooLo <= srcOooHi;
                    o3TimestampMin = getTimestampIndexValue(sortedTimestampsAddr, srcOooLo);
                }
                writeFreshParquetFromO3(
                        pathToTable,
                        tableWriter.getMetadata().getTimestampType(),
                        partitionBy,
                        oooColumns,
                        srcOooLo,
                        srcOooHi,
                        o3TimestampMin,
                        partitionTimestamp,
                        sortedTimestampsAddr,
                        tableWriter,
                        txn,
                        seqTxn,
                        partitionUpdateSinkAddr,
                        o3Basket,
                        newPartitionSize
                );
                return;
            }
            processParquetPartition(
                    pathToTable,
                    tableWriter.getMetadata().getTimestampType(),
                    partitionBy,
                    oooColumns,
                    srcOooLo,
                    srcOooHi,
                    partitionTimestamp,
                    sortedTimestampsAddr,
                    tableWriter,
                    srcNameTxn,
                    txn,
                    seqTxn,
                    partitionUpdateSinkAddr,
                    dedupColSinkAddr,
                    o3TimestampMin,
                    o3Basket,
                    newPartitionSize,
                    oldPartitionSize,
                    tableWriter.isCommitReplaceMode() ? o3TimestampLo : Long.MAX_VALUE,
                    tableWriter.isCommitReplaceMode() ? o3TimestampHi : Long.MIN_VALUE
            );
            return;
        }

        final Path path = Path.getThreadLocal(pathToTable);

        long srcTimestampFd = 0;
        long dataTimestampLo;
        long dataTimestampHi;
        final FilesFacade ff = tableWriter.getFilesFacade();
        long oldPartitionTimestamp;

        // partition might be subject to split
        // if this happens the size of the original (srcDataPartition) partition will decrease
        // and the size of new (o3Partition) will be non-zero
        long srcDataNewPartitionSize = newPartitionSize;

        long o3SplitPartitionSize = 0;

        if (srcDataMax < 1) {
            // This has to be a brand-new partition for any of three cases:
            // - This partition is above min partition of the table.
            // - This partition is below max partition of the table.
            // - This is last partition that is empty.
            // pure OOO data copy into new partition

            if (!last) {
                try {
                    LOG.debug().$("would create [path=").$(path.slash$()).I$();
                    TableUtils.setPathForNativePartition(
                            path.trimTo(pathToTable.size()),
                            tableWriter.getMetadata().getTimestampType(),
                            partitionBy,
                            partitionTimestamp,
                            txn - 1
                    );
                    createDirsOrFail(ff, path, tableWriter.getConfiguration().getMkDirMode());
                } catch (Throwable e) {
                    LOG.error().$("process new partition error [table=").$(tableWriter.getTableToken())
                            .$(", e=").$(e)
                            .I$();
                    tableWriter.o3BumpErrorCount(e);
                    tableWriter.o3ClockDownPartitionUpdateCount();
                    tableWriter.o3CountDownDoneLatch();
                    throw e;
                }
            }

            assert oldPartitionSize == 0;

            if (tableWriter.isCommitReplaceMode()) {
                assert srcOooLo <= srcOooHi;
                // Recalculate the resulting min timestamp to be the first row
                // of the new data.
                // o3TimestampMin is the min replaceRangeLo timestamp
                o3TimestampMin = getTimestampIndexValue(sortedTimestampsAddr, srcOooLo);
            }

            publishOpenColumnTasks(
                    txn,
                    columns,
                    oooColumns,
                    pathToTable,
                    srcOooLo,
                    srcOooHi,
                    srcOooMax,
                    o3TimestampMin,
                    partitionTimestamp,
                    partitionTimestamp,
                    // below parameters are unused by this type of append
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    srcNameTxn,
                    OPEN_NEW_PARTITION_FOR_APPEND,
                    0,  // timestamp fd
                    0,
                    0,
                    timestampIndex,
                    timestampDriver,
                    sortedTimestampsAddr,
                    newPartitionSize,
                    oldPartitionSize,
                    0,
                    tableWriter,
                    columnCounter,
                    o3Basket,
                    partitionUpdateSinkAddr,
                    dedupColSinkAddr,
                    false
            );
        } else {
            long srcTimestampAddr = 0;
            long srcTimestampSize = 0;
            int prefixType;
            long prefixLo;
            long prefixHi;
            int mergeType;
            long mergeDataLo;
            long mergeDataHi;
            long mergeO3Lo;
            long mergeO3Hi;
            int suffixType;
            long suffixLo;
            long suffixHi;
            final int openColumnMode;
            final boolean isTailPinned;
            long newMinPartitionTimestamp;

            try {
                // out of order is hitting existing partition
                // partitionTimestamp is in fact a ceil of ooo timestamp value for the given partition
                // so this check is for matching ceilings
                if (last) {
                    dataTimestampHi = maxTimestamp;
                    srcTimestampSize = srcDataMax * 8L;
                    // negative fd indicates descriptor reuse
                    srcTimestampFd = -columns.getQuick(getPrimaryColumnIndex(timestampIndex)).getFd();
                    srcTimestampAddr = mapRW(ff, -srcTimestampFd, srcTimestampSize, MemoryTag.MMAP_O3);
                } else {
                    srcTimestampSize = srcDataMax * 8L;
                    // out of order data is going into archive partition
                    // we need to read "low" and "high" boundaries of the partition. "low" being the oldest timestamp
                    // and "high" being newest

                    TableUtils.setPathForNativePartition(
                            path.trimTo(pathToTable.size()),
                            tableWriter.getMetadata().getTimestampType(),
                            partitionBy,
                            partitionTimestamp,
                            srcNameTxn
                    );

                    // also track the fd that we need to eventually close
                    // Open src timestamp column as RW in case append happens
                    srcTimestampFd = openRW(ff, dFile(path, metadata.getColumnName(timestampIndex), COLUMN_NAME_TXN_NONE), LOG, tableWriter.getConfiguration().getWriterFileOpenOpts());
                    srcTimestampAddr = mapRW(ff, srcTimestampFd, srcTimestampSize, MemoryTag.MMAP_O3);
                    dataTimestampHi = Unsafe.getLong(srcTimestampAddr + srcTimestampSize - Long.BYTES);
                }
                dataTimestampLo = Unsafe.getLong(srcTimestampAddr);

                // create copy jobs
                // we will have maximum of 3 stages:
                // - prefix data
                // - merge job
                // - suffix data
                //
                // prefix and suffix can be sourced either from OO fully or from Data (written to disk) fully
                // so for prefix and suffix we will need a flag indicating source of the data
                // as well as range of rows in that source

                mergeType = O3_BLOCK_NONE;
                mergeDataLo = -1;
                mergeDataHi = -1;
                mergeO3Lo = -1;
                mergeO3Hi = -1;
                suffixType = O3_BLOCK_NONE;
                suffixLo = -1;
                suffixHi = -1;

                assert srcTimestampFd != -1 && srcTimestampFd != 1;

                int branch;

                // When deduplication is enabled, we want to take into the merge
                // the rows from the partition which equals to the O3 min and O3 max.
                // Without taking equal rows, deduplication will be incorrect.
                // Without deduplication, taking timestamp == o3TimestampHi into merge
                // can result into unnecessary partition rewrites, when instead of appending
                // rows with equal timestamp a merge is triggered.
                // a pinned tail merges the rows at o3TimestampLo, so the split below moves just those rows
                isTailPinned = tableWriter.isPartitionTailPinned(partitionTimestamp);
                long mergeEquals = tableWriter.isCommitDedupMode() || tableWriter.isCommitReplaceMode() || isTailPinned ? 1 : 0;

                if (o3TimestampLo >= dataTimestampLo) {
                    //   +------+
                    //   | data |  +-----+
                    //   |      |  | OOO |
                    //   |      |  |     |

                    // When deduplication is enabled, take into the merge the rows which are equals
                    // to the dataTimestampHi in the else block
                    if (o3TimestampLo >= dataTimestampHi + mergeEquals) {

                        // +------+
                        // | data |
                        // |      |
                        // +------+
                        //
                        //           +-----+
                        //           | OOO |
                        //           |     |
                        //
                        branch = 1;
                        suffixType = O3_BLOCK_O3;
                        suffixLo = srcOooLo;
                        suffixHi = srcOooHi;

                        prefixType = O3_BLOCK_DATA;
                        prefixLo = 0;
                        prefixHi = srcDataMax - 1;
                    } else {

                        //
                        // +------+
                        // |      |
                        // |      | +-----+
                        // | data | | OOO |
                        // +------+

                        prefixLo = 0;
                        // When deduplication is enabled, take into the merge the rows which are equals
                        // to the o3TimestampLo in the else block, e.g. reduce the prefix size
                        prefixHi = Vect.boundedBinarySearch64Bit(
                                srcTimestampAddr,
                                o3TimestampLo - mergeEquals,
                                0,
                                srcDataMax - 1,
                                Vect.BIN_SEARCH_SCAN_DOWN
                        );
                        prefixType = prefixLo <= prefixHi ? O3_BLOCK_DATA : O3_BLOCK_NONE;
                        mergeDataLo = prefixHi + 1;
                        mergeO3Lo = srcOooLo;

                        if (o3TimestampHi < dataTimestampHi) {

                            //
                            // |      | +-----+
                            // | data | | OOO |
                            // |      | +-----+
                            // +------+

                            branch = 2;
                            mergeO3Hi = srcOooHi;
                            mergeDataHi = Vect.boundedBinarySearch64Bit(
                                    srcTimestampAddr,
                                    o3TimestampHi,
                                    mergeDataLo,
                                    srcDataMax - 1,
                                    Vect.BIN_SEARCH_SCAN_DOWN
                            );
                            assert mergeDataHi > -1;

                            if (mergeDataLo > mergeDataHi) {
                                // the o3 data implodes right between rows of existing data
                                // so we will have both data prefix and suffix and the middle bit
                                // is the out of order
                                mergeType = O3_BLOCK_O3;
                            } else {
                                mergeType = O3_BLOCK_MERGE;
                            }

                            suffixType = O3_BLOCK_DATA;
                            suffixLo = mergeDataHi + 1;
                            suffixHi = srcDataMax - 1;
                            assert suffixLo <= suffixHi;

                        } else if (o3TimestampHi > dataTimestampHi) {

                            //
                            // |      | +-----+
                            // | data | | OOO |
                            // |      | |     |
                            // +------+ |     |
                            //          |     |
                            //          +-----+

                            branch = 3;
                            // When deduplication is enabled, take in to the merge
                            // all o3 rows that are equal to the last row in the data
                            mergeO3Hi = Vect.boundedBinarySearchIndexT(
                                    sortedTimestampsAddr,
                                    dataTimestampHi,
                                    srcOooLo,
                                    srcOooHi,
                                    tableWriter.isCommitDedupMode() ? Vect.BIN_SEARCH_SCAN_DOWN : Vect.BIN_SEARCH_SCAN_UP
                            );

                            mergeDataHi = srcDataMax - 1;
                            assert mergeDataLo <= mergeDataHi;

                            mergeType = O3_BLOCK_MERGE;
                            suffixType = O3_BLOCK_O3;
                            suffixLo = mergeO3Hi + 1;
                            if (suffixLo > srcOooHi && tableWriter.isCommitReplaceMode()) {
                                // In replace mode o3TimestampHi can be greater than the highest timestamp in the o3 data
                                // This means that the suffix has to include all the o3 data
                                suffixLo = srcOooHi;
                            }
                            suffixHi = srcOooHi;
                            assert suffixLo <= suffixHi : String.format("Branch %,d suffixLo %,d > suffixHi %,d",
                                    branch, suffixLo, suffixHi);
                        } else {

                            //
                            // |      | +-----+
                            // | data | | OOO |
                            // |      | |     |
                            // +------+ +-----+
                            //

                            branch = 4;
                            mergeType = O3_BLOCK_MERGE;
                            mergeO3Hi = srcOooHi;
                            mergeDataHi = srcDataMax - 1;
                            assert mergeDataLo <= mergeDataHi;
                        }
                    }
                } else {

                    //            +-----+
                    //            | OOO |
                    //
                    //  +------+
                    //  | data |

                    prefixType = O3_BLOCK_O3;
                    prefixLo = srcOooLo;
                    if (dataTimestampLo <= o3TimestampHi) {

                        //
                        //  +------+  | OOO |
                        //  | data |  +-----+
                        //  |      |

                        mergeDataLo = 0;
                        // To make inserts stable o3 rows with timestamp == dataTimestampLo
                        // should go into the merge section.
                        prefixHi = Vect.boundedBinarySearchIndexT(
                                sortedTimestampsAddr,
                                dataTimestampLo - 1,
                                srcOooLo,
                                srcOooHi,
                                Vect.BIN_SEARCH_SCAN_DOWN
                        );
                        mergeO3Lo = prefixHi + 1;

                        if (o3TimestampHi < dataTimestampHi) {

                            // |      | |     |
                            // |      | | OOO |
                            // | data | +-----+
                            // |      |
                            // +------+

                            branch = 5;
                            mergeType = O3_BLOCK_MERGE;
                            mergeO3Hi = srcOooHi;
                            // To make inserts stable table rows with timestamp == o3TimestampHi
                            // should go into the merge section.
                            mergeDataHi = Vect.boundedBinarySearch64Bit(
                                    srcTimestampAddr,
                                    o3TimestampHi,
                                    0,
                                    srcDataMax - 1,
                                    Vect.BIN_SEARCH_SCAN_DOWN
                            );

                            suffixLo = mergeDataHi + 1;
                            suffixType = O3_BLOCK_DATA;
                            suffixHi = srcDataMax - 1;
                            assert suffixLo <= suffixHi : String.format("Branch %,d suffixLo %,d > suffixHi %,d",
                                    branch, suffixLo, suffixHi);
                        } else if (o3TimestampHi > dataTimestampHi) {

                            // |      | |     |
                            // |      | | OOO |
                            // | data | |     |
                            // +------+ |     |
                            //          +-----+

                            branch = 6;
                            mergeDataHi = srcDataMax - 1;
                            // To deduplicate O3 rows with timestamp == dataTimestampHi
                            // should go into the merge section.
                            mergeO3Hi = Vect.boundedBinarySearchIndexT(
                                    sortedTimestampsAddr,
                                    dataTimestampHi - 1 + mergeEquals,
                                    mergeO3Lo,
                                    srcOooHi,
                                    Vect.BIN_SEARCH_SCAN_DOWN
                            );

                            if (mergeO3Lo > mergeO3Hi && !tableWriter.isCommitReplaceMode()) {
                                mergeType = O3_BLOCK_DATA;
                            } else {
                                mergeType = O3_BLOCK_MERGE;
                            }

                            if (mergeO3Hi < srcOooHi) {
                                suffixLo = mergeO3Hi + 1;
                                suffixType = O3_BLOCK_O3;
                                suffixHi = Math.max(suffixLo, srcOooHi);
                            }
                        } else {

                            // |      | |     |
                            // |      | | OOO |
                            // | data | |     |
                            // +------+ +-----+

                            branch = 7;
                            mergeType = O3_BLOCK_MERGE;
                            mergeO3Hi = srcOooHi;
                            mergeDataHi = srcDataMax - 1;
                        }
                    } else {
                        //            +-----+
                        //            | OOO |
                        //            +-----+
                        //
                        //  +------+
                        //  | data |
                        //
                        branch = 8;
                        prefixHi = srcOooHi;
                        suffixType = O3_BLOCK_DATA;
                        suffixLo = 0;
                        suffixHi = srcDataMax - 1;
                    }
                }

                // Save initial overlap state, mergeType can be re-written in commit replace mode
                boolean overlaps = mergeType == O3_BLOCK_MERGE;
                if (tableWriter.isCommitReplaceMode()) {
                    if (prefixHi < prefixLo) {
                        prefixType = O3_BLOCK_NONE;
                        // prefixType == O3_BLOCK_NONE and prefixHi >= also is used
                        // to indicate split partition. To avoid that, set prefixHi to -1.
                        prefixLo = 0;
                        prefixHi = -1;
                    }
                    if (suffixHi < suffixLo) {
                        suffixType = O3_BLOCK_NONE;
                    }
                }

                // Recalculate min timestamp value for this partition, it can be used
                // to replace table min timestamp value if it's the first partition.
                // Do not take existing data timestamp min value if it's being fully replaced.
                if (!tableWriter.isCommitReplaceMode()) {
                    newMinPartitionTimestamp = Math.min(o3TimestampMin, dataTimestampLo);
                } else {
                    newMinPartitionTimestamp = calculateMinDataTimestampAfterReplacement(
                            srcTimestampAddr,
                            sortedTimestampsAddr,
                            prefixType,
                            suffixType,
                            prefixLo,
                            suffixLo,
                            srcOooLo,
                            srcOooHi
                    );
                }

                if (tableWriter.isCommitReplaceMode()) {

                    if (mergeType == O3_BLOCK_MERGE) {
                        // When replace range deduplication mode is enabled, we need to take into the merge
                        // prefix and suffix it's O3 type.
                        newPartitionSize -= mergeDataHi - mergeDataLo + 1;
                        srcDataNewPartitionSize -= mergeDataHi - mergeDataLo + 1;
                    }

                    if (srcOooLo <= srcOooHi) {
                        if (mergeType == O3_BLOCK_MERGE) {

                            long removedDataRangeLo, removedDataRangeHi, o3RangeLo, o3RangeHi;
                            if (prefixType == O3_BLOCK_O3) {
                                // O3 in prefix, partition data in the suffix.
                                prefixHi = mergeO3Hi;
                                mergeType = O3_BLOCK_NONE;
                                mergeO3Hi = -1;
                                mergeO3Lo = -1;
                                mergeDataHi = -1;
                                mergeDataLo = -1;

                                removedDataRangeLo = 0;
                                removedDataRangeHi = suffixLo - 1;
                                o3RangeLo = prefixLo;
                                o3RangeHi = prefixHi;
                            } else if (suffixType == O3_BLOCK_O3) {
                                // Partition data in the prefix, O3 in suffix.
                                suffixLo = mergeO3Lo;
                                mergeType = O3_BLOCK_NONE;
                                mergeO3Hi = -1;
                                mergeO3Lo = -1;
                                mergeDataHi = -1;
                                mergeDataLo = -1;

                                removedDataRangeLo = prefixHi + 1;
                                removedDataRangeHi = srcDataMax - 1;
                                o3RangeLo = suffixLo;
                                o3RangeHi = suffixHi;
                            } else {
                                // Replacing partition data with new data in the middle of the partition.
                                removedDataRangeLo = mergeDataLo;
                                removedDataRangeHi = mergeDataHi;
                                o3RangeLo = mergeO3Lo;
                                o3RangeHi = mergeO3Hi;
                            }

                            if (removedDataRangeHi - removedDataRangeLo > 0 && removedDataRangeHi - removedDataRangeLo == o3RangeHi - o3RangeLo) {

                                // Check that replace first timestamp matches exactly the first timestamp in the partition
                                // and the last timestamp matches the last timestamp in the partition.
                                if (Unsafe.getLong(srcTimestampAddr + removedDataRangeLo * Long.BYTES)
                                        == getTimestampIndexValue(sortedTimestampsAddr, o3RangeLo)
                                        && Unsafe.getLong(srcTimestampAddr + removedDataRangeHi * Long.BYTES)
                                        == getTimestampIndexValue(sortedTimestampsAddr, o3RangeHi)) {

                                    // We are replacing with exactly the same number of rows
                                    // Maybe the rows are of the same data, then we don't need to rewrite the partition
                                    if (tableWriter.checkReplaceCommitIdenticalToPartition(
                                            partitionTimestamp,
                                            srcNameTxn,
                                            srcDataMax,
                                            removedDataRangeLo,
                                            removedDataRangeHi,
                                            o3RangeLo,
                                            o3RangeHi
                                    )) {
                                        LOG.info().$("replace commit resulted in identical data [table=").$(tableWriter.getTableToken())
                                                .$(", partitionTimestamp=").$ts(timestampDriver, partitionTimestamp)
                                                .$(", srcNameTxn=").$(srcNameTxn)
                                                .I$();
                                        // No need to update partition, it is identical to the existing one
                                        updatePartition(ff, srcTimestampAddr, srcTimestampSize, srcTimestampFd, tableWriter, partitionUpdateSinkAddr, partitionTimestamp, newMinPartitionTimestamp, oldPartitionSize, oldPartitionSize, 0);
                                        return;
                                    }
                                }
                            }
                        }
                    } else {
                        // Replacing data with no O3 data, e.g. effectively deleting a part of the partition.

                        // O3 data is supposed to be merged into the middle of an existing partition
                        // but there is no O3 data, it's a replacing commit with no new rows, just the range.
                        // At the end we have existing column data prefix, suffix and nothing to insert in between.
                        // We can finish here without modifying this partition.
                        boolean noop = mergeType == O3_BLOCK_O3 && prefixType == O3_BLOCK_DATA && suffixType == O3_BLOCK_DATA;

                        // No intersection with existing partition data, the whole replace range is before the existing partition
                        noop |= suffixType == O3_BLOCK_DATA && suffixLo == 0 && suffixHi == srcDataMax - 1;

                        // No intersection with existing partition data, the whole replace range is after the existing partition
                        noop |= prefixType == O3_BLOCK_DATA && prefixLo == 0 && prefixHi == srcDataMax - 1;

                        if (noop) {
                            updatePartition(ff, srcTimestampAddr, srcTimestampSize, srcTimestampFd, tableWriter, partitionUpdateSinkAddr, partitionTimestamp, newMinPartitionTimestamp, oldPartitionSize, oldPartitionSize, 0);
                            return;
                        }

                        // srcOooLo > srcOooHi means that O3 data is empty
                        if (prefixType == O3_BLOCK_O3) {
                            prefixType = O3_BLOCK_NONE;
                            // prefixType == O3_BLOCK_NONE and prefixHi >= also is used
                            // to indicate split partition. To avoid that, set prefixHi to -1.
                            prefixLo = 0;
                            prefixHi = -1;
                        }

                        // srcOooLo > srcOooHi means that O3 data is empty
                        mergeType = O3_BLOCK_NONE;
                        if (suffixType == O3_BLOCK_O3) {
                            suffixType = O3_BLOCK_NONE;
                        }

                        if (prefixType == O3_BLOCK_NONE && suffixType == O3_BLOCK_NONE) {
                            // full partition removal
                            updatePartition(ff, srcTimestampAddr, srcTimestampSize, srcTimestampFd, tableWriter, partitionUpdateSinkAddr, partitionTimestamp, Long.MAX_VALUE, 0, oldPartitionSize, 1);
                            return;
                        }

                        if (prefixType == O3_BLOCK_DATA && prefixHi >= prefixLo && suffixType == O3_BLOCK_NONE) {
                            // No merge, no suffix, only data prefix

                            if (prefixHi - prefixLo + 1 == srcDataMax) {
                                // If the number of rows is the same as the number of rows in the partition
                                // There is nothing to do

                                // Nothing to do, use the existing partition to the prefix size
                                updatePartition(ff, srcTimestampAddr, srcTimestampSize, srcTimestampFd, tableWriter, partitionUpdateSinkAddr, partitionTimestamp, newMinPartitionTimestamp, prefixHi + 1, oldPartitionSize, 0);
                                return;
                            }

                            // The number of rows in the partition is lower.
                            // We cannot simply trim the partition to lower row numbers
                            // because the next commit can start overwriting the tail of the partition
                            // while there can be old readers that still read the data
                            // Proceed with another copy of the partition, but instead of
                            // copying, spit the last line into the suffix so that if it's economical
                            // to split the partition, it will be split.
                            // Split the last line of the partition
                            if (prefixHi > prefixLo) {
                                suffixHi = suffixLo = prefixHi;
                                suffixType = O3_BLOCK_DATA;
                                prefixHi--;
                            }
                        }
                    }
                }

                LOG.debug()
                        .$("o3 merge [branch=").$(branch)
                        .$(", prefixType=").$(prefixType)
                        .$(", prefixLo=").$(prefixLo)
                        .$(", prefixHi=").$(prefixHi)
                        .$(", o3TimestampLo=").$ts(timestampDriver, o3TimestampLo)
                        .$(", o3TimestampHi=").$ts(timestampDriver, o3TimestampHi)
                        .$(", o3TimestampMin=").$ts(timestampDriver, o3TimestampMin)
                        .$(", dataTimestampLo=").$ts(timestampDriver, dataTimestampLo)
                        .$(", dataTimestampHi=").$ts(timestampDriver, dataTimestampHi)
                        .$(", partitionTimestamp=").$ts(timestampDriver, partitionTimestamp)
                        .$(", srcDataMax=").$(srcDataMax)
                        .$(", mergeType=").$(mergeType)
                        .$(", mergeDataLo=").$(mergeDataLo)
                        .$(", mergeDataHi=").$(mergeDataHi)
                        .$(", mergeO3Lo=").$(mergeO3Lo)
                        .$(", mergeO3Hi=").$(mergeO3Hi)
                        .$(", suffixType=").$(suffixType)
                        .$(", suffixLo=").$(suffixLo)
                        .$(", suffixHi=").$(suffixHi)
                        .$(", table=").$(pathToTable)
                        .I$();

                oldPartitionTimestamp = partitionTimestamp;
                boolean partitionSplit = false;

                // Split partition if the prefix is large enough (relatively and absolutely)
                if (
                        prefixType == O3_BLOCK_DATA
                                && (mergeType == O3_BLOCK_MERGE || mergeType == O3_BLOCK_O3)
                                && prefixHi >= tableWriter.getPartitionO3SplitThreshold()
                                && prefixHi > 2 * (mergeDataHi - mergeDataLo + suffixHi - suffixLo + mergeO3Hi - mergeO3Lo)
                ) {
                    // large prefix copy, better to split the partition
                    long maxSourceTimestamp = Unsafe.getLong(srcTimestampAddr + prefixHi * Long.BYTES);
                    assert maxSourceTimestamp <= o3TimestampLo;
                    boolean canSplit = true;

                    if (maxSourceTimestamp == o3TimestampLo) {
                        // We cannot split the partition if existing data has timestamp with exactly same value
                        // because 2 partition parts cannot have data with exactly same timestamp.
                        // To make this work, we can reduce the prefix by the size of the rows which equals to o3TimestampLo.
                        long newPrefixHi = -1 + Vect.boundedBinarySearch64Bit(
                                srcTimestampAddr,
                                o3TimestampLo,
                                prefixLo,
                                prefixHi - 1,
                                Vect.BIN_SEARCH_SCAN_UP
                        );

                        if (newPrefixHi > -1L) {
                            long shiftLeft = prefixHi - newPrefixHi;
                            long newMergeDataLo = mergeDataLo - shiftLeft;
                            // Check that splitting still makes sense
                            if (newPrefixHi >= tableWriter.getPartitionO3SplitThreshold()
                                    && newPrefixHi > 2 * (mergeDataHi - newMergeDataLo + suffixHi - suffixLo + mergeO3Hi - mergeO3Lo)
                            ) {
                                prefixHi = newPrefixHi;
                                mergeDataLo = newMergeDataLo;
                                maxSourceTimestamp = Unsafe.getLong(srcTimestampAddr + prefixHi * Long.BYTES);
                                mergeType = O3_BLOCK_MERGE;
                                assert maxSourceTimestamp < o3TimestampLo;
                            } else {
                                canSplit = false;
                            }
                        } else {
                            canSplit = false;
                        }
                    }

                    // No split gate: every split leaves a prefix of at least the split threshold, which bounds the
                    // folders a day can hold while hot, and the commit-time squash folds cold siblings back to
                    // cairo.o3.partition.max.splits.
                    if (canSplit) {
                        partitionSplit = true;
                        partitionTimestamp = maxSourceTimestamp + 1;
                        prefixType = O3_BLOCK_NONE;

                        // we are splitting existing partition along the "prefix" line
                        // this action creates two partitions:
                        // 1. Prefix of the srcDataPartition
                        // 2. Merge and suffix of srcDataPartition

                        // size of old data partition will be reduced
                        srcDataNewPartitionSize = prefixHi + 1;

                        // size of the new partition, old (0) and new
                        o3SplitPartitionSize = newPartitionSize - srcDataNewPartitionSize;

                        // large prefix copy, better to split the partition
                        LOG.info().$("o3 split partition [table=").$(tableWriter.getTableToken())
                                .$(", timestamp=").$ts(timestampDriver, oldPartitionTimestamp)
                                .$(", nameTxn=").$(srcNameTxn)
                                .$(", srcDataNewPartitionSize=").$(srcDataNewPartitionSize)
                                .$(", o3SplitPartitionSize=").$(o3SplitPartitionSize)
                                .$(", newPartitionTimestamp=").$ts(timestampDriver, partitionTimestamp)
                                .$(", nameTxn=").$(txn)
                                .I$();
                    }
                }

                // rows above a pinned parent's max, e.g. in a gap a range-replace commit left, copy the parent
                boolean canAppendOnly = !partitionSplit && !isTailPinned;
                if (tableWriter.isCommitReplaceMode()) {
                    canAppendOnly &= (!overlaps && suffixType == O3_BLOCK_O3);
                } else {
                    canAppendOnly &= mergeType == O3_BLOCK_NONE && (prefixType == O3_BLOCK_NONE || prefixType == O3_BLOCK_DATA);
                }
                if (canAppendOnly) {
                    // We do not need to create a copy of partition when we simply need to append
                    // to the existing one.
                    openColumnMode = OPEN_MID_PARTITION_FOR_APPEND;
                } else {
                    TableUtils.setPathForNativePartition(
                            path.trimTo(pathToTable.size()),
                            tableWriter.getMetadata().getTimestampType(),
                            partitionBy,
                            partitionTimestamp,
                            txn
                    );
                    createDirsOrFail(ff, path, tableWriter.getConfiguration().getMkDirMode());
                    if (last) {
                        openColumnMode = OPEN_LAST_PARTITION_FOR_MERGE;
                    } else {
                        openColumnMode = OPEN_MID_PARTITION_FOR_MERGE;
                    }
                }
            } catch (Throwable e) {
                LOG.error().$("process existing partition error [table=").$(tableWriter.getTableToken())
                        .$(", e=").$(e)
                        .I$();
                // Record the error before the partition completes: completing it releases the writer, which
                // then reads the error count.
                tableWriter.o3BumpErrorCount(e);
                O3CopyJob.closeColumnIdleQuick(0, 0, srcTimestampFd, srcTimestampAddr, srcTimestampSize, tableWriter);
                throw e;
            }

            // Compute max timestamp as maximum of out of order data and
            // data in existing partition.
            // When partition is new, the data timestamp is MIN_LONG

            Unsafe.putLong(partitionUpdateSinkAddr, partitionTimestamp);
            publishOpenColumnTasks(
                    txn,
                    columns,
                    oooColumns,
                    pathToTable,
                    srcOooLo,
                    srcOooHi,
                    srcOooMax,
                    newMinPartitionTimestamp,
                    partitionTimestamp,
                    oldPartitionTimestamp,
                    prefixType,
                    prefixLo,
                    prefixHi,
                    mergeType,
                    mergeDataLo,
                    mergeDataHi,
                    mergeO3Lo,
                    mergeO3Hi,
                    suffixType,
                    suffixLo,
                    suffixHi,
                    srcDataMax,
                    srcNameTxn,
                    openColumnMode,
                    srcTimestampFd,
                    srcTimestampAddr,
                    srcTimestampSize,
                    timestampIndex,
                    timestampDriver,
                    sortedTimestampsAddr,
                    srcDataNewPartitionSize,
                    oldPartitionSize,
                    o3SplitPartitionSize,
                    tableWriter,
                    columnCounter,
                    o3Basket,
                    partitionUpdateSinkAddr,
                    dedupColSinkAddr,
                    isTailPinned
            );
        }
    }

    public static void processPartition(
            O3PartitionTask task,
            long cursor,
            Sequence subSeq
    ) {
        // find "current" partition boundary in the out-of-order data
        // once we know the boundary we can move on to calculating another one
        // srcOooHi is index inclusive of value
        final Path pathToTable = task.getPathToTable();
        final int partitionBy = task.getPartitionBy();
        final ObjList<MemoryMA> columns = task.getColumns();
        final ReadOnlyObjList<? extends MemoryCR> oooColumns = task.getO3Columns();
        final long srcOooLo = task.getSrcOooLo();
        final long srcOooHi = task.getSrcOooHi();
        final long srcOooMax = task.getSrcOooMax();
        final long oooTimestampMin = task.getOooTimestampMin();
        final long partitionTimestamp = task.getPartitionTimestamp();
        final long maxTimestamp = task.getMaxTimestamp();
        final long srcDataMax = task.getSrcDataMax();
        final long srcNameTxn = task.getSrcNameTxn();
        final boolean last = task.isLast();
        final long txn = task.getTxn();
        final long seqTxn = task.getSeqTxn();
        final long sortedTimestampsAddr = task.getSortedTimestampsAddr();
        final TableWriter tableWriter = task.getTableWriter();
        final AtomicInteger columnCounter = task.getColumnCounter();
        final O3Basket o3Basket = task.getO3Basket();
        final long newPartitionSize = task.getNewPartitionSize();
        final long oldPartitionSize = task.getOldPartitionSize();
        final long partitionUpdateSinkAddr = task.getPartitionUpdateSinkAddr();
        final long dedupColSinkAddr = task.getDedupColSinkAddr();
        final boolean isParquet = task.isParquet();
        final long o3TimestampLo = task.getO3TimestampLo();
        final long o3TimestampHi = task.getO3TimestampHi();

        subSeq.done(cursor);

        processPartition(
                pathToTable,
                partitionBy,
                columns,
                oooColumns,
                srcOooLo,
                srcOooHi,
                srcOooMax,
                oooTimestampMin,
                partitionTimestamp,
                maxTimestamp,
                srcDataMax,
                srcNameTxn,
                last,
                txn,
                seqTxn,
                sortedTimestampsAddr,
                tableWriter,
                columnCounter,
                o3Basket,
                newPartitionSize,
                oldPartitionSize,
                partitionUpdateSinkAddr,
                dedupColSinkAddr,
                isParquet,
                o3TimestampLo,
                o3TimestampHi
        );
    }

    private static long calculateMinDataTimestampAfterReplacement(
            long srcDataTimestampAddr,
            long o3TimestampsAddr,
            int prefixType,
            int suffixType,
            long prefixLo,
            long suffixLo,
            long srcOooLo,
            long srcOooHi
    ) {
        if (prefixType == O3_BLOCK_DATA) {
            return Unsafe.getLong(srcDataTimestampAddr + prefixLo * Long.BYTES);
        }
        if (srcOooLo <= srcOooHi) {
            // If there is O3 data, it will replace the partition data in merge section
            return getTimestampIndexValue(o3TimestampsAddr, srcOooLo);
        }
        if (suffixType == O3_BLOCK_DATA) {
            // No prefix, no merge, just suffix from the partition data
            return Unsafe.getLong(srcDataTimestampAddr + suffixLo * Long.BYTES);
        }
        return Long.MAX_VALUE;
    }

    /**
     * Returns the number of leading rows of a parquet partition that an O3 merge leaves in place,
     * the rows below which the output keeps the column tops, see
     * {@link PartitionUpdater#setColumnTopRowLimit(long)}. It follows the native merge, which keeps
     * a column top iff the top ends inside the prefix of rows with {@code ts <= o3Lo - mergeEquals}
     * (O3OpenColumnJob), and stops at the first action that takes O3 rows: rows past the merge point
     * of that action move. A replace commit keeps the rows below its range in place, so its prefix
     * ends at {@code replaceLo - 1}, and it also stops at the first action that drops rows. No
     * stored row of {@code o3Lo}'s timestamp sits in a later row group: the merge strategy gives
     * the O3 rows of a tied timestamp to the last row group that holds it.
     * When every row stays in place, the commit appends and the output keeps every top, as native
     * does. A SKIP commit whose dedup drops every O3 row at or below the partition max appends as well: its lazy output open
     * lifts the limit to {@code Long.MAX_VALUE}. So does an UPSERT commit whose O3 rows at or below
     * the partition max all replace identical rows, which runs as SKIP, see
     * {@link #isUpsertIdenticalUpToPartitionMax}.
     * <p>
     * When the prefix ends inside a row group, the count needs the stored timestamps of that
     * MERGE. The merge of the action decodes them in its first stage anyway, so the function
     * runs that stage now, with the dedup mode of the commit, and keeps it, see
     * {@link O3ParquetMergeContext#keepRowGroupMerge}. The UPSERT identity check and the merge
     * loop take it over without decoding the row groups again. The first stage prepares the
     * designated timestamp and the dedup key columns only: these live in buffers of their own,
     * which the rewrite copies through ParquetRowGroupMaterializer before the merge do not use.
     */
    private static long computeColumnTopRowLimit(
            ObjList<O3ParquetMergeStrategy.MergeAction> actions,
            LongList rowGroupBounds,
            long sortedTimestampsAddr,
            long srcOooLo,
            boolean isCommitDedup,
            long replaceLo,
            long replaceHi,
            DirectIntList parquetColumns,
            ReadOnlyObjList<? extends MemoryCR> oooColumns,
            TableWriter tableWriter,
            ParquetPartitionDecoder partitionDecoder,
            int timestampIndex,
            long partitionTimestamp,
            TableRecordMetadata tableWriterMetadata,
            long dedupColSinkAddr,
            IntList tableToParquetIdx,
            LongList nullBufs,
            LongList srcPtrs,
            O3ParquetMergeContext ctx
    ) {
        // A replace commit removes the stored rows from replaceLo on, and its O3 rows lie in its range, which may
        // hold none. Otherwise only dedup takes the stored rows equal to the first O3 row into the merge.
        final long lastPrefixTimestamp = replaceLo <= replaceHi
                ? (replaceLo == Long.MIN_VALUE ? Long.MIN_VALUE : replaceLo - 1)
                : getTimestampIndexValue(sortedTimestampsAddr, srcOooLo) - (isCommitDedup ? 1 : 0);
        long prefixRowCount = 0;
        // the actions always hold one that takes O3 rows or drops stored rows, a MERGE, a COPY_O3 or a DROP
        int actionIndex = 0;
        O3ParquetMergeStrategy.MergeAction action = actions.getQuick(actionIndex);
        while (action.type == O3ParquetMergeStrategy.ActionType.COPY_ROW_GROUP_SLICE) {
            prefixRowCount += O3ParquetMergeStrategy.getRowGroupRowCount(rowGroupBounds, action.rowGroupIndex);
            action = actions.getQuick(++actionIndex);
        }
        if (action.type == O3ParquetMergeStrategy.ActionType.MERGE) {
            final long actionRowLo = prefixRowCount;
            for (int rg = action.rowGroupIndex; rg <= action.rowGroupIndexHi; rg++) {
                final long rowGroupRowCount = O3ParquetMergeStrategy.getRowGroupRowCount(rowGroupBounds, rg);
                if (O3ParquetMergeStrategy.getRowGroupMax(rowGroupBounds, rg) <= lastPrefixTimestamp) {
                    prefixRowCount += rowGroupRowCount;
                    continue;
                }
                if (O3ParquetMergeStrategy.getRowGroupMin(rowGroupBounds, rg) <= lastPrefixTimestamp) {
                    // The prefix ends inside the row group: prepare the first stage of the merge of the action, which
                    // decodes its row groups, count their rows up to the timestamp, and keep the stage for the merge
                    long actionRowCount = 0;
                    for (int g = action.rowGroupIndex; g <= action.rowGroupIndexHi; g++) {
                        actionRowCount += O3ParquetMergeStrategy.getRowGroupRowCount(rowGroupBounds, g);
                    }
                    assert actionRowCount <= Integer.MAX_VALUE;
                    final int rgSize = (int) actionRowCount;
                    final long duplicateCount = mergeRowGroupPrepare(
                            parquetColumns,
                            oooColumns,
                            sortedTimestampsAddr,
                            tableWriter,
                            partitionDecoder,
                            rgSize,
                            action.rowGroupIndex,
                            action.rowGroupIndexHi,
                            timestampIndex,
                            partitionTimestamp,
                            action.o3Lo,
                            action.o3Hi,
                            tableWriterMetadata,
                            dedupColSinkAddr,
                            tableToParquetIdx,
                            nullBufs,
                            srcPtrs,
                            true,
                            tableWriter.isCommitDedupSkipMode(),
                            replaceLo,
                            replaceHi,
                            ctx
                    );
                    ctx.keepRowGroupMerge(actionIndex, duplicateCount, true);
                    prefixRowCount = actionRowLo + Vect.boundedBinarySearch64Bit(
                            ctx.getMergeTimestampDataAddr(),
                            lastPrefixTimestamp,
                            0,
                            rgSize - 1,
                            Vect.BIN_SEARCH_SCAN_DOWN
                    ) + 1;
                }
                break;
            }
        }
        long partitionRowCount = 0;
        for (int rg = 0, n = O3ParquetMergeStrategy.getRowGroupCount(rowGroupBounds); rg < n; rg++) {
            partitionRowCount += O3ParquetMergeStrategy.getRowGroupRowCount(rowGroupBounds, rg);
        }
        return prefixRowCount == partitionRowCount ? Long.MAX_VALUE : prefixRowCount;
    }

    /**
     * Writes a brand-new row group from O3 input only — there is no
     * pre-existing parquet data to merge against. The O3 source buffers reach
     * this method already sorted/deduped/dense (see TableWriter.cthO3SortColumn
     * / swapO3ColumnsExcept), so we hand the encoder pointers into those
     * buffers directly with o3Lo as the slice offset. The only buffer we
     * allocate is the flattened timestamp column, because cthO3SortColumn
     * skips the timestamp (its sort key lives separately in
     * sortedTimestampsAddr as 16-byte (ts, rowId) pairs).
     */
    private static void copyO3ToRowGroup(
            O3ParquetMergeContext ctx,
            PartitionUpdater partitionUpdater,
            ReadOnlyObjList<? extends MemoryCR> oooColumns,
            long sortedTimestampsAddr,
            TableWriter tableWriter,
            int timestampIndex,
            long o3Lo,
            long o3Hi,
            TableRecordMetadata tableWriterMetadata,
            int metadataPosition,
            long outputRowOffset
    ) {
        final long rowCount = o3Hi - o3Lo + 1;
        // Use the sorted timestamps directly as merge index for the timestamp
        // extraction below. Each entry is (ts, originalRowId); bit 63 of the
        // rowId is irrelevant for oooCopyIndex, which only reads timestamps.
        final long mergeIndexAddr = sortedTimestampsAddr + o3Lo * TIMESTAMP_MERGE_ENTRY_BYTES;

        // Non-owning descriptor: every column hands the encoder pointers into
        // O3 source buffers (sorted data, sorted aux, merge index for the
        // timestamp), so there's nothing to free on this path.
        final PartitionDescriptor descriptor = ctx.getFreshPartitionDescriptor();
        descriptor.clear();

        try {
            descriptor.of(tableWriter.getTableToken().getTableName(), rowCount, timestampIndex);
            populateO3DescriptorColumns(
                    ctx,
                    descriptor,
                    tableWriterMetadata,
                    oooColumns,
                    tableWriter,
                    o3Lo,
                    o3Hi,
                    mergeIndexAddr
            );
            // The row group holds O3 rows only, and the O3 rows of a dedup commit are in dedup key order within each
            // timestamp, see TableWriter.getCommitDedupSortVersion(): the row group claims the commit's version when
            // parquet keeps that order.
            partitionUpdater.addRowGroup(metadataPosition, outputRowOffset, descriptor, getParquetDedupSortVersion(tableWriter));
        } finally {
            descriptor.clear();
        }
    }

    // Copies an existing row group to the new file of a parquet rewrite. The copy re-encodes the row
    // group with the current schema when a column changed its type or the file needs a full re-encode,
    // adds null chunks for the columns that the file lacks after a schema change, or copies the bytes.
    // A copy of the bytes keeps the dedup version that the row group claims, as an in-place update keeps
    // it for a row group it leaves in place. A copy that changes the schema makes no claim: a column it
    // drops or reads as NULL may be a key of that version.
    private static void copyRowGroupToRewrite(
            O3ParquetMergeContext ctx,
            ParquetPartitionDecoder partitionDecoder,
            PartitionUpdater partitionUpdater,
            int rowGroupIndex,
            int metadataPosition,
            long outputRowOffset,
            TableRecordMetadata tableWriterMetadata,
            IntList tableToParquetIdx,
            LongList rowGroupBounds,
            TableWriter tableWriter,
            long partitionTimestamp,
            boolean hasSchemaChange,
            boolean hasTypeConvertedColumns,
            boolean forceFullReencode
    ) {
        final long rowCount = partitionDecoder.metadata().getRowGroupSize(rowGroupIndex);
        final TimestampDriver timestampDriver = ColumnType.getTimestampDriver(tableWriterMetadata.getTimestampType());
        LOG.info()
                .$("parquet copy row group [table=").$(tableWriter.getTableToken())
                .$(", partition=").$ts(timestampDriver, partitionTimestamp)
                .$(", rg=").$(rowGroupIndex)
                .$(", rows=").$(rowCount)
                .$(", hasSchemaChange=").$(hasSchemaChange)
                .$(", rgMin=").$ts(timestampDriver, O3ParquetMergeStrategy.getRowGroupMin(rowGroupBounds, rowGroupIndex))
                .$(", rgMax=").$ts(timestampDriver, O3ParquetMergeStrategy.getRowGroupMax(rowGroupBounds, rowGroupIndex))
                .I$();
        if (hasTypeConvertedColumns || forceFullReencode) {
            ParquetRowGroupMaterializer.materialize(
                    ctx,
                    partitionDecoder,
                    partitionUpdater,
                    rowGroupIndex,
                    metadataPosition,
                    outputRowOffset,
                    tableWriterMetadata,
                    tableToParquetIdx,
                    tableWriter.getSymbolTableProvider()
            );
        } else if (hasSchemaChange) {
            copyRowGroupWithNullColumns(
                    partitionUpdater,
                    rowGroupIndex,
                    tableWriterMetadata,
                    tableToParquetIdx
            );
        } else {
            partitionUpdater.copyRowGroup(rowGroupIndex, partitionDecoder.metadata());
        }
        tableWriter.addPhysicallyWrittenRows(rowCount);
    }

    /**
     * Copies a row group from the source parquet file, appending null column
     * chunks for columns that exist in the current table schema but are missing
     * from the parquet file (ADD COLUMN case).
     */
    private static void copyRowGroupWithNullColumns(
            PartitionUpdater partitionUpdater,
            int rowGroupIndex,
            TableRecordMetadata tableWriterMetadata,
            IntList tableToParquetIdx
    ) {
        // Count missing columns (present in table but absent from parquet).
        // This may be zero in a DROP-only scenario - the function still
        // handles column remapping via column id, dropping extra parquet
        // columns that no longer exist in the table schema.
        int nullColCount = 0;
        final int columnCount = tableWriterMetadata.getColumnCount();
        for (int i = 0; i < columnCount; i++) {
            if (tableWriterMetadata.getColumnType(i) >= 0 && tableToParquetIdx.getQuick(i) < 0) {
                nullColCount++;
            }
        }

        if (nullColCount == 0) {
            // DROP-only: no null columns needed, but the Rust function
            // still remaps existing columns by column id, skipping dropped ones.
            partitionUpdater.copyRowGroupWithNullColumns(rowGroupIndex, 0, 0);
            return;
        }

        // Build the null column descriptor in native memory: pairs of
        // [targetSchemaPosition (long), columnType (long)] per null column.
        final long descSize = (long) nullColCount * 2 * Long.BYTES;
        final long descAddr = Unsafe.malloc(descSize, MemoryTag.NATIVE_O3);
        try {
            int targetPos = 0;
            int descIdx = 0;
            for (int i = 0; i < columnCount; i++) {
                final int colType = tableWriterMetadata.getColumnType(i);
                if (colType < 0) {
                    continue; // deleted column, not in target schema
                }
                if (tableToParquetIdx.getQuick(i) < 0) {
                    Unsafe.putLong(descAddr + (long) descIdx * Long.BYTES, targetPos);
                    Unsafe.putLong(descAddr + (long) (descIdx + 1) * Long.BYTES, colType);
                    descIdx += 2;
                }
                targetPos++;
            }
            partitionUpdater.copyRowGroupWithNullColumns(
                    rowGroupIndex,
                    descAddr,
                    nullColCount
            );
        } finally {
            Unsafe.free(descAddr, descSize, MemoryTag.NATIVE_O3);
        }
    }

    // A SKIP merge opens the output of a parquet rewrite at the first merge action that writes rows.
    // The actions before it left their row groups as they are; this copies those row groups, in order,
    // to the new file before the action writes, as a rewrite writes the row groups in the order of
    // the calls.
    private static void copyUnchangedRowGroupsToRewrite(
            ObjList<O3ParquetMergeStrategy.MergeAction> actions,
            int actionHi,
            O3ParquetMergeContext ctx,
            ParquetPartitionDecoder partitionDecoder,
            PartitionUpdater partitionUpdater,
            TableRecordMetadata tableWriterMetadata,
            IntList tableToParquetIdx,
            LongList rowGroupBounds,
            TableWriter tableWriter,
            long partitionTimestamp,
            boolean hasSchemaChange,
            boolean hasTypeConvertedColumns,
            boolean forceFullReencode
    ) {
        int metadataPosition = 0;
        // the copied row groups keep their rows: each starts where it starts in the source
        long outputRowOffset = 0;
        for (int i = 0; i < actionHi; i++) {
            final O3ParquetMergeStrategy.MergeAction action = actions.getQuick(i);
            // a SKIP merge never runs for a replace commit, so no action before it drops rows
            assert action.type != O3ParquetMergeStrategy.ActionType.COPY_O3 && action.type != O3ParquetMergeStrategy.ActionType.DROP;
            for (int rg = action.rowGroupIndex; rg <= action.rowGroupIndexHi; rg++) {
                copyRowGroupToRewrite(
                        ctx,
                        partitionDecoder,
                        partitionUpdater,
                        rg,
                        metadataPosition++,
                        outputRowOffset,
                        tableWriterMetadata,
                        tableToParquetIdx,
                        rowGroupBounds,
                        tableWriter,
                        partitionTimestamp,
                        hasSchemaChange,
                        hasTypeConvertedColumns,
                        forceFullReencode
                );
                outputRowOffset += partitionDecoder.metadata().getRowGroupSize(rg);
            }
        }
    }

    private static long createMergeIndex(
            long srcDataTimestampAddr,
            long sortedTimestampsAddr,
            long mergeDataLo,
            long mergeDataHi,
            long mergeOOOLo,
            long mergeOOOHi,
            long indexSize
    ) {
        // Create "index" for existing timestamp column. When we reshuffle timestamps during merge we will
        // have to go back and find data rows we need to move accordingly
        long timestampIndexAddr = Unsafe.malloc(indexSize, MemoryTag.NATIVE_O3);
        Vect.mergeTwoLongIndexesAsc(
                srcDataTimestampAddr,
                mergeDataLo,
                mergeDataHi - mergeDataLo + 1,
                sortedTimestampsAddr + mergeOOOLo * 16,
                mergeOOOHi - mergeOOOLo + 1,
                timestampIndexAddr
        );
        return timestampIndexAddr;
    }

    /**
     * @param srcColumnVersions the view that describes {@code srcNameTxn}'s directory, which the non-timestamp dedup
     *                          key columns are read back with. The live {@code ColumnVersionWriter} describes the
     *                          partition's COMMITTED directory, so a caller comparing against anything else - a
     *                          task-local staging image, whose tops are its own - has to pass that image's view here.
     */
    private static long getDedupRows(
            long partitionTimestamp,
            long srcNameTxn,
            ColumnVersionReader srcColumnVersions,
            long srcTimestampAddr,
            long mergeDataLo,
            long mergeDataHi,
            long sortedTimestampsAddr,
            long mergeOOOLo,
            long mergeOOOHi,
            ReadOnlyObjList<? extends MemoryCR> oooColumns,
            DedupColumnCommitAddresses dedupCommitAddresses,
            long dedupColSinkAddr,
            TableWriter tableWriter,
            Path tableRootPath,
            long tempIndexAddr,
            boolean isSrcKeyOrdered
    ) {
        if (dedupCommitAddresses == null || dedupCommitAddresses.getColumnCount() == 0) {
            return Vect.mergeDedupTimestampWithLongIndexAsc(
                    srcTimestampAddr,
                    mergeDataLo,
                    mergeDataHi,
                    sortedTimestampsAddr,
                    mergeOOOLo,
                    mergeOOOHi,
                    tempIndexAddr,
                    tableWriter.isCommitDedupSkipMode()
            );
        } else {
            return getDedupRowsWithAdditionalKeys(
                    partitionTimestamp,
                    srcNameTxn,
                    srcColumnVersions,
                    srcTimestampAddr,
                    mergeDataLo,
                    mergeDataHi,
                    sortedTimestampsAddr,
                    mergeOOOLo,
                    mergeOOOHi,
                    oooColumns,
                    dedupCommitAddresses,
                    dedupColSinkAddr,
                    tableWriter,
                    tableRootPath,
                    tempIndexAddr,
                    isSrcKeyOrdered
            );
        }
    }

    private static long getDedupRowsWithAdditionalKeys(
            long partitionTimestamp,
            long srcNameTxn,
            ColumnVersionReader srcColumnVersions,
            long srcTimestampAddr,
            long mergeDataLo,
            long mergeDataHi,
            long sortedTimestampsAddr,
            long mergeOOOLo,
            long mergeOOOHi,
            ReadOnlyObjList<? extends MemoryCR> oooColumns,
            DedupColumnCommitAddresses dedupCommitAddresses,
            long dedupColSinkAddr,
            TableWriter tableWriter,
            Path tableRootPath,
            long tempIndexAddr,
            boolean isSrcKeyOrdered
    ) {
        LOG.info().$("merge dedup with additional keys [table=").$(tableWriter.getTableToken())
                .$(", columnRowCount=").$(mergeDataHi - mergeDataLo + 1)
                .$(", o3RowCount=").$(mergeOOOHi - mergeOOOLo + 1)
                .I$();
        FilesFacade ff = tableWriter.getFilesFacade();
        final long dedupRowCount;
        try {
            mapDedupKeyColumns(
                    partitionTimestamp,
                    srcNameTxn,
                    srcColumnVersions,
                    mergeDataHi,
                    oooColumns,
                    dedupCommitAddresses,
                    dedupColSinkAddr,
                    tableWriter,
                    tableRootPath
            );
            dedupRowCount = Vect.mergeDedupTimestampWithLongIndexIntKeys(
                    srcTimestampAddr,
                    mergeDataLo,
                    mergeDataHi,
                    sortedTimestampsAddr,
                    mergeOOOLo,
                    mergeOOOHi,
                    tempIndexAddr,
                    dedupCommitAddresses.getColumnCount(),
                    DedupColumnCommitAddresses.getAddress(dedupColSinkAddr),
                    tableWriter.isCommitDedupSkipMode(),
                    isSrcKeyOrdered
            );
        } catch (Throwable th) {
            releaseDedupKeyColumnsQuietly(ff, dedupColSinkAddr, 0, dedupCommitAddresses.getColumnCount());
            throw th;
        }
        releaseDedupKeyColumns(ff, dedupColSinkAddr, dedupCommitAddresses.getColumnCount());
        return dedupRowCount;
    }

    private static int coalesceFullyReplacedActions(
            ObjList<O3ParquetMergeStrategy.MergeAction> actionsBuf,
            int actionCount,
            LongList rowGroupBounds,
            long replaceLo,
            long replaceHi,
            int maxRowGroupSize,
            LongList encoded
    ) {
        boolean hasFullyCoveredMerge = false;
        for (int i = 0; i < actionCount; i++) {
            final O3ParquetMergeStrategy.MergeAction action = actionsBuf.getQuick(i);
            if (action.type == O3ParquetMergeStrategy.ActionType.MERGE
                    && O3ParquetMergeStrategy.getRowGroupMin(rowGroupBounds, action.rowGroupIndex) >= replaceLo
                    && O3ParquetMergeStrategy.getRowGroupMax(rowGroupBounds, action.rowGroupIndexHi) <= replaceHi) {
                hasFullyCoveredMerge = true;
                break;
            }
        }
        if (!hasFullyCoveredMerge) {
            return actionCount;
        }

        // Encode transformed actions into a reusable primitive LongList
        // (stride 7: typeOrdinal, rgLoIdx, rgHiIdx, rgLo, rgHi, o3Lo, o3Hi)
        // so we can overwrite actionsBuf cleanly without aliasing live MergeAction instances.
        encoded.clear();
        long pendingO3Lo = -1;
        long pendingO3Hi = -1;
        for (int i = 0; i < actionCount; i++) {
            final O3ParquetMergeStrategy.MergeAction action = actionsBuf.getQuick(i);
            switch (action.type) {
                case COPY_O3 -> {
                    if (pendingO3Lo < 0) {
                        pendingO3Lo = action.o3Lo;
                        pendingO3Hi = action.o3Hi;
                    } else if (action.o3Lo == pendingO3Hi + 1) {
                        pendingO3Hi = action.o3Hi;
                    } else {
                        flushPendingCopyO3(encoded, pendingO3Lo, pendingO3Hi, maxRowGroupSize);
                        pendingO3Lo = action.o3Lo;
                        pendingO3Hi = action.o3Hi;
                    }
                }
                case DROP -> {
                    encodeAction(encoded, O3ParquetMergeStrategy.ActionType.DROP, action.rowGroupIndex, action.rowGroupIndex, -1, -1, -1, -1);
                }
                case MERGE -> {
                    if (O3ParquetMergeStrategy.getRowGroupMin(rowGroupBounds, action.rowGroupIndex) >= replaceLo
                            && O3ParquetMergeStrategy.getRowGroupMax(rowGroupBounds, action.rowGroupIndexHi) <= replaceHi) {
                        for (int rg = action.rowGroupIndex; rg <= action.rowGroupIndexHi; rg++) {
                            encodeAction(encoded, O3ParquetMergeStrategy.ActionType.DROP, rg, rg, -1, -1, -1, -1);
                        }
                        if (action.getO3RowCount() > 0) {
                            if (pendingO3Lo < 0) {
                                pendingO3Lo = action.o3Lo;
                                pendingO3Hi = action.o3Hi;
                            } else if (action.o3Lo == pendingO3Hi + 1) {
                                pendingO3Hi = action.o3Hi;
                            } else {
                                flushPendingCopyO3(encoded, pendingO3Lo, pendingO3Hi, maxRowGroupSize);
                                pendingO3Lo = action.o3Lo;
                                pendingO3Hi = action.o3Hi;
                            }
                        }
                    } else {
                        if (pendingO3Lo >= 0) {
                            flushPendingCopyO3(encoded, pendingO3Lo, pendingO3Hi, maxRowGroupSize);
                            pendingO3Lo = -1;
                            pendingO3Hi = -1;
                        }
                        encodeAction(
                                encoded,
                                O3ParquetMergeStrategy.ActionType.MERGE,
                                action.rowGroupIndex,
                                action.rowGroupIndexHi,
                                action.rgLo,
                                action.rgHi,
                                action.o3Lo,
                                action.o3Hi
                        );
                    }
                }
                case COPY_ROW_GROUP_SLICE -> {
                    if (pendingO3Lo >= 0) {
                        flushPendingCopyO3(encoded, pendingO3Lo, pendingO3Hi, maxRowGroupSize);
                        pendingO3Lo = -1;
                        pendingO3Hi = -1;
                    }
                    encodeAction(
                            encoded,
                            O3ParquetMergeStrategy.ActionType.COPY_ROW_GROUP_SLICE,
                            action.rowGroupIndex,
                            action.rowGroupIndexHi,
                            action.rgLo,
                            action.rgHi,
                            -1,
                            -1
                    );
                }
            }
        }
        if (pendingO3Lo >= 0) {
            flushPendingCopyO3(encoded, pendingO3Lo, pendingO3Hi, maxRowGroupSize);
        }

        final int newCount = encoded.size() / 7;
        for (int i = 0; i < newCount; i++) {
            final int base = i * 7;
            O3ParquetMergeStrategy.MergeAction dst;
            if (i < actionsBuf.size()) {
                dst = actionsBuf.getQuick(i);
            } else {
                dst = new O3ParquetMergeStrategy.MergeAction();
                actionsBuf.add(dst);
            }
            final int typeOrd = (int) encoded.getQuick(base);
            if (typeOrd == O3ParquetMergeStrategy.ActionType.COPY_O3.ordinal()) {
                dst.setCopyO3(encoded.getQuick(base + 5), encoded.getQuick(base + 6));
            } else if (typeOrd == O3ParquetMergeStrategy.ActionType.DROP.ordinal()) {
                dst.setDrop((int) encoded.getQuick(base + 1));
            } else if (typeOrd == O3ParquetMergeStrategy.ActionType.COPY_ROW_GROUP_SLICE.ordinal()) {
                dst.setCopyRowGroupSlice((int) encoded.getQuick(base + 1), encoded.getQuick(base + 3), encoded.getQuick(base + 4));
            } else {
                dst.setMergeRange(
                        (int) encoded.getQuick(base + 1),
                        (int) encoded.getQuick(base + 2),
                        encoded.getQuick(base + 3),
                        encoded.getQuick(base + 4),
                        encoded.getQuick(base + 5),
                        encoded.getQuick(base + 6)
                );
            }
        }
        return newCount;
    }

    private static void encodeAction(
            LongList encoded,
            O3ParquetMergeStrategy.ActionType type,
            int rgLoIdx,
            int rgHiIdx,
            long rgLo,
            long rgHi,
            long o3Lo,
            long o3Hi
    ) {
        encoded.add(type.ordinal());
        encoded.add(rgLoIdx);
        encoded.add(rgHiIdx);
        encoded.add(rgLo);
        encoded.add(rgHi);
        encoded.add(o3Lo);
        encoded.add(o3Hi);
    }

    private static void flushPendingCopyO3(LongList encoded, long o3Lo, long o3Hi, int maxRowGroupSize) {
        final int step = normalizeParquetRowGroupSize(maxRowGroupSize);
        long pos = o3Lo;
        while (pos <= o3Hi) {
            final long end = Math.min(pos + step - 1, o3Hi);
            encodeAction(encoded, O3ParquetMergeStrategy.ActionType.COPY_O3, -1, -1, -1, -1, pos, end);
            pos = end + 1;
        }
    }

    private static long addSaturated(long a, long b) {
        final long sum = a + b;
        return sum < a ? Long.MAX_VALUE : sum;
    }

    private static long estimateO3RangeBytes(
            ReadOnlyObjList<? extends MemoryCR> oooColumns,
            TableRecordMetadata metadata,
            long o3Lo,
            long o3Hi
    ) {
        final long rowCount = o3Hi - o3Lo + 1;
        long totalBytes = 0;
        final int colCount = metadata.getColumnCount();
        for (int col = 0; col < colCount; col++) {
            final int columnType = metadata.getColumnType(col);
            if (columnType <= 0) {
                continue;
            }
            if (ColumnType.isVarSize(columnType)) {
                final MemoryCR oooAuxMem = oooColumns.getQuick(getSecondaryColumnIndex(col));
                final long srcOooAuxAddr = oooAuxMem.addressOf(0);
                final ColumnTypeDriver ctd = ColumnType.getDriver(columnType);
                final long dataBytes = ctd.getDataVectorSize(srcOooAuxAddr, o3Lo, o3Hi);
                final long auxBytes = ctd.auxRowsToBytes(rowCount);
                totalBytes = addSaturated(totalBytes, addSaturated(dataBytes, auxBytes));
            } else {
                final int typeSize = ColumnType.sizeOf(columnType);
                if (typeSize > 0) {
                    totalBytes = addSaturated(totalBytes, rowCount * typeSize);
                }
            }
        }
        return totalBytes;
    }

    @TestOnly
    public static int getByteChunkCountForTest(long rowCount, long estimatedBytes, long rowGroupMaxBytes) {
        return getByteChunkCount(rowCount, estimatedBytes, rowGroupMaxBytes);
    }

    private static int getByteChunkCount(long rowCount, long estimatedBytes, long rowGroupMaxBytes) {
        if (rowGroupMaxBytes <= 0 || rowCount <= 1 || estimatedBytes <= rowGroupMaxBytes) {
            return 1;
        }
        // Overflow-safe ceil(estimatedBytes / rowGroupMaxBytes); guarded above so estimatedBytes > rowGroupMaxBytes >= 1.
        final long chunks = ((estimatedBytes - 1) / rowGroupMaxBytes) + 1;
        return (int) Math.min(rowCount, Math.min(chunks, Integer.MAX_VALUE));
    }

    private static int normalizeParquetRowGroupSize(int rawRowGroupSize) {
        return rawRowGroupSize <= 0 ? DEFAULT_PARQUET_ROW_GROUP_SIZE : Math.max(4, rawRowGroupSize);
    }

    // The number of row groups that a merge of the given number of rows writes, see mergeRowGroupWrite(). Even-split:
    // when the rows exceed 1.5x maxRowGroupSize, ceil(rows / maxChunkTarget) row groups so that none exceeds
    // maxChunkTarget = maxRowGroupSize + maxRowGroupSize / 2. Integer division of maxRowGroupSize / 2 is intentional:
    // the target must be representable exactly in integer arithmetic to avoid off-by-one overflows when distributing
    // remainder rows across chunks.
    private static int getMergeChunkCount(long mergeRowCount, int maxRowGroupSize) {
        final int effectiveMaxRowGroupSize = normalizeParquetRowGroupSize(maxRowGroupSize);
        final long maxChunkTarget = (long) effectiveMaxRowGroupSize + effectiveMaxRowGroupSize / 2;
        return mergeRowCount > maxChunkTarget ? (int) ((mergeRowCount + maxChunkTarget - 1) / maxChunkTarget) : 1;
    }

    // The bytes that the actions [actionLo, actionHi) leave dead when they update the parquet file in place, from the
    // _pm compressed sizes of the row groups: those of a DROP and of a MERGE that re-encodes them. A MERGE that the
    // UPSERT identity check leaves as stored keeps its row groups in place, see
    // O3ParquetMergeContext.setUnchangedMergeActions().
    private static long getProjectedDeadBytes(
            ObjList<O3ParquetMergeStrategy.MergeAction> actions,
            int actionLo,
            int actionHi,
            ParquetMetaFileReader parquetMeta,
            O3ParquetMergeContext ctx
    ) {
        long deadBytes = 0;
        for (int i = actionLo; i < actionHi; i++) {
            final O3ParquetMergeStrategy.MergeAction action = actions.getQuick(i);
            if (action.type == O3ParquetMergeStrategy.ActionType.DROP
                    || (action.type == O3ParquetMergeStrategy.ActionType.MERGE && !ctx.isUnchangedMergeAction(i))) {
                for (int rg = action.rowGroupIndex; rg <= action.rowGroupIndexHi; rg++) {
                    deadBytes += parquetMeta.getRowGroupCompressedSize(rg);
                }
            }
        }
        return deadBytes;
    }

    /**
     * The dedup version that a row group claims in {@code _pm} when it holds its rows in the dedup key order of the
     * commit, see {@link TableWriter#getCommitDedupSortVersion()} and
     * {@link ParquetMetaFileReader#getRowGroupDedupSortVersion}: the commit's dedup version, or no claim when the
     * commit has none or when parquet does not keep that order, see {@link TableUtils#getParquetDedupSortVersion}.
     */
    private static long getParquetDedupSortVersion(TableWriter tableWriter) {
        return TableUtils.getParquetDedupSortVersion(tableWriter.getMetadata(), tableWriter.getCommitDedupSortVersion());
    }

    /**
     * The dedup version that the row groups of a merge claim in {@code _pm} when the merge keeps the rows of the
     * stored row groups {@code [rowGroupIndex, rowGroupIndexHi]} in their stored order and puts no O3 row among
     * the stored rows of a timestamp, see {@link ParquetMetaFileReader#getRowGroupDedupSortVersion}: the commit's
     * dedup version when the stored rows are in its key order and parquet keeps that order, see
     * {@link #getParquetDedupSortVersion}, otherwise no claim.
     * <p>
     * The stored rows are in that order when the designated timestamp is the only dedup key, when the merge
     * reads one row group claiming the commit's dedup version, or when a coalesced run of row groups all claim
     * the commit's dedup version and every tied boundary satisfies {@code prev.lastKey <= next.firstKey} in
     * {@code _pm}.
     */
    private static long getStoredOrderDedupSortVersion(
            TableWriter tableWriter,
            ParquetMetaFileReader parquetMeta,
            int rowGroupIndex,
            int rowGroupIndexHi
    ) {
        final long commitDedupSortVersion = getParquetDedupSortVersion(tableWriter);
        if (commitDedupSortVersion == ParquetMetaFileReader.DEDUP_SORT_VERSION_UNSET) {
            return ParquetMetaFileReader.DEDUP_SORT_VERSION_UNSET;
        }
        final DedupColumnCommitAddresses dedupCommitAddresses = tableWriter.getDedupCommitAddresses();
        if (dedupCommitAddresses == null || dedupCommitAddresses.getColumnCount() == 0) {
            // The designated timestamp is the only key: any order is the key order.
            return commitDedupSortVersion;
        }
        return parquetMeta.isRowGroupRangeDedupKeyOrdered(rowGroupIndex, rowGroupIndexHi, commitDedupSortVersion)
                ? commitDedupSortVersion
                : ParquetMetaFileReader.DEDUP_SORT_VERSION_UNSET;
    }

    /**
     * As {@link #getStoredOrderDedupSortVersion(TableWriter, ParquetMetaFileReader, int, int)}, for a merge whose
     * index is built: when the stored row groups make no claim, one pass over the merge index checks the key order
     * of the rows of each timestamp, comparing keys only where timestamps are equal. The row groups claim the
     * commit's version when the rows are in that order. The dedup key columns at {@code dedupColSinkAddr} describe
     * the merge.
     */
    private static long getStoredOrderDedupSortVersion(
            TableWriter tableWriter,
            ParquetMetaFileReader parquetMeta,
            int rowGroupIndex,
            int rowGroupIndexHi,
            long mergeIndexAddr,
            long mergeRowCount,
            long dedupColSinkAddr
    ) {
        final long storedOrderDedupSortVersion = getStoredOrderDedupSortVersion(tableWriter, parquetMeta, rowGroupIndex, rowGroupIndexHi);
        if (storedOrderDedupSortVersion != ParquetMetaFileReader.DEDUP_SORT_VERSION_UNSET) {
            return storedOrderDedupSortVersion;
        }
        final long commitDedupSortVersion = getParquetDedupSortVersion(tableWriter);
        if (commitDedupSortVersion == ParquetMetaFileReader.DEDUP_SORT_VERSION_UNSET) {
            return ParquetMetaFileReader.DEDUP_SORT_VERSION_UNSET;
        }
        // the designated timestamp is not the only key, see getStoredOrderDedupSortVersion()
        final long unorderedTimestamps = Vect.dedupMergeIndexSortKeys(
                mergeIndexAddr,
                mergeRowCount,
                tableWriter.getDedupCommitAddresses().getColumnCount(),
                DedupColumnCommitAddresses.getAddress(dedupColSinkAddr),
                false
        );
        return unorderedTimestamps == 0 ? commitDedupSortVersion : ParquetMetaFileReader.DEDUP_SORT_VERSION_UNSET;
    }

    /**
     * Returns true if any two adjacent row groups share a boundary timestamp
     * (rg[i].max == rg[i+1].min) that the sorted O3 batch [srcOooLo, srcOooHi] also
     * contains. In that case computeMergeActions will coalesce the tied row groups
     * into one multi-group MERGE, which requires the rewrite path.
     */
    private static boolean hasCoalescableBoundaryTie(
            ParquetPartitionDecoder partitionDecoder,
            ParquetMetaFileReader meta,
            int rowGroupCount,
            int timestampParquetIdx,
            long sortedTimestampsAddr,
            long srcOooLo,
            long srcOooHi
    ) {
        if (rowGroupCount < 2 || srcOooHi < srcOooLo) {
            return false;
        }
        long prevMax = readRowGroupTimestampBound(partitionDecoder, meta, 0, timestampParquetIdx, true);
        for (int rg = 1; rg < rowGroupCount; rg++) {
            final long curMin = readRowGroupTimestampBound(partitionDecoder, meta, rg, timestampParquetIdx, false);
            if (prevMax == curMin) {
                final long idx = Vect.boundedBinarySearchIndexT(sortedTimestampsAddr, curMin, srcOooLo, srcOooHi, Vect.BIN_SEARCH_SCAN_DOWN);
                if (idx >= srcOooLo && Unsafe.getLong(sortedTimestampsAddr + idx * TIMESTAMP_MERGE_ENTRY_BYTES) == curMin) {
                    return true;
                }
            }
            prevMax = readRowGroupTimestampBound(partitionDecoder, meta, rg, timestampParquetIdx, true);
        }
        return false;
    }

    /**
     * Whether the commit at {@code txn} would rebuild an index of the parquet partition whose committed column name
     * txn is at or above txn, see {@link #isForeignParquetIndex}. Such a partition takes a rewrite.
     */
    private static boolean hasForeignParquetIndex(TableWriter tableWriter, TableRecordMetadata metadata, long partitionTimestamp, long txn) {
        final ColumnVersionReader columnVersionReader = tableWriter.columnVersionReader();
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (isForeignParquetIndex(metadata, columnVersionReader, partitionTimestamp, i, txn)) {
                LOG.info().$("parquet partition takes a rewrite, its index is named at or above the txn [table=").$(tableWriter.getTableToken())
                        .$(", partition=").$ts(ColumnType.getTimestampDriver(metadata.getTimestampType()), partitionTimestamp)
                        .$(", column=").$safe(metadata.getColumnName(i))
                        .$(", columnNameTxn=").$(columnVersionReader.getColumnNameTxn(partitionTimestamp, i))
                        .$(", txn=").$(txn)
                        .I$();
                return true;
            }
        }
        return false;
    }

    /**
     * Whether {@link #updateParquetIndexes} has an index to maintain; without one, no index file refers to index rows.
     */
    private static boolean hasIndexedSymbolColumn(TableRecordMetadata metadata) {
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (metadata.getColumnType(i) == ColumnType.SYMBOL && metadata.isColumnIndexed(i)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a reader of the committed txn reads the index of an indexed SYMBOL column of the parquet partition
     * under a column top inside the partition, which QuestDB 10.0.1 and older left behind. Such an index holds no
     * row of the top, and the commit zeroes the top. The partition takes a rewrite, which builds the file and its
     * indexes in a new partition directory and leaves the legacy layout to the readers of the committed txn.
     * {@code parquetPath} names data.parquet of the partition and keeps its length.
     */
    private static boolean hasLiveIndexUnderColumnTop(
            TableWriter tableWriter,
            TableRecordMetadata metadata,
            FilesFacade ff,
            Path parquetPath,
            long partitionTimestamp,
            long oldPartitionSize
    ) {
        final int parquetPathLen = parquetPath.size();
        final int partitionDirLen = parquetPathLen - TableUtils.PARQUET_PARTITION_NAME.length() - 1;
        try {
            for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                if (metadata.getColumnType(i) != ColumnType.SYMBOL || !metadata.isColumnIndexed(i)) {
                    continue;
                }
                final long columnTop = tableWriter.columnVersionReader().getColumnTop(partitionTimestamp, i);
                if (columnTop > 0 && columnTop < oldPartitionSize && ff.exists(IndexFactory.keyFileName(
                        metadata.getColumnIndexType(i),
                        parquetPath.trimTo(partitionDirLen),
                        metadata.getColumnName(i),
                        tableWriter.getColumnNameTxn(partitionTimestamp, i)
                ))) {
                    return true;
                }
            }
            return false;
        } finally {
            parquetPath.trimTo(partitionDirLen).concat(TableUtils.PARQUET_PARTITION_NAME).$();
        }
    }

    // Detects a legacy parquet file that stores BOOLEAN/BYTE/SHORT/CHAR/SYMBOL as Required (max def
    // level 0, no definition-level stream). Such a file predates the convention that these
    // no-null-sentinel columns are Optional. Rewriting it migrates the footer to Optional while
    // raw-copying untouched row groups, leaving Required pages under an Optional footer (corrupt
    // reads). The caller forces a full re-encode when this returns true. Modern files report a
    // positive max def level for these columns and are left on the fast raw-copy path.
    private static boolean hasLegacyRequiredNoSentinelColumn(ParquetMetaFileReader meta, int parquetColumnCount) {
        for (int i = 0; i < parquetColumnCount; i++) {
            if (meta.getColumnMaxDefLevel(i) == 0) {
                final int srcTag = ColumnType.tagOf(meta.getColumnType(i));
                if (srcTag == ColumnType.BOOLEAN
                        || srcTag == ColumnType.BYTE
                        || srcTag == ColumnType.SHORT
                        || srcTag == ColumnType.CHAR
                        || srcTag == ColumnType.SYMBOL) {
                    return true;
                }
            }
        }
        return false;
    }

    // Detects a surviving array column whose on-disk encoding (raw BYTE_ARRAY: max def level 1,
    // or nested Parquet LIST: max def level dim + 2) disagrees with the target rawArrayEncoding
    // setting. When a schema change installs a new target schema built with rawArrayEncoding,
    // raw-copying untouched row groups would place raw chunks under a LIST footer (or vice versa).
    private static boolean hasMismatchedArrayEncoding(
            ParquetMetaFileReader meta,
            TableRecordMetadata tableMetadata,
            IntList tableToParquetIdx,
            boolean rawArrayEncoding
    ) {
        for (int i = 0, n = tableMetadata.getColumnCount(); i < n; i++) {
            final int colType = tableMetadata.getColumnType(i);
            if (colType < 0 || !ColumnType.isArray(colType)) {
                continue;
            }
            final int parquetIdx = tableToParquetIdx.getQuick(i);
            if (parquetIdx < 0) {
                continue;
            }
            final int expectedMaxDefLevel = rawArrayEncoding ? 1 : ColumnType.decodeArrayDimensionality(colType) + 2;
            if (meta.getColumnMaxDefLevel(parquetIdx) != expectedMaxDefLevel) {
                return true;
            }
        }
        return false;
    }

    // Whether a live column of a type without NULL, see isNoSentinelType(), that the parquet file holds has a NULL in
    // a row group of [rowGroupLo, rowGroupHi], or a chunk there without a null count. Its NULLs are the rows of a
    // column top, or the NULLs of a column that a lazy ALTER COLUMN TYPE turned into such a type. A merge of the row
    // group writes 0/false over them, unless they stay a column top. A column absent from the file needs no test:
    // the merge and the copy of a row group both write 0/false for its ended top
    private static boolean hasNoSentinelNull(
            ParquetMetaFileReader parquetMeta,
            TableRecordMetadata tableWriterMetadata,
            IntList tableToParquetIdx,
            int rowGroupLo,
            int rowGroupHi
    ) {
        for (int i = 0, n = tableWriterMetadata.getColumnCount(); i < n; i++) {
            final int parquetIdx = tableToParquetIdx.getQuick(i);
            if (parquetIdx < 0 || !isNoSentinelType(tableWriterMetadata.getColumnType(i))) {
                continue;
            }
            for (int rg = rowGroupLo; rg <= rowGroupHi; rg++) {
                if (!parquetMeta.hasChunkNullCount(rg, parquetIdx) || parquetMeta.getChunkNullCount(rg, parquetIdx) > 0) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Whether two pieces the plan keeps would start on the same timestamp, which the geometry refuses. Only a
     * replace-range edge cut makes this shape: when its upper half starts on the next piece's {@code tsLo} - the two
     * pieces touched there - and lies above the range, that half is kept rather than dropped.
     */
    private static boolean hasPlannedTsLoTie(LongList bounds, O3CompositeMergeStrategy.Plan plan, long sortedTimestampsAddr) {
        long prevTsLo = Numbers.LONG_NULL;
        for (int i = 0, n = plan.actions.size(); i < n; i++) {
            final O3CompositeMergeStrategy.Action action = plan.actions.getQuick(i);
            final long tsLo = switch (action.type) {
                case APPEND, KEEP -> O3CompositeMergeStrategy.getTsLo(bounds, action.pieceIndex);
                case NEW_PIECE -> getTimestampIndexValue(sortedTimestampsAddr, action.o3Lo);
                case MERGE -> Math.min(
                        O3CompositeMergeStrategy.getTsLo(bounds, action.pieceIndex),
                        getTimestampIndexValue(sortedTimestampsAddr, action.o3Lo)
                );
                case DROP -> Numbers.LONG_NULL;
            };
            if (tsLo == Numbers.LONG_NULL) {
                continue;
            }
            if (tsLo == prevTsLo) {
                return true;
            }
            prevTsLo = tsLo;
        }
        return false;
    }

    /**
     * Returns true if the row group holds a row with timestamp in [replaceLo, replaceHi].
     * Decodes only the timestamp column, the single entry of {@code timestampColumn}.
     */
    private static boolean hasRowInReplaceRange(
            ParquetPartitionDecoder decoder,
            RowGroupBuffers rowGroupBuffers,
            DirectIntList timestampColumn,
            int rowGroupIndex,
            int rowGroupRowCount,
            long replaceLo,
            long replaceHi
    ) {
        O3ParquetCounters.onReplaceRangeDecode();
        final int decoded = decoder.decodeRowGroup(rowGroupBuffers, timestampColumn, rowGroupIndex, 0, rowGroupRowCount);
        assert decoded == rowGroupRowCount : "decoded " + decoded + " rows, expected " + rowGroupRowCount;
        final long timestampDataPtr = rowGroupBuffers.getChunkDataPtr(0);
        assert timestampDataPtr != 0;
        // last row with ts <= replaceHi; the row group is sorted by timestamp
        final long idx = Vect.boundedBinarySearch64Bit(timestampDataPtr, replaceHi, 0, rowGroupRowCount - 1, Vect.BIN_SEARCH_SCAN_DOWN);
        return idx >= 0 && Unsafe.getLong(timestampDataPtr + idx * Long.BYTES) >= replaceLo;
    }

    /**
     * Whether a column the parquet file carries holds a non-NULL value below its {@code _cv} column top, judged from
     * the {@code _pm} null counts alone. Such a top is stale: QuestDB 9.3.4 - 10.0.1 merged O3 rows in place, zeroing
     * the parquet-level column tops but not the ones in {@code _cv}.
     */
    private static boolean hasStaleColumnTops(
            TableWriter tableWriter,
            TableRecordMetadata metadata,
            ParquetMetaFileReader parquetMeta,
            IntList tableToParquetIdx,
            long partitionTimestamp
    ) {
        final ColumnVersionReader columnVersionReader = tableWriter.columnVersionReader();
        final long rowCount = parquetMeta.getPartitionRowCount();
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (metadata.getColumnType(i) < 0) {
                continue;
            }
            final int parquetIdx = tableToParquetIdx.getQuick(i);
            if (parquetIdx < 0) {
                continue;
            }
            long columnTop = columnVersionReader.getColumnTop(partitionTimestamp, i);
            if (columnTop < 0 || columnTop > rowCount) {
                // the column is absent from the partition
                columnTop = rowCount;
            }
            if (columnTop > 0 && parquetMeta.hasNonNullValuesInsideColumnTop(parquetIdx, columnTop)) {
                return true;
            }
        }
        return false;
    }

    // The dead-bytes gate: whether the bytes of the parquet file that are dead after the commit, the projected unused
    // bytes, are too many for an in-place update, so that the commit rewrites the file instead of roughly doubling it.
    // The projection lies inside the current file, so its share stays below 1.0, and a ratio of 1.0 with
    // Long.MAX_VALUE bytes disables the gate.
    private static boolean isDeadBytesOverLimit(long projectedUnusedBytes, long parquetSize, CairoConfiguration configuration) {
        // the file holds at least one row group
        assert parquetSize > 0;
        return (double) projectedUnusedBytes / parquetSize > configuration.getPartitionEncoderParquetO3RewriteUnusedRatio()
                || projectedUnusedBytes > configuration.getPartitionEncoderParquetO3RewriteUnusedMaxBytes();
    }

    // Whether the merge of the first MERGE, which the UPSERT identity check found identical, writes its row groups as
    // stored, see isUpsertIdenticalUpToPartitionMax(). The actions before it copy the row groups before it, so the
    // merge writes it from the output row where it starts in the file
    private static boolean isKeptTopMergeUnchanged(
            O3ParquetMergeStrategy.MergeAction action,
            ParquetMetaFileReader parquetMeta,
            PartitionUpdater partitionUpdater
    ) {
        long rowOffset = 0;
        for (int rg = 0; rg < action.rowGroupIndex; rg++) {
            rowOffset += parquetMeta.getRowGroupSize(rg);
        }
        return partitionUpdater.isRowGroupRewriteUnchanged(action.rowGroupIndex, action.rowGroupIndexHi, rowOffset);
    }

    // Whether updateParquetIndexes, in the commit at txn, rebuilds the index of the column on the parquet partition
    // and the committed column name txn of the column there is at or above txn. Every name the table creates is below
    // txn; only ATTACH of a partition directory copied from another table pins such a name, from the file names
    // (TableWriter.attachPartitionPinColumnVersions). An in-place rebuild names its version txn, which that name can
    // equal or a later commit's txn can reach while its files, its purge or its readers are live, so the partition
    // takes a rewrite, which names the index txn in the new directory. Shared with
    // TableWriter.versionForeignParquetIndexes, which moves _cv to txn for the same columns.
    static boolean isForeignParquetIndex(
            TableRecordMetadata metadata,
            ColumnVersionReader columnVersionReader,
            long partitionTimestamp,
            int columnIndex,
            long txn
    ) {
        return isRebuiltParquetIndex(metadata, columnIndex)
                && columnVersionReader.getColumnNameTxn(partitionTimestamp, columnIndex) >= txn;
    }

    // Columns whose index updateParquetIndexes rebuilds on a parquet partition. Shared with
    // TableWriter.versionRebuiltParquetIndexes, which versions _cv for the same columns.
    static boolean isRebuiltParquetIndex(TableRecordMetadata metadata, int columnIndex) {
        return metadata.getColumnType(columnIndex) == ColumnType.SYMBOL
                && metadata.isColumnIndexed(columnIndex)
                && metadata.getIndexValueBlockCapacity(columnIndex) >= 0;
    }

    // Whether the type has no NULL value: BOOLEAN, BYTE and SHORT. A column top in a parquet file reads NULL where the
    // materialized top reads 0/false. CHAR 0 is NULL
    private static boolean isNoSentinelType(int columnType) {
        return columnType == ColumnType.BOOLEAN || columnType == ColumnType.BYTE || columnType == ColumnType.SHORT;
    }

    // Whether the first stage of a row group merge prepares the column. That is every column, except when the first
    // stage prepares the designated timestamp and the dedup key columns only: the columns the dedup compares to
    // decide whether the merge changes the row group at all.
    private static boolean isRowGroupMergeFirstStageColumn(
            TableRecordMetadata tableWriterMetadata,
            int columnIndex,
            int timestampIndex,
            boolean isKeyColumnsOnly
    ) {
        return !isKeyColumnsOnly || columnIndex == timestampIndex || tableWriterMetadata.isDedupKey(columnIndex);
    }

    /**
     * Whether every O3 row at or below the partition max of an UPSERT commit replaces a row of the parquet
     * partition with identical values, as native's {@link TableWriter#checkDedupCommitIdenticalToPartition}
     * finds for a native partition. Such a commit runs in SKIP mode, which keeps the stored rows and leaves the
     * partition as it is, or appends the O3 rows past the max. Runs before the output opens: for each MERGE up
     * to the max, it decodes and dedups the key columns, then decodes the other columns and compares them with
     * the O3 rows that replace the stored rows. A COPY_O3 up to the max holds new rows, the commit then changes
     * the partition.
     * <p>
     * In SKIP mode the dedup drops every O3 row at or below the max, and the output keeps every column top, so
     * the merge loop leaves every MERGE up to the max as stored, see
     * {@link O3ParquetMergeContext#setUnchangedMergeActions}, also one that holds a NULL of a BOOLEAN, BYTE or
     * SHORT column. Of the MERGEs, only one of the last row group that also takes the O3 rows past the max writes
     * rows: it is the last action the check visits, and the first one the merge loop writes.
     * <p>
     * When a MERGE changes the partition, the commit runs in UPSERT mode. An identical MERGE then reproduces its
     * row groups as stored, except for the NULLs of a BOOLEAN, BYTE or SHORT column, which its merge writes as
     * 0/false unless they stay a column top. So the merge loop leaves the row groups of an identical MERGE as they
     * are unless they hold such a NULL, see {@link #hasNoSentinelNull}. The NULLs of such a column are a leading
     * run of rows, the top, so the check leaves unchanged the identical MERGEs after the last one that the merge
     * loop merges.
     * <p>
     * The output keeps a top that ends below the column top row limit, the rows before the first O3 row, and the
     * merge writes its rows as NULLs. Only the first MERGE can hold such rows: a later one starts past the limit.
     * Whether its NULLs are exactly those rows, and its merge writes its row groups as stored, the partition
     * updater tells, see {@link PartitionUpdater#isRowGroupRewriteUnchanged}: the top that the output keeps lives
     * in the parquet footer. The check leaves that question open, see
     * {@link O3ParquetMergeContext#setKeptTopMergeAction}, and the job asks it when the UPSERT output opens. When
     * the merge does not write the row groups as stored, the job merges the MERGE, and frees what the check kept.
     * A rewrite that copies row groups through ParquetRowGroupMaterializer re-encodes them, as does a merge that
     * writes more than one row group: the merge loop merges such a MERGE, as before.
     * <p>
     * When the merge loop merges no action before the one where the check stops, the check keeps what it prepared
     * of that merge, see {@link O3ParquetMergeContext#keepRowGroupMerge}: the keys and the merge index, which live
     * in buffers of their own, and the other columns when it decoded them and {@code isCopyMaterializing} is false.
     * When it is true, the rewrite copies the row groups before the action through ParquetRowGroupMaterializer,
     * which decodes into the buffers of the other columns. The check stops at the MERGE that changes the partition,
     * and at the MERGE past the max, which it keeps with the merge index of the SKIP dedup. After another identical
     * MERGE the check frees what it prepared: in UPSERT mode the merge loop merges the MERGEs that it does not leave
     * as stored in order, in the same buffers.
     *
     * @param isCopyMaterializing whether the rewrite copies row groups through ParquetRowGroupMaterializer
     * @param maxRowGroupSize     the row group size of the partition encoder, see {@link #getMergeChunkCount}
     */
    private static boolean isUpsertIdenticalUpToPartitionMax(
            ObjList<O3ParquetMergeStrategy.MergeAction> actions,
            int actionCount,
            long o3HiUpToPartitionMax,
            boolean isCopyMaterializing,
            int maxRowGroupSize,
            DirectIntList parquetColumns,
            ReadOnlyObjList<? extends MemoryCR> oooColumns,
            long sortedTimestampsAddr,
            TableWriter tableWriter,
            ParquetPartitionDecoder decoder,
            int timestampIndex,
            long partitionTimestamp,
            TableRecordMetadata tableWriterMetadata,
            long dedupColSinkAddr,
            IntList tableToParquetIdx,
            LongList nullBufs,
            LongList srcPtrs,
            O3ParquetMergeContext ctx
    ) {
        // the first action of the identical MERGEs that the merge loop leaves unchanged
        int unchangedActionLo = 0;
        // whether the merge loop merges an action before this one
        boolean isMergedBefore = false;
        // the first MERGE when it is identical and its NULLs of a column without NULL may be the rows of the kept
        // top, -1 otherwise, see O3ParquetMergeContext.setKeptTopMergeAction()
        int keptTopMergeAction = -1;
        boolean isFirstMerge = true;
        int i = 0;
        for (; i < actionCount; i++) {
            final O3ParquetMergeStrategy.MergeAction action = actions.getQuick(i);
            if (action.type == O3ParquetMergeStrategy.ActionType.COPY_ROW_GROUP_SLICE) {
                continue;
            }
            if (action.o3Lo > o3HiUpToPartitionMax) {
                // this action and the ones after it hold the O3 rows past the max
                break;
            }
            if (action.type == O3ParquetMergeStrategy.ActionType.COPY_O3) {
                ctx.setUnchangedMergeActions(unchangedActionLo, i);
                ctx.setKeptTopMergeAction(keptTopMergeAction);
                return false;
            }
            long rgRowCount = 0;
            for (int g = action.rowGroupIndex; g <= action.rowGroupIndexHi; g++) {
                rgRowCount += decoder.metadata().getRowGroupSize(g);
            }
            assert rgRowCount <= Integer.MAX_VALUE;
            final int rgSize = (int) rgRowCount;
            boolean isMergeKept = false;
            try {
                final long duplicateCount;
                if (i == ctx.getPreparedMergeActionIndex()) {
                    // computeColumnTopRowLimit() prepared the first stage of this merge, as the check would: the keys
                    // and the merge index of the UPSERT dedup. The check takes it over, and frees or keeps it below.
                    assert ctx.isPreparedMergeKeyColumnsOnly();
                    duplicateCount = ctx.getPreparedMergeDuplicateCount();
                    tableWriter.addUpsertIdentityCheckDecodedColumns(ctx.getMergeFirstStageDecodedColumnCount());
                } else {
                    // the merges of the check prepare in order, the one computeColumnTopRowLimit() kept comes first
                    assert ctx.getPreparedMergeActionIndex() == -1;
                    duplicateCount = mergeRowGroupPrepare(
                            parquetColumns,
                            oooColumns,
                            sortedTimestampsAddr,
                            tableWriter,
                            decoder,
                            rgSize,
                            action.rowGroupIndex,
                            action.rowGroupIndexHi,
                            timestampIndex,
                            partitionTimestamp,
                            action.o3Lo,
                            action.o3Hi,
                            tableWriterMetadata,
                            dedupColSinkAddr,
                            tableToParquetIdx,
                            nullBufs,
                            srcPtrs,
                            true,
                            false,
                            Long.MAX_VALUE,
                            Long.MIN_VALUE,
                            ctx
                    );
                    tableWriter.addUpsertIdentityCheckDecodedColumns(parquetColumns.size() / 2);
                }
                if (duplicateCount != Math.min(action.o3Hi, o3HiUpToPartitionMax) - action.o3Lo + 1) {
                    if (!isMergedBefore) {
                        ctx.keepRowGroupMerge(i, duplicateCount, true);
                        isMergeKept = true;
                    }
                    ctx.setUnchangedMergeActions(unchangedActionLo, i);
                    ctx.setKeptTopMergeAction(keptTopMergeAction);
                    return false;
                }
                mergeRowGroupPrepareOtherColumns(
                        parquetColumns,
                        tableWriter,
                        decoder,
                        rgSize,
                        action.rowGroupIndex,
                        action.rowGroupIndexHi,
                        timestampIndex,
                        tableWriterMetadata,
                        tableToParquetIdx,
                        nullBufs,
                        srcPtrs,
                        ctx
                );
                tableWriter.addUpsertIdentityCheckDecodedColumns(parquetColumns.size() / 2);
                // Every O3 row of the merge up to the max replaces a stored row and the O3 rows past the max sort
                // after the stored rows, so the first rgSize rows of the merge index map onto the stored rows
                final long mergeIndexAddr = ctx.getMergeIndexAddr();
                final IntList activeColIndices = ctx.getMergeActiveColIndices();
                long storedTimestampsAddr = 0;
                for (int ai = 0, n = ctx.getMergeActiveColCount(); ai < n; ai++) {
                    final int columnIndex = activeColIndices.getQuick(ai);
                    if (columnIndex == timestampIndex) {
                        // as the first stage prepared it: the designated timestamp is never converted and has no top
                        storedTimestampsAddr = srcPtrs.getQuick(ai * 2);
                        continue;
                    }
                    if (tableWriterMetadata.isDedupKey(columnIndex)) {
                        continue;
                    }
                    final int columnType = tableWriterMetadata.getColumnType(columnIndex);
                    final boolean isVarSize = ColumnType.isVarSize(columnType);
                    final long commitDataAddr = oooColumns.getQuick(getPrimaryColumnIndex(columnIndex)).addressOf(0);
                    final long commitAuxAddr = isVarSize ? oooColumns.getQuick(getSecondaryColumnIndex(columnIndex)).addressOf(0) : 0;
                    if (!FrameAlgebra.isColumnMergeIdentical(
                            columnType,
                            srcPtrs.getQuick(ai * 2 + 1),
                            srcPtrs.getQuick(ai * 2),
                            rgSize,
                            commitAuxAddr,
                            commitDataAddr,
                            mergeIndexAddr,
                            rgSize
                    )) {
                        if (!isMergedBefore && !isCopyMaterializing) {
                            ctx.keepRowGroupMerge(i, duplicateCount, false);
                            isMergeKept = true;
                        }
                        ctx.setUnchangedMergeActions(unchangedActionLo, i);
                        ctx.setKeptTopMergeAction(keptTopMergeAction);
                        return false;
                    }
                }
                if (action.o3Hi > o3HiUpToPartitionMax) {
                    // The MERGE of the last row group also takes the O3 rows past the max: the commit runs in SKIP
                    // mode, which keeps the stored rows of the merge and drops the O3 rows that replace them. The O3
                    // rows past the max sort after the stored rows, so the SKIP dedup builds the merge index that a
                    // commit without dedup builds from the stored rows and the O3 rows past the max
                    if (!isCopyMaterializing) {
                        assert storedTimestampsAddr != 0;
                        assert ctx.getMergeRowCount() == rgSize + action.o3Hi - o3HiUpToPartitionMax;
                        Vect.mergeTwoLongIndexesAsc(
                                storedTimestampsAddr,
                                0,
                                rgSize,
                                sortedTimestampsAddr + (o3HiUpToPartitionMax + 1) * TIMESTAMP_MERGE_ENTRY_BYTES,
                                action.o3Hi - o3HiUpToPartitionMax,
                                mergeIndexAddr
                        );
                        // The index holds the stored rows in their stored order again, whatever order the first
                        // stage gave them, and the O3 rows past the max after them, in the key order of the commit.
                        ctx.setMergeDedupSortVersion(getStoredOrderDedupSortVersion(
                                tableWriter,
                                decoder.metadata(),
                                action.rowGroupIndex,
                                action.rowGroupIndexHi,
                                mergeIndexAddr,
                                ctx.getMergeRowCount(),
                                dedupColSinkAddr
                        ));
                        ctx.setMergeKeySortPending(false);
                        ctx.keepRowGroupMerge(i, duplicateCount, false);
                        isMergeKept = true;
                    }
                    ctx.setUnchangedMergeActions(0, i);
                    return true;
                }
            } finally {
                if (!isMergeKept) {
                    ctx.freeRowGroupMerge();
                }
            }
            if (hasNoSentinelNull(decoder.metadata(), tableWriterMetadata, tableToParquetIdx, action.rowGroupIndex, action.rowGroupIndexHi)) {
                if (isFirstMerge && !isCopyMaterializing && getMergeChunkCount(rgSize, maxRowGroupSize) == 1) {
                    // its NULLs may be the rows of the kept top, which its merge writes as NULLs
                    keptTopMergeAction = i;
                } else {
                    // the merge loop merges this MERGE when a later one changes the partition, and the ones before it
                    unchangedActionLo = i + 1;
                    isMergedBefore = true;
                    keptTopMergeAction = -1;
                }
            }
            isFirstMerge = false;
        }
        ctx.setUnchangedMergeActions(0, i);
        return true;
    }

    /**
     * Describes the dedup key columns of a partition and of the O3 data in the sink at {@code dedupColSinkAddr}, for
     * the native dedup comparisons: opens and maps the partition side of each key through row {@code mergeDataHi}.
     * The sink owns every resource from the moment it exists, so the caller releases it with
     * {@link #releaseDedupKeyColumns} when done, or {@link #releaseDedupKeyColumnsQuietly} when this throws.
     */
    private static void mapDedupKeyColumns(
            long partitionTimestamp,
            long srcNameTxn,
            ColumnVersionReader srcColumnVersions,
            long mergeDataHi,
            ReadOnlyObjList<? extends MemoryCR> oooColumns,
            DedupColumnCommitAddresses dedupCommitAddresses,
            long dedupColSinkAddr,
            TableWriter tableWriter,
            Path tableRootPath
    ) {
        TableRecordMetadata metadata = tableWriter.getMetadata();
        int dedupColumnIndex = 0;
        int tableRootPathLen = tableRootPath.size();
        FilesFacade ff = tableWriter.getFilesFacade();

        // releaseDedupKeyColumns() unmaps with O3Utils.unmap(), which uses the same tag
        final int mapMemTag = MemoryTag.MMAP_O3;
        // From here on the sink owns every key column resource: each one goes into it as soon as it exists,
        // so whichever call below throws, the release finds exactly what was acquired. Zeroed slots hold nothing.
        dedupCommitAddresses.clear(dedupColSinkAddr);
        try {
            for (int i = 0; i < metadata.getColumnCount(); i++) {
                int columnType = metadata.getColumnType(i);
                if (columnType > 0 && metadata.isDedupKey(i) && i != metadata.getTimestampIndex()) {
                    final int columnSize = !ColumnType.isVarSize(columnType) ? ColumnType.sizeOf(columnType) : -1;
                    final long srcColumnTop = srcColumnVersions.getColumnTop(partitionTimestamp, i);
                    // -1 is "this partition has no record for the column at all", which puts its top above every
                    // row the merge reads and makes the whole data side NULL.
                    final long columnTop = srcColumnTop > -1L ? srcColumnTop : mergeDataHi + 1;
                    CharSequence columnName = metadata.getColumnName(i);
                    long columnNameTxn = srcColumnVersions.getColumnNameTxn(partitionTimestamp, i);

                    long addr = DedupColumnCommitAddresses.setColValues(
                            dedupColSinkAddr,
                            dedupColumnIndex,
                            columnType,
                            columnSize,
                            columnTop
                    );

                    if (columnTop > mergeDataHi) {
                        // column is all nulls because of column top
                        DedupColumnCommitAddresses.setColAddressValues(addr, DedupColumnCommitAddresses.NULL);

                        if (columnSize > 0) {
                            final long oooColAddress = oooColumns.get(getPrimaryColumnIndex(i)).addressOf(0);
                            DedupColumnCommitAddresses.setO3DataAddressValues(addr, oooColAddress);
                            DedupColumnCommitAddresses.setReservedValuesSet1(
                                    addr,
                                    -1,
                                    -1,
                                    -1
                            );
                        } else {
                            // Var len columns
                            final long oooVarColAddress = oooColumns.get(getPrimaryColumnIndex(i)).addressOf(0);
                            final long oooVarColSize = oooColumns.get(getPrimaryColumnIndex(i)).addressHi() - oooVarColAddress;
                            final long oooAuxColAddress = oooColumns.get(getSecondaryColumnIndex(i)).addressOf(0);

                            DedupColumnCommitAddresses.setO3DataAddressValues(addr, oooAuxColAddress, oooVarColAddress, oooVarColSize);
                            DedupColumnCommitAddresses.setReservedValuesSet1(
                                    addr,
                                    -1,
                                    -1,
                                    -1
                            );
                            DedupColumnCommitAddresses.setReservedValuesSet2(
                                    addr,
                                    0,
                                    -1
                            );
                        }
                    } else { // if (columnTop > mergeDataHi)
                        if (columnSize > 0) {
                            // Fixed length column
                            TableUtils.setSinkForNativePartition(
                                    tableRootPath.trimTo(tableRootPathLen).slash(),
                                    tableWriter.getMetadata().getTimestampType(),
                                    tableWriter.getPartitionBy(),
                                    partitionTimestamp,
                                    srcNameTxn
                            );
                            long fd = TableUtils.openRO(ff, TableUtils.dFile(tableRootPath, columnName, columnNameTxn), LOG);
                            DedupColumnCommitAddresses.setReservedValuesSet1(addr, 0, 0, fd);

                            long fixMapSize = (mergeDataHi + 1 - columnTop) * columnSize;
                            long fixMappedAddress = TableUtils.mapAppendColumnBuffer(
                                    ff,
                                    fd,
                                    0,
                                    fixMapSize,
                                    false,
                                    mapMemTag
                            );
                            DedupColumnCommitAddresses.setReservedValuesSet1(addr, fixMappedAddress, fixMapSize, fd);

                            DedupColumnCommitAddresses.setColAddressValues(addr, Math.abs(fixMappedAddress) - columnTop * columnSize);

                            final long oooColAddress = oooColumns.get(getPrimaryColumnIndex(i)).addressOf(0);
                            DedupColumnCommitAddresses.setO3DataAddressValues(addr, oooColAddress);
                        } else {
                            // Variable length column
                            long rows = mergeDataHi + 1 - columnTop;
                            ColumnTypeDriver driver = ColumnType.getDriver(columnType);
                            long auxMapSize = driver.getAuxVectorSize(rows);

                            TableUtils.setSinkForNativePartition(
                                    tableRootPath.trimTo(tableRootPathLen).slash(),
                                    tableWriter.getMetadata().getTimestampType(),
                                    tableWriter.getPartitionBy(),
                                    partitionTimestamp,
                                    srcNameTxn
                            );
                            long auxFd = TableUtils.openRO(ff, TableUtils.iFile(tableRootPath, columnName, columnNameTxn), LOG);
                            DedupColumnCommitAddresses.setReservedValuesSet1(addr, 0, 0, auxFd);
                            long auxMappedAddress = TableUtils.mapAppendColumnBuffer(
                                    ff,
                                    auxFd,
                                    0,
                                    auxMapSize,
                                    false,
                                    mapMemTag
                            );
                            DedupColumnCommitAddresses.setReservedValuesSet1(addr, auxMappedAddress, auxMapSize, auxFd);

                            long varMapSize = driver.getDataVectorSizeAt(auxMappedAddress, rows - 1);
                            long varFd = -1;
                            long varMappedAddress = 0;
                            if (varMapSize > 0) {
                                TableUtils.setSinkForNativePartition(
                                        tableRootPath.trimTo(tableRootPathLen).slash(),
                                        tableWriter.getMetadata().getTimestampType(),
                                        tableWriter.getPartitionBy(),
                                        partitionTimestamp,
                                        srcNameTxn
                                );
                                varFd = TableUtils.openRO(ff, TableUtils.dFile(tableRootPath, columnName, columnNameTxn), LOG);
                                DedupColumnCommitAddresses.setReservedValuesSet2(addr, 0, varFd);
                                varMappedAddress = TableUtils.mapAppendColumnBuffer(
                                        ff,
                                        varFd,
                                        0,
                                        varMapSize,
                                        false,
                                        mapMemTag
                                );
                            }

                            long auxRecSize = driver.auxRowsToBytes(1);
                            // Also records varMapSize, the length releaseDedupKeyColumns() unmaps the data with.
                            DedupColumnCommitAddresses.setColAddressValues(addr, auxMappedAddress - columnTop * auxRecSize, varMappedAddress, varMapSize);
                            DedupColumnCommitAddresses.setReservedValuesSet2(addr, varMappedAddress, varFd);

                            MemoryCR oooVarCol = oooColumns.get(getPrimaryColumnIndex(i));
                            final long oooVarColAddress = oooVarCol.addressOf(0);
                            final long oooVarColSize = oooVarCol.addressHi() - oooVarColAddress;
                            final long oooAuxColAddress = oooColumns.get(getSecondaryColumnIndex(i)).addressOf(0);

                            DedupColumnCommitAddresses.setO3DataAddressValues(addr, oooAuxColAddress, oooVarColAddress, oooVarColSize);
                        }
                    }
                    dedupColumnIndex++;
                } // if (columnType > 0 && metadata.isDedupKey(i) && i != metadata.getTimestampIndex())
            }
        } finally {
            // The path is the caller's, which may map the keys again.
            tableRootPath.trimTo(tableRootPathLen);
        }
    }

    // Decodes the listed columns of the row group, or of the run of row groups that a coalesced merge
    // spans, into the buffers.
    private static void mergeRowGroupDecode(
            TableWriter tableWriter,
            ParquetPartitionDecoder decoder,
            RowGroupBuffers rowGroupBuffers,
            DirectIntList parquetColumns,
            int rowGroupIndex,
            int rowGroupIndexHi,
            int rowGroupSize
    ) {
        tableWriter.addParquetMergeDecodedColumns(parquetColumns.size() / 2);
        if (rowGroupIndexHi > rowGroupIndex) {
            // Coalesced run: a timestamp value straddles the boundaries of row groups
            // [rowGroupIndex..rowGroupIndexHi]. Decode them all into one buffer so the
            // dedup compares the shared-timestamp key against every existing copy.
            final long decoded = decoder.decodeRowGroupRange(rowGroupBuffers, parquetColumns, rowGroupIndex, rowGroupIndexHi);
            assert decoded == rowGroupSize : "decoded " + decoded + " rows, expected " + rowGroupSize;
        } else {
            decoder.decodeRowGroup(rowGroupBuffers, parquetColumns, rowGroupIndex, 0, rowGroupSize);
        }
    }

    /**
     * The first stage of a merge of O3 rows into a row group of a parquet partition, or into a run of row
     * groups that a coalesced merge action spans: decodes the columns of the row group, prepares them as
     * target-typed sources and builds the merge index of the existing rows and the O3 rows, with dedup when
     * the commit deduplicates. {@link #mergeRowGroupWrite} completes the merge.
     * <p>
     * In SKIP mode the dedup keeps every existing row and drops each O3 row that matches one, so the merge
     * reproduces the row group as it is when the dedup drops all of its O3 rows. To find this out without
     * reading the other columns, the first stage decodes only the designated timestamp and the dedup key columns
     * when {@code isKeyColumnsOnly}, into buffers of their own, and the second stage decodes the other columns.
     * The merge passes {@code isKeyColumnsOnly == isSkipMode}; the UPSERT identity check, see
     * {@link #isUpsertIdenticalUpToPartitionMax}, decodes the keys only and dedups in UPSERT mode, and may keep
     * the merge for the merge loop to complete.
     * <p>
     * A replace commit, {@code replaceLo <= replaceHi}, drops the existing rows inside its range, keeps the
     * rest and splices the O3 slice between them; replace and dedup never combine.
     * <p>
     * The merge index and the source buffers stay in the context until the caller frees them with
     * {@link O3ParquetMergeContext#freeRowGroupMerge()}, whichever way the merge ends.
     *
     * @return the number of rows that the dedup or the replace range dropped; the caller adds the dedup ones to
     * the dedup counter
     */
    private static long mergeRowGroupPrepare(
            DirectIntList parquetColumns,
            ReadOnlyObjList<? extends MemoryCR> oooColumns,
            long sortedTimestampsAddr,
            TableWriter tableWriter,
            ParquetPartitionDecoder decoder,
            int rowGroupSize,
            int rowGroupIndex,
            int rowGroupIndexHi,
            int timestampIndex,
            long partitionTimestamp,
            long mergeRangeLo,
            long mergeRangeHi,
            TableRecordMetadata tableWriterMetadata,
            long dedupColSinkAddr,
            IntList tableToParquetIdx,
            LongList nullBufs,
            LongList srcPtrs,
            boolean isKeyColumnsOnly,
            boolean isSkipMode,
            long replaceLo,
            long replaceHi,
            O3ParquetMergeContext ctx
    ) {
        final int columnCount = tableWriterMetadata.getColumnCount();
        ctx.ofRowGroupMerge(columnCount);
        final IntList activeColIndices = ctx.getMergeActiveColIndices();
        final IntList activeToDecodeIdx = ctx.getMergeActiveToDecodeIdx();
        final RowGroupBuffers rowGroupBuffers = isKeyColumnsOnly ? ctx.getKeyRowGroupBuffers() : ctx.getRowGroupBuffers();

        // Build the decode list: only columns of this stage that are present in the parquet file.
        // Also build activeToDecodeIdx mapping: for each active column position,
        // store the decode buffer index (-1 if the column is missing from parquet,
        // or if the second stage prepares it).
        parquetColumns.clear();
        int timestampColumnChunkIndex = -1;
        int activeColCount = 0;
        int decodeColCount = 0;
        for (int columnIndex = 0; columnIndex < columnCount; columnIndex++) {
            int columnType = tableWriterMetadata.getColumnType(columnIndex);
            if (columnType < 0) {
                continue;
            }
            int parquetIdx = tableToParquetIdx.getQuick(columnIndex);
            if (parquetIdx >= 0 && isRowGroupMergeFirstStageColumn(tableWriterMetadata, columnIndex, timestampIndex, isKeyColumnsOnly)) {
                if (columnIndex == timestampIndex) {
                    timestampColumnChunkIndex = decodeColCount;
                }
                parquetColumns.add(parquetIdx);
                // When the source parquet type differs from the target, request a decode
                // type that Rust can actually produce. Java batch-converts afterward.
                parquetColumns.add(ParquetColumnTypeConverter.chooseDecodeType(decoder, parquetIdx, columnType));
                activeToDecodeIdx.setQuick(activeColCount, decodeColCount);
                decodeColCount++;
            } else {
                activeToDecodeIdx.setQuick(activeColCount, -1);
            }
            activeColIndices.setQuick(activeColCount, columnIndex);
            activeColCount++;
        }
        ctx.setMergeActiveColCount(activeColCount);

        mergeRowGroupDecode(tableWriter, decoder, rowGroupBuffers, parquetColumns, rowGroupIndex, rowGroupIndexHi, rowGroupSize);
        tableWriter.addParquetMergeTimestampDecodes(rowGroupIndexHi - rowGroupIndex + 1);

        assert timestampColumnChunkIndex > -1;
        final long timestampDataPtr = rowGroupBuffers.getChunkDataPtr(timestampColumnChunkIndex);
        assert timestampDataPtr != 0;
        ctx.setMergeFirstStage(timestampDataPtr, decodeColCount);
        final long mergeBatchRowCount = mergeRangeHi - mergeRangeLo + 1;
        final long mergeRowCount = mergeBatchRowCount + rowGroupSize;

        // Re-zero per-row-group buffers. The getters already zero them for the
        // first call, but a merge runs once per MERGE action, so subsequent calls
        // need stale values from the previous row group cleared.
        nullBufs.fill(0, activeColCount * 4, 0);
        srcPtrs.fill(0, activeColCount * 2, 0);

        // Phase 1a: prepare the per-column SOURCE pointers in srcPtrs (data at slot bi2, aux at
        // bi2+1). prepareSourceColumn batch-converts a fixed<->var/symbol crossing into
        // the target representation (buffers tracked in nullBufs for freeing), fills a null
        // source buffer for a column-top / missing column, or passes a target-typed decode
        // through. This MUST run before the dedup compare below: the native dedup comparer
        // reads these source pointers directly, and if it saw the raw cross-typed decode buffer
        // it would misread it -- a fixed->var key has a dangling/empty aux vector (SIGSEGV), and
        // a var/symbol->fixed key would read VARCHAR_SLICE bytes as fixed values (silent wrong
        // dedup). The destination sizing (Phase 1b) and merge copy (Phase 2) reuse the same
        // prepared pointers, so each crossing conversion runs exactly once. In SKIP mode the
        // second stage prepares the columns that this stage leaves out.
        final LongList convertedPtrs = ctx.getConvertedPtrs(columnCount);
        for (int ai = 0; ai < activeColCount; ai++) {
            int columnIndex = activeColIndices.getQuick(ai);
            if (isRowGroupMergeFirstStageColumn(tableWriterMetadata, columnIndex, timestampIndex, isKeyColumnsOnly)) {
                mergeRowGroupPrepareSource(
                        decoder,
                        rowGroupBuffers,
                        tableToParquetIdx,
                        tableWriterMetadata,
                        columnIndex,
                        activeToDecodeIdx.getQuick(ai),
                        ai,
                        rowGroupSize,
                        nullBufs,
                        convertedPtrs,
                        srcPtrs,
                        ctx
                );
            }
        }

        if (replaceLo <= replaceHi) {
            final long replaceRows = createReplaceMergeIndex(
                    timestampDataPtr,
                    rowGroupSize,
                    sortedTimestampsAddr,
                    mergeRangeLo,
                    mergeRangeHi,
                    replaceLo,
                    replaceHi,
                    ctx.reallocMergeIndex(mergeRowCount)
            );
            // A merge that empties its row group is a DROP. Guard it even with -da:
            // reading entry 0 of a 0-byte realloc would crash the JVM.
            if (replaceRows == 0) {
                throw CairoException.critical(0)
                        .put("replace merge produced no rows [table=").put(tableWriter.getTableToken())
                        .put(", partition=").ts(tableWriterMetadata.getTimestampType(), partitionTimestamp)
                        .put(", rowGroup=").put(rowGroupIndex)
                        .put(']');
            }
            ctx.reallocMergeIndex(replaceRows);
            return mergeRowCount - replaceRows;
        }

        if (!tableWriter.isCommitDedupMode()) {
            Vect.mergeTwoLongIndexesAsc(
                    timestampDataPtr,
                    0,
                    rowGroupSize,
                    sortedTimestampsAddr + mergeRangeLo * TIMESTAMP_MERGE_ENTRY_BYTES,
                    mergeBatchRowCount,
                    ctx.reallocMergeIndex(mergeRowCount)
            );
            return 0;
        }

        final DedupColumnCommitAddresses dedupCommitAddresses = tableWriter.getDedupCommitAddresses();
        final long timestampMergeIndexAddr = ctx.reallocMergeIndex(mergeRowCount);
        final long dedupRows;
        // The dedup version that the row groups the merge writes claim. The merge keeps the stored row order and
        // adds the new keys of a timestamp after its rows, so its rows are in key order only where the stored rows
        // are, unless the pass below puts them in key order.
        long mergeDedupSortVersion = getStoredOrderDedupSortVersion(tableWriter, decoder.metadata(), rowGroupIndex, rowGroupIndexHi);
        if (dedupCommitAddresses == null || dedupCommitAddresses.getColumnCount() == 0) {
            dedupRows = Vect.mergeDedupTimestampWithLongIndexAsc(
                    timestampDataPtr,
                    0,
                    rowGroupSize - 1,
                    sortedTimestampsAddr,
                    mergeRangeLo,
                    mergeRangeHi,
                    timestampMergeIndexAddr,
                    isSkipMode
            );
        } else {
            int dedupColumnIndex = 0;
            dedupCommitAddresses.clear(dedupColSinkAddr);
            for (int ai = 0; ai < activeColCount; ai++) {
                int columnIndex = activeColIndices.getQuick(ai);
                int columnType = tableWriterMetadata.getColumnType(columnIndex);
                int decodeIdx = activeToDecodeIdx.getQuick(ai);
                int bi2 = ai * 2;
                assert columnIndex >= 0;
                assert columnType >= 0;
                if (tableWriterMetadata.isDedupKey(columnIndex) && columnIndex != timestampIndex) {
                    final int columnSize = !ColumnType.isVarSize(columnType) ? ColumnType.sizeOf(columnType) : -1;
                    final long columnTop = parquetDedupColumnTop(rowGroupBuffers, columnType, decodeIdx, rowGroupSize);
                    long addr = DedupColumnCommitAddresses.setColValues(
                            dedupColSinkAddr,
                            dedupColumnIndex++,
                            columnType,
                            columnSize,
                            columnTop
                    );
                    if (columnSize > 0) {
                        if (decodeIdx >= 0) {
                            // Use the Phase-1a prepared source pointer: for a
                            // var/symbol->fixed crossing this is the converted fixed
                            // buffer, not the raw VARCHAR_SLICE decode the comparer
                            // would otherwise misread as fixed values.
                            DedupColumnCommitAddresses.setColAddressValues(addr, srcPtrs.getQuick(bi2));
                        } else {
                            // Column missing from parquet (ADD COLUMN after partition
                            // was created).  columnTop == rowGroupSize, so the native
                            // dedup code treats all parquet values as NULL and will
                            // not dereference the data pointer.
                            assert columnTop == rowGroupSize : "missing column must have columnTop == rowGroupSize";
                            DedupColumnCommitAddresses.setColAddressValues(addr, 0);
                        }
                        final long oooColAddress = oooColumns.get(getPrimaryColumnIndex(columnIndex)).addressOf(0);
                        DedupColumnCommitAddresses.setO3DataAddressValues(addr, oooColAddress);
                    } else {
                        if (decodeIdx >= 0) {
                            // Use the Phase-1a prepared source pointers: for a
                            // fixed->var crossing these are the converted aux/data
                            // buffers (the raw decode has a dangling/empty aux). The
                            // var data length is the exact extent from the aux
                            // vector's last entry (same computation as Phase 1b).
                            final long srcAuxPtr = srcPtrs.getQuick(bi2 + 1);
                            final long srcDataPtr = srcPtrs.getQuick(bi2);
                            final long srcVarDataLen = ColumnType.getDriver(columnType)
                                    .getDataVectorSizeAt(srcAuxPtr, rowGroupSize - 1);
                            DedupColumnCommitAddresses.setColAddressValues(
                                    addr,
                                    srcAuxPtr,
                                    srcDataPtr,
                                    srcVarDataLen
                            );
                        } else {
                            assert columnTop == rowGroupSize : "missing column must have columnTop == rowGroupSize";
                            DedupColumnCommitAddresses.setColAddressValues(addr, 0, 0, 0);
                        }
                        MemoryCR oooVarCol = oooColumns.get(getPrimaryColumnIndex(columnIndex));
                        final long oooVarColAddress = oooVarCol.addressOf(0);
                        final long oooVarColSize = oooVarCol.addressHi() - oooVarColAddress;
                        final long oooAuxColAddress = oooColumns.get(getSecondaryColumnIndex(columnIndex)).addressOf(0);
                        DedupColumnCommitAddresses.setO3DataAddressValues(addr, oooAuxColAddress, oooVarColAddress, oooVarColSize);
                    }
                }
            }

            final boolean isSrcKeyOrdered = mergeDedupSortVersion != ParquetMetaFileReader.DEDUP_SORT_VERSION_UNSET;
            if (isSrcKeyOrdered) {
                O3ParquetCounters.onDedupKeyOrderedMerge();
            }
            dedupRows = Vect.mergeDedupTimestampWithLongIndexIntKeys(
                    timestampDataPtr,
                    0,
                    rowGroupSize - 1,
                    sortedTimestampsAddr,
                    mergeRangeLo,
                    mergeRangeHi,
                    timestampMergeIndexAddr,
                    dedupCommitAddresses.getColumnCount(),
                    DedupColumnCommitAddresses.getAddress(dedupColSinkAddr),
                    isSkipMode,
                    isSrcKeyOrdered
            );
            if (!isSrcKeyOrdered
                    && tableWriter.getCommitDedupSortVersion() != PartitionGeometryFile.DEDUP_SORT_VERSION_UNSET) {
                // When the stored row group is already in key order, the merge above built the index in key
                // order directly (and preserves stored row positions whenever all O3 rows up to partition max
                // match existing keys, so the UPSERT identity check works without deferring a sort). Otherwise
                // put the rows of each timestamp in key order, or defer it to sortPendingMergeKeys() once
                // isUpsertIdenticalUpToPartitionMax() finishes.
                if (isKeyColumnsOnly && !isSkipMode) {
                    ctx.setMergeKeySortPending(true);
                } else {
                    O3ParquetCounters.onDedupKeySort();
                    Vect.dedupMergeIndexSortKeys(
                            timestampMergeIndexAddr,
                            dedupRows,
                            dedupCommitAddresses.getColumnCount(),
                            DedupColumnCommitAddresses.getAddress(dedupColSinkAddr),
                            true
                    );
                    // Every row of the merge is in key order now, whatever order the stored rows had: the row groups
                    // claim the commit's version when parquet keeps that order.
                    mergeDedupSortVersion = getParquetDedupSortVersion(tableWriter);
                }
            }
        }

        ctx.reallocMergeIndex(dedupRows);
        ctx.setMergeDedupSortVersion(mergeDedupSortVersion);
        return mergeRowCount - dedupRows;
    }

    // The second-stage decode of a row group merge whose first stage prepared the designated timestamp and the
    // dedup key columns only, see mergeRowGroupPrepare(): decodes and prepares the other columns. The shared
    // buffers are free to use: the rewrite copies of row groups that use them, if any, ran before this stage.
    private static void mergeRowGroupPrepareOtherColumns(
            DirectIntList parquetColumns,
            TableWriter tableWriter,
            ParquetPartitionDecoder decoder,
            int rowGroupSize,
            int rowGroupIndex,
            int rowGroupIndexHi,
            int timestampIndex,
            TableRecordMetadata tableWriterMetadata,
            IntList tableToParquetIdx,
            LongList nullBufs,
            LongList srcPtrs,
            O3ParquetMergeContext ctx
    ) {
        final int activeColCount = ctx.getMergeActiveColCount();
        final IntList activeColIndices = ctx.getMergeActiveColIndices();
        final IntList activeToDecodeIdx = ctx.getMergeActiveToDecodeIdx();
        final RowGroupBuffers rowGroupBuffers = ctx.getRowGroupBuffers();
        parquetColumns.clear();
        int decodeColCount = 0;
        for (int ai = 0; ai < activeColCount; ai++) {
            final int columnIndex = activeColIndices.getQuick(ai);
            if (!isRowGroupMergeFirstStageColumn(tableWriterMetadata, columnIndex, timestampIndex, true)) {
                final int parquetIdx = tableToParquetIdx.getQuick(columnIndex);
                if (parquetIdx >= 0) {
                    parquetColumns.add(parquetIdx);
                    parquetColumns.add(ParquetColumnTypeConverter.chooseDecodeType(decoder, parquetIdx, tableWriterMetadata.getColumnType(columnIndex)));
                    activeToDecodeIdx.setQuick(ai, decodeColCount++);
                } else {
                    activeToDecodeIdx.setQuick(ai, -1);
                }
            }
        }
        if (decodeColCount > 0) {
            mergeRowGroupDecode(tableWriter, decoder, rowGroupBuffers, parquetColumns, rowGroupIndex, rowGroupIndexHi, rowGroupSize);
        }
        final LongList convertedPtrs = ctx.getConvertedPtrs(tableWriterMetadata.getColumnCount());
        for (int ai = 0; ai < activeColCount; ai++) {
            final int columnIndex = activeColIndices.getQuick(ai);
            if (!isRowGroupMergeFirstStageColumn(tableWriterMetadata, columnIndex, timestampIndex, true)) {
                mergeRowGroupPrepareSource(
                        decoder,
                        rowGroupBuffers,
                        tableToParquetIdx,
                        tableWriterMetadata,
                        columnIndex,
                        activeToDecodeIdx.getQuick(ai),
                        ai,
                        rowGroupSize,
                        nullBufs,
                        convertedPtrs,
                        srcPtrs,
                        ctx
                );
            }
        }
    }

    // Prepares an active column of a row group merge as a target-typed source, see Phase 1a in mergeRowGroupPrepare()
    private static void mergeRowGroupPrepareSource(
            ParquetPartitionDecoder decoder,
            RowGroupBuffers rowGroupBuffers,
            IntList tableToParquetIdx,
            TableRecordMetadata tableWriterMetadata,
            int columnIndex,
            int decodeIdx,
            int activeColumnIndex,
            int rowGroupSize,
            LongList nullBufs,
            LongList convertedPtrs,
            LongList srcPtrs,
            O3ParquetMergeContext ctx
    ) {
        final int slot = activeColumnIndex * 4;
        // A coalesced run decodes several row groups into one buffer. The decoder records the
        // column-top rows of each group at its own rows of the buffer, which the fixed-to-var
        // conversion of a source without a NULL sentinel reads as NULL.
        ParquetColumnTypeConverter.prepareSourceColumn(
                decoder,
                rowGroupBuffers,
                tableToParquetIdx,
                columnIndex,
                tableWriterMetadata.getColumnType(columnIndex),
                decodeIdx,
                rowGroupSize,
                ctx,
                nullBufs,
                convertedPtrs,
                slot
        );
        srcPtrs.setQuick(activeColumnIndex * 2, convertedPtrs.getQuick(slot));            // dataPtr
        srcPtrs.setQuick(activeColumnIndex * 2 + 1, convertedPtrs.getQuick(slot + 2));    // auxPtr
    }

    /**
     * The second stage of a row group merge, see {@link #mergeRowGroupPrepare}: when the first stage prepared
     * the keys only, decodes and prepares the columns that it left out, then copies the merged rows into
     * destination buffers and encodes them. The merged rows replace the row group, or the run of row groups, in
     * one or more row groups: the first replaces the row group, the others go after it.
     *
     * @param isKeyColumnsOnly whether the first stage prepared the designated timestamp and the dedup key
     *                         columns only
     * @return the number of row groups the merge wrote
     */
    private static int mergeRowGroupWrite(
            PartitionDescriptor chunkDescriptor,
            PartitionUpdater partitionUpdater,
            DirectIntList parquetColumns,
            ReadOnlyObjList<? extends MemoryCR> oooColumns,
            TableWriter tableWriter,
            ParquetPartitionDecoder decoder,
            int rowGroupSize,
            int rowGroupIndex,
            int rowGroupIndexHi,
            int timestampIndex,
            long mergeRangeLo,
            long mergeRangeHi,
            TableRecordMetadata tableWriterMetadata,
            int maxRowGroupSize,
            long rowGroupMaxBytes,
            int metadataPosition,
            long outputRowOffset,
            LongList mergeDstBufs,
            IntList tableToParquetIdx,
            LongList nullBufs,
            LongList srcPtrs,
            boolean isKeyColumnsOnly,
            O3ParquetMergeContext ctx
    ) {
        final int activeColCount = ctx.getMergeActiveColCount();
        final IntList activeColIndices = ctx.getMergeActiveColIndices();
        if (isKeyColumnsOnly) {
            mergeRowGroupPrepareOtherColumns(
                    parquetColumns,
                    tableWriter,
                    decoder,
                    rowGroupSize,
                    rowGroupIndex,
                    rowGroupIndexHi,
                    timestampIndex,
                    tableWriterMetadata,
                    tableToParquetIdx,
                    nullBufs,
                    srcPtrs,
                    ctx
            );
        }

        final long mergeRowCount = ctx.getMergeRowCount();
        final long timestampMergeIndexAddr = ctx.getMergeIndexAddr();
        assert timestampMergeIndexAddr != 0;
        final long mergeDedupSortVersion = ctx.getMergeDedupSortVersion();

        // Phase 1b (part 1): compute uncompressed byte estimate for rowGroupMaxBytes splitting and
        // size var-column data buffers in a single pass.
        long estimatedMergeBytes = 0;
        final long o3RowCount = mergeRangeHi >= mergeRangeLo ? mergeRangeHi - mergeRangeLo + 1 : 0;
        for (int ai = 0; ai < activeColCount; ai++) {
            int columnIndex = activeColIndices.getQuick(ai);
            int columnType = tableWriterMetadata.getColumnType(columnIndex);
            int bi4 = ai * 4;
            int bi2 = ai * 2;

            if (ColumnType.isVarSize(columnType)) {
                final ColumnTypeDriver ctd = ColumnType.getDriver(columnType);
                final long columnAuxPtr = srcPtrs.getQuick(bi2 + 1);
                final int columnOffset = getPrimaryColumnIndex(columnIndex);
                final long srcOooFixAddr = oooColumns.getQuick(columnOffset + 1).addressOf(0);

                // Data buffer: overestimate varies per merge, grow if needed.
                // a replace merge without O3 rows, a filter, has an empty O3 slice
                final long neededDataSize;
                if (mergeRowCount < rowGroupSize + o3RowCount) {
                    // DEDUP repeats an incoming row once per stored duplicate: only the index bounds the size
                    neededDataSize = ctd.dedupMergeVarColumnSize(timestampMergeIndexAddr, mergeRowCount, columnAuxPtr, srcOooFixAddr);
                } else {
                    final long o3DataSize = o3RowCount > 0 ? ctd.getDataVectorSize(srcOooFixAddr, mergeRangeLo, mergeRangeHi) : 0;
                    neededDataSize = o3DataSize + ctd.getDataVectorSizeAt(columnAuxPtr, rowGroupSize - 1);
                }
                if (neededDataSize > mergeDstBufs.getQuick(bi4 + 1)) {
                    if (mergeDstBufs.getQuick(bi4) != 0) {
                        Unsafe.free(mergeDstBufs.getQuick(bi4), mergeDstBufs.getQuick(bi4 + 1), MemoryTag.NATIVE_O3);
                        mergeDstBufs.setQuick(bi4, 0);
                        mergeDstBufs.setQuick(bi4 + 1, 0);
                    }
                    mergeDstBufs.setQuick(bi4, Unsafe.malloc(neededDataSize, MemoryTag.NATIVE_O3));
                    mergeDstBufs.setQuick(bi4 + 1, neededDataSize);
                }
                estimatedMergeBytes = addSaturated(
                        estimatedMergeBytes,
                        addSaturated(neededDataSize, ctd.auxRowsToBytes(mergeRowCount))
                );
            } else {
                final int typeSize = ColumnType.sizeOf(columnType);
                if (typeSize > 0) {
                    estimatedMergeBytes = addSaturated(estimatedMergeBytes, mergeRowCount * typeSize);
                }
            }
        }

        final int numChunks = Math.max(
                getMergeChunkCount(mergeRowCount, maxRowGroupSize),
                getByteChunkCount(mergeRowCount, estimatedMergeBytes, rowGroupMaxBytes)
        );
        final long maxChunkSize = (mergeRowCount + numChunks - 1) / numChunks;

        // Phase 1b (part 2): ensure aux and fixed-size destination buffers are large enough for maxChunkSize.
        for (int ai = 0; ai < activeColCount; ai++) {
            int columnIndex = activeColIndices.getQuick(ai);
            int columnType = tableWriterMetadata.getColumnType(columnIndex);
            int bi4 = ai * 4;

            if (ColumnType.isVarSize(columnType)) {
                final ColumnTypeDriver ctd = ColumnType.getDriver(columnType);
                // Aux buffer: bounded by maxChunkSize across all merges.
                long neededAuxSize = ctd.getAuxVectorSize(maxChunkSize);
                if (neededAuxSize > mergeDstBufs.getQuick(bi4 + 3)) {
                    if (mergeDstBufs.getQuick(bi4 + 2) != 0) {
                        Unsafe.free(mergeDstBufs.getQuick(bi4 + 2), mergeDstBufs.getQuick(bi4 + 3), MemoryTag.NATIVE_O3);
                        mergeDstBufs.setQuick(bi4 + 2, 0);
                        mergeDstBufs.setQuick(bi4 + 3, 0);
                    }
                    mergeDstBufs.setQuick(bi4 + 2, Unsafe.malloc(neededAuxSize, MemoryTag.NATIVE_O3));
                    mergeDstBufs.setQuick(bi4 + 3, neededAuxSize);
                }
            } else {
                // Fixed-size buffer: bounded by maxChunkSize across all merges.
                long neededFixSize = maxChunkSize * ColumnType.sizeOf(columnType);
                if (neededFixSize > mergeDstBufs.getQuick(bi4 + 1)) {
                    if (mergeDstBufs.getQuick(bi4) != 0) {
                        Unsafe.free(mergeDstBufs.getQuick(bi4), mergeDstBufs.getQuick(bi4 + 1), MemoryTag.NATIVE_O3);
                        mergeDstBufs.setQuick(bi4, 0);
                        mergeDstBufs.setQuick(bi4 + 1, 0);
                    }
                    mergeDstBufs.setQuick(bi4, Unsafe.malloc(neededFixSize, MemoryTag.NATIVE_O3));
                    mergeDstBufs.setQuick(bi4 + 1, neededFixSize);
                }
            }
        }

        // Phase 2: Process chunks, reusing destination buffers from mergeDstBufs.
        // Even distribution: first (mergeRowCount % numChunks) chunks get one extra row.
        final String tableName = tableWriter.getTableToken().getTableName();
        long baseChunkSize = mergeRowCount / numChunks;
        long extraRows = mergeRowCount % numChunks;
        long chunkLo = 0;
        for (int chunk = 0; chunk < numChunks; chunk++) {
            long chunkRowCount = baseChunkSize + (chunk < extraRows ? 1 : 0);
            long chunkMergeIndexAddr = timestampMergeIndexAddr + chunkLo * TIMESTAMP_MERGE_ENTRY_BYTES;

            chunkDescriptor.of(tableName, chunkRowCount, timestampIndex);

            for (int ai = 0; ai < activeColCount; ai++) {
                int columnIndex = activeColIndices.getQuick(ai);
                int columnType = tableWriterMetadata.getColumnType(columnIndex);
                assert columnIndex >= 0;
                assert columnType >= 0;
                final String columnName = tableWriterMetadata.getColumnName(columnIndex);
                final int columnId = tableWriterMetadata.getColumnMetadata(columnIndex).getOriginalWriterIndex();
                final int parquetEncodingConfig = tableWriterMetadata.getColumnMetadata(columnIndex).getParquetEncodingConfig();

                final boolean notTheTimestamp = columnIndex != timestampIndex;
                final int columnOffset = getPrimaryColumnIndex(columnIndex);
                int bi4 = ai * 4;
                int bi2 = ai * 2;

                if (ColumnType.isVarSize(columnType)) {
                    final long srcOooFixAddr = oooColumns.getQuick(columnOffset + 1).addressOf(0);
                    final long srcOooVarAddr = oooColumns.getQuick(columnOffset).addressOf(0);

                    long dstDataAddr = mergeDstBufs.getQuick(bi4);
                    long dstDataSize = mergeDstBufs.getQuick(bi4 + 1);
                    long dstAuxAddr = mergeDstBufs.getQuick(bi4 + 2);
                    long dstAuxSize = mergeDstBufs.getQuick(bi4 + 3);

                    // Note: dstDataSize/dstAuxSize are buffer capacities, not exact used sizes.
                    // The Rust encoder bounds all access by chunkRowCount, not by buffer size:
                    // aux is sliced to [0..chunkRowCount], data is read via offsets within that slice.

                    O3CopyJob.mergeCopy(
                            columnType,
                            chunkMergeIndexAddr,
                            chunkRowCount,
                            srcPtrs.getQuick(bi2 + 1), // columnAuxPtr
                            srcPtrs.getQuick(bi2),      // columnDataPtr
                            srcOooFixAddr,
                            srcOooVarAddr,
                            dstAuxAddr,
                            dstDataAddr,
                            0
                    );

                    chunkDescriptor.addColumn(
                            columnName,
                            columnType,
                            columnId,
                            0,
                            dstDataAddr,
                            dstDataSize,
                            dstAuxAddr,
                            dstAuxSize,
                            0,
                            0,
                            parquetEncodingConfig
                    );
                } else {
                    final long srcOooFixAddr = oooColumns.getQuick(columnOffset).addressOf(0);
                    long dstFixAddr = mergeDstBufs.getQuick(bi4);
                    long dstFixSize = mergeDstBufs.getQuick(bi4 + 1);

                    // Note: dstFixSize is the buffer capacity, not exact used size.
                    // The Rust encoder slices data to [0..chunkRowCount] elements, ignoring extra capacity.

                    O3CopyJob.mergeCopy(
                            notTheTimestamp ? columnType : ColumnType.setDesignatedTimestampBit(columnType, true),
                            chunkMergeIndexAddr,
                            chunkRowCount,
                            srcPtrs.getQuick(bi2), // columnDataPtr
                            0,
                            srcOooFixAddr,
                            0,
                            dstFixAddr,
                            0,
                            0
                    );

                    if (ColumnType.isSymbol(columnType)) {
                        final MapWriter symbolMapWriter = tableWriter.getSymbolMapWriter(columnIndex);
                        final MemoryR offsetsMem = symbolMapWriter.getSymbolOffsetsMemory();
                        final MemoryR valuesMem = symbolMapWriter.getSymbolValuesMemory();

                        final int symbolCount = symbolMapWriter.getSymbolCount();
                        final long offset = SymbolMapWriter.keyToOffset(symbolCount);
                        assert offset - SymbolMapWriter.HEADER_SIZE <= offsetsMem.size();
                        final long valuesMemSize = offsetsMem.getLong(offset);
                        assert valuesMemSize <= valuesMem.size();

                        // High bit = no-null hint for def level encoding, not schema Repetition.
                        int encodeColumnType = columnType;
                        if (!symbolMapWriter.getNullFlag()) {
                            encodeColumnType |= ParquetColumnTypeConverter.PARQUET_SYMBOL_NOT_NULL_HINT;
                        }
                        chunkDescriptor.addColumn(
                                columnName,
                                encodeColumnType,
                                columnId,
                                0,
                                dstFixAddr,
                                dstFixSize,
                                valuesMem.addressOf(0),
                                valuesMemSize,
                                // Skip header. Pass element count, not byte size.
                                offsetsMem.addressOf(SymbolMapWriter.HEADER_SIZE),
                                symbolCount,
                                parquetEncodingConfig
                        );
                    } else {
                        chunkDescriptor.addColumn(
                                columnName,
                                columnType,
                                columnId,
                                0,
                                dstFixAddr,
                                dstFixSize,
                                0,
                                0,
                                0,
                                0,
                                parquetEncodingConfig
                        );
                    }
                }
            }

            // each row group holds a run of the rows of the merge index, in its order
            if (chunk == 0) {
                partitionUpdater.updateRowGroup(rowGroupIndex, outputRowOffset, chunkDescriptor, mergeDedupSortVersion);
            } else {
                partitionUpdater.addRowGroup(metadataPosition + chunk, outputRowOffset + chunkLo, chunkDescriptor, mergeDedupSortVersion);
            }
            chunkLo += chunkRowCount;
        }
        return numChunks;
    }

    // Opens the output of an O3 merge into a parquet partition: a new partition directory, named by the
    // txn, with a fresh data.parquet and _pm for a rewrite, or the data.parquet and _pm of the partition
    // for an in-place update. The partition updater takes over the file descriptors.
    private static void openParquetOutput(
            Path path,
            Path pathToTable,
            int timestampType,
            int partitionBy,
            long partitionTimestamp,
            long srcNameTxn,
            long txn,
            long seqTxn,
            boolean isRewrite,
            long parquetFileSize,
            long parquetSize,
            long unusedBytes,
            long projectedUnusedBytes,
            boolean hasDrop,
            boolean hasSchemaChange,
            boolean hasStaleColumnTops,
            boolean forceFullReencode,
            int timestampIndex,
            long columnTopRowLimit,
            ParquetMetaFileReader parquetMetaReader,
            PartitionUpdater partitionUpdater,
            TableWriter tableWriter,
            O3ParquetMergeContext ctx
    ) {
        final CairoConfiguration cairoConfiguration = tableWriter.getConfiguration();
        final FilesFacade ff = tableWriter.getFilesFacade();
        if (isRewrite) {
            LOG.info().$("parquet o3 partition rewrite [table=").$(tableWriter.getTableToken())
                    .$(", partition=").$ts(ColumnType.getTimestampDriver(timestampType), partitionTimestamp)
                    .$(", fileSize=").$size(parquetSize)
                    .$(", unusedBytes=").$size(unusedBytes)
                    .$(", unusedPct=").$(parquetSize > 0 ? (100.0 * unusedBytes / parquetSize) : 0)
                    .$(", projectedUnusedBytes=").$size(projectedUnusedBytes)
                    .$(", projectedUnusedPct=").$(parquetSize > 0 ? (100.0 * projectedUnusedBytes / parquetSize) : 0)
                    .$(", hasSchemaChange=").$(hasSchemaChange)
                    .$(", hasDrop=").$(hasDrop)
                    .$(", hasStaleColumnTops=").$(hasStaleColumnTops)
                    .I$();
        }

        path.of(pathToTable);
        setPathForParquetPartition(path, timestampType, partitionBy, partitionTimestamp, srcNameTxn);
        final int partitionDirLen = path.size() - TableUtils.PARQUET_PARTITION_NAME.length() - 1;

        final int opts = cairoConfiguration.getWriterFileOpenOpts();
        // Two separate file descriptors are required: one for reading (metadata,
        // row group slicing) and one for writing (appending new row groups).
        // They must be distinct OS fds even when pointing to the same file,
        // because the reader and writer maintain independent cursor positions.
        // Rust closes both fds when the ParquetUpdater is dropped.
        int readerFdOs = -1, writerFdOs = -1, parquetMetaFdOs = -1;
        long readerFd = -1, writerFd = -1, parquetMetaFd = -1;
        final long writeFileSize;
        long updaterParquetMetaFileSize = 0;
        try {
            readerFd = TableUtils.openRONoCache(ff, path.$(), LOG);
            readerFdOs = Files.detach(readerFd);
            readerFd = -1;
            if (isRewrite) {
                // Rewrite mode: write to a new partition directory named by txn.
                // The old directory (srcNameTxn) is left intact and queued for removal on commit.
                Path newPath = Path.getThreadLocal2(pathToTable);
                setPathForNativePartition(newPath, timestampType, partitionBy, partitionTimestamp, txn);
                ff.mkdirs(newPath.slash(), cairoConfiguration.getMkDirMode());
                newPath.concat(PARQUET_PARTITION_NAME).$();
                writerFd = TableUtils.openRWFresh(ff, newPath.$(), LOG, opts);
                writerFdOs = Files.detach(writerFd);
                writerFd = -1;
                writeFileSize = 0;
                // Open _pm in the new directory.
                newPath.parent().concat(PARQUET_METADATA_FILE_NAME).$();
                parquetMetaFd = TableUtils.openRWFresh(ff, newPath.$(), LOG, opts);
                parquetMetaFdOs = Files.detach(parquetMetaFd);
                parquetMetaFd = -1;
            } else {
                writerFd = TableUtils.openRW(ff, path.$(), LOG, opts);
                writerFdOs = Files.detach(writerFd);
                writerFd = -1;
                writeFileSize = parquetSize;
                // Open existing _pm for update.
                path.trimTo(partitionDirLen).concat(PARQUET_METADATA_FILE_NAME).$();
                parquetMetaFd = TableUtils.openRW(ff, path.$(), LOG, opts);
                parquetMetaFdOs = Files.detach(parquetMetaFd);
                parquetMetaFd = -1;
                // Parse anchor = committed head (resolved from _txn), not
                // the raw header: a rolled-back update can leave the
                // header ahead of _txn, and parsing from there would
                // build on dead row groups. The append base, passed
                // separately below as parquetMetaReader.getFileSize(), is
                // the raw _pm header (offset 0) where the new bytes land.
                updaterParquetMetaFileSize = parquetMetaReader.getResolvedFileSize();
                // Restore path to parquet file.
                path.trimTo(partitionDirLen).concat(PARQUET_PARTITION_NAME).$();
            }
        } catch (Throwable e) {
            O3Utils.close(ff, readerFd);
            if (readerFdOs != -1) {
                Files.closeDetached(readerFdOs);
            }
            O3Utils.close(ff, writerFd);
            if (writerFdOs != -1) {
                Files.closeDetached(writerFdOs);
            }
            O3Utils.close(ff, parquetMetaFd);
            if (parquetMetaFdOs != -1) {
                Files.closeDetached(parquetMetaFdOs);
            }
            throw e;
        }

        // partitionUpdater.of() transfers fd ownership to Rust.
        // Rust closes all fds when destroy() is called (via close()).
        // The outer catch of processParquetPartition() calls partitionUpdater.close() on error.
        // For API completeness, the updater uses the same configuration as the initial partition encoder.
        partitionUpdater.of(
                path.$(),
                readerFdOs,
                parquetSize,
                writerFdOs,
                writeFileSize,
                timestampIndex,
                ParquetCompression.packCompressionCodecLevel(
                        cairoConfiguration.getPartitionEncoderParquetCompressionCodec(),
                        cairoConfiguration.getPartitionEncoderParquetCompressionLevel()
                ),
                cairoConfiguration.isPartitionEncoderParquetStatisticsEnabled(),
                cairoConfiguration.isPartitionEncoderParquetRawArrayEncoding(),
                normalizeParquetRowGroupSize(cairoConfiguration.getPartitionEncoderParquetRowGroupSize()),
                cairoConfiguration.getPartitionEncoderParquetDataPageSize(),
                cairoConfiguration.getPartitionEncoderParquetBloomFilterFpp(),
                cairoConfiguration.getPartitionEncoderParquetMinCompressionRatio(),
                parquetMetaFdOs,
                updaterParquetMetaFileSize, // parse anchor (committed head from _txn)
                parquetMetaReader.getFileSize(), // append base (_pm header at offset 0)
                parquetFileSize, // existing parquet data-file size (gates first-time vs incremental)
                seqTxn,
                cairoConfiguration.isPartitionEncoderParquetByteStreamSplitEnabled()
        );
        // a row group written with a dedup sort claim records the keys of its first and last rows
        TableUtils.collectDedupKeyIds(tableWriter.getMetadata(), ctx.getDedupKeyIds());
        partitionUpdater.setDedupKeyColumns(ctx.getDedupKeyIds());
        if (isRewrite) {
            // the row groups the rewrite copies keep the ASCII flags of their chunks
            partitionUpdater.setSourceParquetMeta(parquetMetaReader.getAddr(), parquetMetaReader.getResolvedFileSize());
        }
        if (!hasIndexedSymbolColumn(tableWriter.getMetadata())) {
            // The index row map only serves symbol indexes, and an older binary rejects a footer that
            // carries one: a table without an index keeps the identity map.
            partitionUpdater.dropIndexRowMap();
        }
        partitionUpdater.setColumnTopRowLimit(columnTopRowLimit);

        if (hasSchemaChange || forceFullReencode) {
            ParquetRowGroupMaterializer.setTargetSchema(
                    ctx,
                    partitionUpdater,
                    tableWriter.getMetadata(),
                    tableWriter.getSymbolTableProvider()
            );
        }
    }

    static boolean hasTouchingPieces(PartitionGeometry geometry, int partitionIndex) {
        final int pieceCount = geometry.getPieceCount(partitionIndex);
        long previousTsHi = geometry.getPieceTimestampHi(partitionIndex, 0);
        for (int p = 1; p < pieceCount; p++) {
            final long tsLo = geometry.getPieceTimestampLo(partitionIndex, p);
            if (tsLo == previousTsHi) {
                return true;
            }
            previousTsHi = geometry.getPieceTimestampHi(partitionIndex, p);
        }
        return false;
    }

    /**
     * Checks the dedup merge index of {@code mergeIndexRows} entries at {@code mergeIndexAddr}, which
     * {@link #getDedupRows} built over partition rows up to {@code mergeDataHi}, against the dedup key order, and
     * with {@code isSort} puts the rows of each timestamp in that order. The merge itself keeps the partition's row
     * order and adds the new keys of a timestamp after its rows.
     *
     * @return the number of timestamps whose rows were not in key order
     */
    private static long orderDedupMergeIndexKeys(
            long partitionTimestamp,
            long srcNameTxn,
            ColumnVersionReader srcColumnVersions,
            long mergeDataHi,
            ReadOnlyObjList<? extends MemoryCR> oooColumns,
            DedupColumnCommitAddresses dedupCommitAddresses,
            long dedupColSinkAddr,
            TableWriter tableWriter,
            Path tableRootPath,
            long mergeIndexAddr,
            long mergeIndexRows,
            boolean isSort
    ) {
        if (mergeIndexRows < 2 || dedupCommitAddresses == null || dedupCommitAddresses.getColumnCount() == 0) {
            // The designated timestamp is the only key: any order is the key order.
            return 0;
        }
        if (isSort) {
            tableWriter.addDedupKeyOrderSort();
        }
        final FilesFacade ff = tableWriter.getFilesFacade();
        final long disorderCount;
        try {
            mapDedupKeyColumns(
                    partitionTimestamp,
                    srcNameTxn,
                    srcColumnVersions,
                    mergeDataHi,
                    oooColumns,
                    dedupCommitAddresses,
                    dedupColSinkAddr,
                    tableWriter,
                    tableRootPath
            );
            disorderCount = Vect.dedupMergeIndexSortKeys(
                    mergeIndexAddr,
                    mergeIndexRows,
                    dedupCommitAddresses.getColumnCount(),
                    DedupColumnCommitAddresses.getAddress(dedupColSinkAddr),
                    isSort
            );
        } catch (Throwable th) {
            releaseDedupKeyColumnsQuietly(ff, dedupColSinkAddr, 0, dedupCommitAddresses.getColumnCount());
            throw th;
        }
        releaseDedupKeyColumns(ff, dedupColSinkAddr, dedupCommitAddresses.getColumnCount());
        return disorderCount;
    }

    /**
     * The column top the dedup comparer applies to a decoded parquet row group: the comparer treats rows below it as
     * NULL without reading them. Taken from the decoded data, never from {@code _cv}: QuestDB 9.3.4 - 10.0.1 merged
     * O3 rows into parquet partitions without resetting the {@code _cv} tops, which then hide real values, and a
     * partition-level top does not apply to a single row group anyway.
     * <ul>
     *     <li>A column the file does not carry is NULL throughout.</li>
     *     <li>A decoded column holds every row of the row group, with NULL sentinels where the file stores NULLs, or
     *     a NULL-filled source buffer for an all-NULL chunk, so no top applies.</li>
     *     <li>Materialized BOOLEAN, BYTE, SHORT and CHAR NULLs read as 0/false, matching the comparer's default.
     *     Coalesced row groups can have non-prefix NULLs: their summed null count must not hide materialized values.
     *     Only an all-NULL chunk with no data buffer needs a full-range top.</li>
     * </ul>
     */
    private static long parquetDedupColumnTop(
            RowGroupBuffers rowGroupBuffers,
            int columnType,
            int decodeIdx,
            int rowGroupSize
    ) {
        if (decodeIdx < 0) {
            return rowGroupSize;
        }
        if (!ColumnType.isNoNullSentinelFixedType(columnType)) {
            return 0;
        }
        if (rowGroupBuffers.getChunkDataPtr(decodeIdx) == 0) {
            // all-NULL chunk
            return rowGroupSize;
        }
        return 0;
    }

    /**
     * Populates a non-owning {@link PartitionDescriptor} with one entry per
     * column of an O3-only partition slice, suitable for handing to either
     * {@link io.questdb.griffin.engine.table.parquet.PartitionEncoder} (for
     * fresh-parquet writes) or
     * {@link io.questdb.griffin.engine.table.parquet.PartitionUpdater#addRowGroup}
     * (for appending a row group to an existing parquet file).
     * <p>
     * All pointers handed to the descriptor reference O3 source memory (or,
     * for a rebased aux, the context scratch arena) owned by the
     * {@code TableWriter} for the duration of the encode call:
     * <ul>
     *     <li>Var-size columns: the data buffer as primary and the aux as
     *     secondary. A 0-based source (copy+sort path) passes the full data
     *     buffer with its absolute aux offsets. An offset-mapped WAL segment
     *     ({@link MemoryOM}, in-order block apply) has a data window that does
     *     not start at offset 0, so its aux holds offsets that overshoot the
     *     window; that aux is rebased to window-relative offsets in the context
     *     scratch arena so {@code primary_data} is a valid 0-based base.</li>
     *     <li>Designated timestamp: the merge-index slice as primary with
     *     {@code PARQUET_TIMESTAMP_STRIDED_16} set on the column type, so
     *     the Rust encoder reads timestamps in place from the 16-byte
     *     (ts, rowId) entries.</li>
     *     <li>Fixed-size and symbol columns: a pointer into the sorted O3
     *     buffer offset by {@code o3Lo} (symbol dictionaries come from the
     *     table-wide {@link SymbolMapWriter}).</li>
     * </ul>
     * Callers are responsible for calling {@link PartitionDescriptor#of} and
     * issuing the encode/addRowGroup, and for any descriptor cleanup.
     */
    private static void populateO3DescriptorColumns(
            O3ParquetMergeContext ctx,
            PartitionDescriptor descriptor,
            TableRecordMetadata metadata,
            ReadOnlyObjList<? extends MemoryCR> oooColumns,
            TableWriter tableWriter,
            long o3Lo,
            long o3Hi,
            long mergeIndexAddr
    ) {
        final int timestampIndex = metadata.getTimestampIndex();
        final long rowCount = o3Hi - o3Lo + 1;
        final int columnCount = metadata.getColumnCount();

        // Size the rebase arena (see javadoc) once up front: the slots handed
        // out below must keep stable addresses across the loop, and a later
        // resize would move them.
        long rebaseArenaSize = 0;
        for (int columnIndex = 0; columnIndex < columnCount; columnIndex++) {
            final int columnType = metadata.getColumnType(columnIndex);
            if (columnType > 0 && ColumnType.isVarSize(columnType)
                    && oooColumns.getQuick(getPrimaryColumnIndex(columnIndex)) instanceof MemoryOM) {
                rebaseArenaSize += ColumnType.getDriver(columnType).getAuxVectorSize(rowCount);
            }
        }
        long rebaseArenaBase = 0;
        long rebaseArenaBump = 0;
        if (rebaseArenaSize > 0) {
            rebaseArenaBase = ctx.getRebaseAuxMem().resize(rebaseArenaSize);
        }

        for (int columnIndex = 0; columnIndex < columnCount; columnIndex++) {
            final int columnType = metadata.getColumnType(columnIndex);
            if (columnType < 0) {
                continue;
            }
            final String columnName = metadata.getColumnName(columnIndex);
            // Field_id written to parquet must be the original writer index so the
            // column-ID mapping (parquetColIdToIdx in processParquetPartition) keeps
            // matching columns across ALTER COLUMN TYPE conversion chains.
            final int columnId = metadata.getColumnMetadata(columnIndex).getOriginalWriterIndex();
            final int parquetEncodingConfig = metadata.getColumnMetadata(columnIndex).getParquetEncodingConfig();

            if (ColumnType.isVarSize(columnType)) {
                final MemoryCR oooDataMem = oooColumns.getQuick(getPrimaryColumnIndex(columnIndex));
                final MemoryCR oooAuxMem = oooColumns.getQuick(getSecondaryColumnIndex(columnIndex));
                final long srcOooAuxAddr = oooAuxMem.addressOf(0);
                final ColumnTypeDriver ctd = ColumnType.getDriver(columnType);
                // Encoder reads rowCount aux entries; the N+1 sentinel that
                // string-like types include in getAuxVectorSize is unused here.
                final long auxSliceSize = ctd.auxRowsToBytes(rowCount);
                // Tight upper bound on data accessed via aux entries in this
                // slice. Encoder asserts offset+size <= data.len().
                final long dataExtent = ctd.getDataVectorSizeAt(srcOooAuxAddr, o3Hi);

                final long dataAddr;
                final long dataSize;
                final long auxAddr;
                if (oooDataMem instanceof MemoryOM) {
                    // Windowed source: hand the encoder the data window and
                    // rebase the aux by shift = dataLo (dest = src - shift).
                    final long dataLo = ctd.getDataVectorOffset(srcOooAuxAddr, o3Lo);
                    final long windowSize = dataExtent - dataLo;
                    final long rebasedAuxSize = ctd.getAuxVectorSize(rowCount);
                    final long scratch = rebaseArenaBase + rebaseArenaBump;
                    ctd.shiftCopyAuxVector(dataLo, srcOooAuxAddr, o3Lo, o3Hi, scratch, rebasedAuxSize);
                    rebaseArenaBump += rebasedAuxSize;
                    auxAddr = scratch;
                    // addressOf(dataLo) on an empty window extrapolates to a
                    // bogus pointer; pass null when there is nothing to read.
                    dataAddr = windowSize > 0 ? oooDataMem.addressOf(dataLo) : 0;
                    dataSize = windowSize;
                } else {
                    // 0-based source (copy+sort path): addressOf(0) is the real
                    // base and aux offsets are already correct.
                    auxAddr = srcOooAuxAddr + ctd.getAuxVectorOffset(o3Lo);
                    dataAddr = oooDataMem.addressOf(0);
                    dataSize = dataExtent;
                }

                descriptor.addColumn(
                        columnName,
                        columnType,
                        columnId,
                        0,
                        dataAddr,
                        dataSize,
                        auxAddr,
                        auxSliceSize,
                        0,
                        0,
                        parquetEncodingConfig
                );
                continue;
            }

            final long elemSize = ColumnType.sizeOf(columnType);
            final long dstFixSize = rowCount * elemSize;

            if (columnIndex == timestampIndex) {
                // The O3 buffer for the timestamp column is unsorted
                // (cthO3SortColumn skips it). Sorted timestamps live as
                // 16-byte (ts, rowId) entries in mergeIndexAddr; the Rust
                // encoder reads them in place when PARQUET_TIMESTAMP_STRIDED_16
                // is set. All three timestamp encodings (Plain,
                // DeltaBinaryPacked, RleDictionary) support the strided
                // layout, so no encoding-aware fallback is needed.
                descriptor.addColumn(
                        columnName,
                        ColumnType.setDesignatedTimestampBit(columnType, true)
                                | PARQUET_TIMESTAMP_STRIDED_16,
                        columnId,
                        0,
                        mergeIndexAddr,
                        rowCount * TableWriter.TIMESTAMP_MERGE_ENTRY_BYTES,
                        0,
                        0,
                        0,
                        0,
                        parquetEncodingConfig
                );
                continue;
            }

            final MemoryCR oooMem1 = oooColumns.getQuick(getPrimaryColumnIndex(columnIndex));
            final long srcFixSliceAddr = oooMem1.addressOf(0) + o3Lo * elemSize;

            if (ColumnType.isSymbol(columnType)) {
                // Symbol columns: int keys in the sorted O3 slice; symbol
                // dictionary (offsets + values) comes from the table-wide
                // SymbolMapWriter (WAL apply has already applied this
                // transaction's SymbolMapDiff).
                final MapWriter symbolMapWriter = tableWriter.getSymbolMapWriter(columnIndex);
                final MemoryR offsetsMem = symbolMapWriter.getSymbolOffsetsMemory();
                final MemoryR valuesMem = symbolMapWriter.getSymbolValuesMemory();
                final int symbolCount = symbolMapWriter.getSymbolCount();
                final long offset = SymbolMapWriter.keyToOffset(symbolCount);
                assert offset - SymbolMapWriter.HEADER_SIZE <= offsetsMem.size();
                final long valuesMemSize = offsetsMem.getLong(offset);
                assert valuesMemSize <= valuesMem.size();

                int encodeColumnType = columnType;
                if (!symbolMapWriter.getNullFlag()) {
                    encodeColumnType |= ParquetColumnTypeConverter.PARQUET_SYMBOL_NOT_NULL_HINT;
                }
                descriptor.addColumn(
                        columnName,
                        encodeColumnType,
                        columnId,
                        0,
                        srcFixSliceAddr,
                        dstFixSize,
                        valuesMem.addressOf(0),
                        valuesMemSize,
                        // Skip 8-byte header. Pass element count, not byte size.
                        offsetsMem.addressOf(SymbolMapWriter.HEADER_SIZE),
                        symbolCount,
                        parquetEncodingConfig
                );
            } else {
                descriptor.addColumn(
                        columnName,
                        columnType,
                        columnId,
                        0,
                        srcFixSliceAddr,
                        dstFixSize,
                        0,
                        0,
                        0,
                        0,
                        parquetEncodingConfig
                );
            }
        }
    }

    private static void publishOpenColumnTaskContended(
            long cursor,
            int openColumnMode,
            Path pathToTable,
            CharSequence columnName,
            AtomicInteger columnCounter,
            AtomicInteger partCounter,
            int columnType,
            long timestampMergeIndexAddr,
            long timestampMergeIndexSize,
            long srcOooFixAddr,
            long srcOooVarAddr,
            long srcOooLo,
            long srcOooHi,
            long srcOooMax,
            long oooTimestampMin,
            long partitionTimestamp,
            long oldPartitionTimestamp,
            long srcDataTop,
            long srcDataMax,
            long srcNameTxn,
            long txn,
            int prefixType,
            long prefixLo,
            long prefixHi,
            int mergeType,
            long mergeDataLo,
            long mergeDataHi,
            long mergeOOOLo,
            long mergeOOOHi,
            int suffixType,
            long suffixLo,
            long suffixHi,
            long srcTimestampFd,
            long srcTimestampAddr,
            long srcTimestampSize,
            int indexBlockCapacity,
            long activeFixFd,
            long activeVarFd,
            long srcDataNewPartitionSize,
            long srcDataOldPartitionSize,
            long o3SplitPartitionSize,
            TableWriter tableWriter,
            IndexWriter indexWriter,
            long partitionUpdateSinkAddr,
            int columnIndex,
            long columnNameTxn
    ) {
        while (cursor == -2) {
            Os.pause();
            cursor = tableWriter.getO3OpenColumnPubSeq().next();
        }

        if (cursor > -1) {
            publishOpenColumnTaskHarmonized(
                    cursor,
                    openColumnMode,
                    pathToTable,
                    columnName,
                    columnCounter,
                    partCounter,
                    columnType,
                    timestampMergeIndexAddr,
                    timestampMergeIndexSize,
                    srcOooFixAddr,
                    srcOooVarAddr,
                    srcOooLo,
                    srcOooHi,
                    srcOooMax,
                    oooTimestampMin,
                    partitionTimestamp,
                    oldPartitionTimestamp,
                    srcDataTop,
                    srcDataMax,
                    srcNameTxn,
                    txn,
                    prefixType,
                    prefixLo,
                    prefixHi,
                    mergeType,
                    mergeDataLo,
                    mergeDataHi,
                    mergeOOOLo,
                    mergeOOOHi,
                    suffixType,
                    suffixLo,
                    suffixHi,
                    indexBlockCapacity,
                    srcTimestampFd,
                    srcTimestampAddr,
                    srcTimestampSize,
                    activeFixFd,
                    activeVarFd,
                    srcDataNewPartitionSize,
                    srcDataOldPartitionSize,
                    o3SplitPartitionSize,
                    tableWriter,
                    indexWriter,
                    partitionUpdateSinkAddr,
                    columnIndex,
                    columnNameTxn
            );
        } else {
            O3OpenColumnJob.openColumn(
                    openColumnMode,
                    pathToTable,
                    columnName,
                    columnCounter,
                    partCounter,
                    columnType,
                    timestampMergeIndexAddr,
                    timestampMergeIndexSize,
                    srcOooFixAddr,
                    srcOooVarAddr,
                    srcOooLo,
                    srcOooHi,
                    srcOooMax,
                    oooTimestampMin,
                    partitionTimestamp,
                    oldPartitionTimestamp,
                    srcDataTop,
                    srcDataMax,
                    srcNameTxn,
                    txn,
                    prefixType,
                    prefixLo,
                    prefixHi,
                    mergeType,
                    mergeOOOLo,
                    mergeOOOHi,
                    mergeDataLo,
                    mergeDataHi,
                    suffixType,
                    suffixLo,
                    suffixHi,
                    srcTimestampFd,
                    srcTimestampAddr,
                    srcTimestampSize,
                    indexBlockCapacity,
                    activeFixFd,
                    activeVarFd,
                    srcDataNewPartitionSize,
                    srcDataOldPartitionSize,
                    o3SplitPartitionSize,
                    tableWriter,
                    indexWriter,
                    partitionUpdateSinkAddr,
                    columnIndex,
                    columnNameTxn
            );
        }
    }

    private static void publishOpenColumnTaskHarmonized(
            long cursor,
            int openColumnMode,
            Path pathToTable,
            CharSequence columnName,
            AtomicInteger columnCounter,
            AtomicInteger partCounter,
            int columnType,
            long timestampMergeIndexAddr,
            long timestampMergeIndexSize,
            long srcOooFixAddr,
            long srcOooVarAddr,
            long srcOooLo,
            long srcOooHi,
            long srcOooMax,
            long oooTimestampMin,
            long partitionTimestamp,
            long oldPartitionTimestamp,
            long srcDataTop,
            long srcDataMax,
            long srcNameTxn,
            long txn,
            int prefixType,
            long prefixLo,
            long prefixHi,
            int mergeType,
            long mergeDataLo,
            long mergeDataHi,
            long mergeOOOLo,
            long mergeOOOHi,
            int suffixType,
            long suffixLo,
            long suffixHi,
            int indexBlockCapacity,
            long srcTimestampFd,
            long srcTimestampAddr,
            long srcTimestampSize,
            long activeFixFd,
            long activeVarFd,
            long srcDataNewPartitionSize,
            long srcDataOldPartitionSize,
            long o3SplitPartitionSize,
            TableWriter tableWriter,
            IndexWriter indexWriter,
            long partitionUpdateSinkAddr,
            int columnIndex,
            long columnNameTxn
    ) {
        final O3OpenColumnTask openColumnTask = tableWriter.getO3OpenColumnQueue().get(cursor);
        openColumnTask.of(
                openColumnMode,
                pathToTable,
                columnName,
                columnCounter,
                partCounter,
                columnType,
                timestampMergeIndexAddr,
                timestampMergeIndexSize,
                srcOooFixAddr,
                srcOooVarAddr,
                srcOooLo,
                srcOooHi,
                srcOooMax,
                oooTimestampMin,
                partitionTimestamp,
                oldPartitionTimestamp,
                srcDataTop,
                srcDataMax,
                srcNameTxn,
                txn,
                prefixType,
                prefixLo,
                prefixHi,
                mergeType,
                mergeDataLo,
                mergeDataHi,
                mergeOOOLo,
                mergeOOOHi,
                suffixType,
                suffixLo,
                suffixHi,
                srcTimestampFd,
                srcTimestampAddr,
                srcTimestampSize,
                indexBlockCapacity,
                activeFixFd,
                activeVarFd,
                srcDataNewPartitionSize,
                srcDataOldPartitionSize,
                o3SplitPartitionSize,
                tableWriter,
                indexWriter,
                partitionUpdateSinkAddr,
                columnIndex,
                columnNameTxn
        );
        tableWriter.getO3OpenColumnPubSeq().done(cursor);
    }

    private static void publishOpenColumnTasks(
            long txn,
            ObjList<MemoryMA> columns,
            ReadOnlyObjList<? extends MemoryCR> oooColumns,
            Path pathToTable,
            long srcOooLo,
            long srcOooHi,
            long srcOooMax,
            long oooTimestampMin,
            long partitionTimestamp,
            long oldPartitionTimestamp,
            int prefixType,
            long prefixLo,
            long prefixHi,
            int mergeType,
            long mergeDataLo,
            long mergeDataHi,
            long mergeOOOLo,
            long mergeOOOHi,
            int suffixType,
            long suffixLo,
            long suffixHi,
            long srcDataMax,
            long srcNameTxn,
            int openColumnMode,
            long srcTimestampFd,
            long srcTimestampAddr,
            long srcTimestampSize,
            int timestampIndex,
            TimestampDriver timestampDriver,
            long sortedTimestampsAddr,
            long srcDataNewPartitionSize,
            long srcDataOldPartitionSize,
            long o3SplitPartitionSize,
            TableWriter tableWriter,
            AtomicInteger columnCounter,
            O3Basket o3Basket,
            long partitionUpdateSinkAddr,
            long dedupColSinkAddr,
            boolean isTailPinned
    ) {
        // Number of rows to insert from the O3 segment into this partition.
        final long srcOooBatchRowSize = srcOooHi - srcOooLo + 1;

        long timestampMergeIndexAddr = 0;
        long timestampMergeIndexSize = 0;
        final TableRecordMetadata metadata = tableWriter.getMetadata();
        // The O3 rows of a dedup commit are in dedup key order within each timestamp. When the partition this
        // writes keeps that order for all its rows, the commit sets TxReader.PARTITION_DEDUP_SORTED_BIT on it.
        final boolean isDedupSortClaimable = tableWriter.getCommitDedupSortVersion() != PartitionGeometryFile.DEDUP_SORT_VERSION_UNSET;
        final boolean isSourceDedupSorted = isDedupSortClaimable && srcDataMax > 0 && tableWriter.isPartitionDedupSorted(oldPartitionTimestamp);
        // False when an append puts O3 rows after partition rows of the same timestamp and a bigger key.
        boolean isAppendKeyOrdered = true;
        try {
            if (mergeType == O3_BLOCK_MERGE) {
                long mergeRowCount = mergeOOOHi - mergeOOOLo + 1 + mergeDataHi - mergeDataLo + 1;
                long tempIndexSize = mergeRowCount * TIMESTAMP_MERGE_ENTRY_BYTES;
                assert tempIndexSize > 0; // avoid SIGSEGV

                if (tableWriter.isCommitPlainInsert()) {
                    timestampMergeIndexSize = tempIndexSize;

                    timestampMergeIndexAddr = createMergeIndex(
                            srcTimestampAddr,
                            sortedTimestampsAddr,
                            mergeDataLo,
                            mergeDataHi,
                            mergeOOOLo,
                            mergeOOOHi,
                            timestampMergeIndexSize
                    );
                } else if (tableWriter.isCommitDedupMode()) {
                    final long tempIndexAddr = Unsafe.malloc(tempIndexSize, MemoryTag.NATIVE_O3);
                    // The catch below frees the merge index, so it owns the buffer before anything can throw.
                    timestampMergeIndexAddr = tempIndexAddr;
                    timestampMergeIndexSize = tempIndexSize;
                    final DedupColumnCommitAddresses dedupCommitAddresses = tableWriter.getDedupCommitAddresses();
                    final Path tempTablePath = Path.getThreadLocal(tableWriter.getConfiguration().getDbRoot()).concat(tableWriter.getTableToken());

                    final long dedupRows = getDedupRows(
                            oldPartitionTimestamp,
                            srcNameTxn,
                            tableWriter.getColumnVersionWriter(),
                            srcTimestampAddr,
                            mergeDataLo,
                            mergeDataHi,
                            sortedTimestampsAddr,
                            mergeOOOLo,
                            mergeOOOHi,
                            oooColumns,
                            dedupCommitAddresses,
                            dedupColSinkAddr,
                            tableWriter,
                            tempTablePath,
                            tempIndexAddr,
                            isSourceDedupSorted
                    );
                    final long dedupIndexSize = dedupRows * TIMESTAMP_MERGE_ENTRY_BYTES;
                    // A failed realloc leaves the buffer as it was: update the size only once it succeeds.
                    timestampMergeIndexAddr = Unsafe.realloc(tempIndexAddr, tempIndexSize, dedupIndexSize, MemoryTag.NATIVE_O3);
                    timestampMergeIndexSize = dedupIndexSize;
                    final long duplicateCount = mergeRowCount - dedupRows;
                    boolean appendOnly = false;
                    if (duplicateCount > 0) {
                        tableWriter.addDedupRowsRemoved(duplicateCount);
                        if (duplicateCount == mergeOOOHi - mergeOOOLo + 1 && prefixType != O3_BLOCK_O3) {

                            // All the rows are duplicates, the commit does not add any new lines.
                            // In SKIP mode the duplicates are discarded, so the partition data stays
                            // as is by construction. In UPSERT mode the duplicates replace the existing
                            // rows: check non-key columns if they are exactly the same as the rows they replace.
                            if (tableWriter.isCommitDedupSkipMode() || tableWriter.checkDedupCommitIdenticalToPartition(
                                    oldPartitionTimestamp,
                                    srcNameTxn,
                                    srcDataOldPartitionSize,
                                    mergeDataLo,
                                    mergeDataHi,
                                    mergeOOOLo,
                                    mergeOOOHi,
                                    timestampMergeIndexAddr,
                                    dedupRows
                            )) {

                                if (suffixType != O3_BLOCK_O3) {
                                    LOG.info().$("deduplication resulted in noop [table=").$(tableWriter.getTableToken())
                                            .$(", partition=").$ts(timestampDriver, partitionTimestamp)
                                            .I$();

                                    timestampMergeIndexAddr = Unsafe.free(timestampMergeIndexAddr, timestampMergeIndexSize, MemoryTag.NATIVE_O3);

                                    removePhantomPartitionDir(pathToTable, tableWriter, partitionTimestamp, txn);

                                    // nothing to do, skip the partition
                                    updatePartition(
                                            tableWriter.getFilesFacade(),
                                            srcTimestampAddr,
                                            srcTimestampSize,
                                            srcTimestampFd,
                                            tableWriter,
                                            partitionUpdateSinkAddr,
                                            oldPartitionTimestamp,
                                            Long.MAX_VALUE,
                                            -1,
                                            srcDataOldPartitionSize,
                                            0
                                    );

                                    return;
                                } else {
                                    // suffixType == O3_BLOCK_O3
                                    // we don't need to do the merge, but we need to append the suffix
                                    appendOnly = true;
                                }


                            }
                        }
                    } else if (suffixType != O3_BLOCK_DATA) {
                        // No duplicates.
                        // Maybe it's append only, if the OOO data "touches" the partition data then we
                        // do not need to merge, append is good enough
                        long dataMergeMaxTimestamp = Unsafe.getLong(srcTimestampAddr + mergeDataHi * Long.BYTES);
                        appendOnly = oooTimestampMin >= dataMergeMaxTimestamp;
                    }

                    if (appendOnly && isTailPinned) {
                        appendOnly = false;
                    }

                    if (appendOnly) {
                        if (duplicateCount == 0 && isSourceDedupSorted) {
                            // The O3 rows may start at the partition's last timestamp. An append leaves them
                            // after its rows of that timestamp, which is in key order iff the key-ordered
                            // merge index placed every partition row before every O3 row (i.e. the last
                            // partition row sits at slot mergeDataHi - mergeDataLo).
                            final long lastSrcSlotOffset = (mergeDataHi - mergeDataLo) * TIMESTAMP_MERGE_ENTRY_BYTES + Long.BYTES;
                            isAppendKeyOrdered = Unsafe.getLong(timestampMergeIndexAddr + lastSrcSlotOffset) == (mergeDataHi | (1L << 63));
                        }
                        mergeType = O3_BLOCK_NONE;
                        mergeDataHi = -1;
                        mergeDataLo = 0;
                        mergeOOOHi = -1;
                        mergeOOOLo = 0;

                        if (duplicateCount > 0) {
                            // Append procs may ignore suffixLo when appending using srcOooLo instead.
                            // Adjust suffixLo to match the srcOooLo.
                            srcOooLo = suffixLo;
                        } else {
                            suffixType = O3_BLOCK_O3;
                            suffixLo = srcOooLo;
                            suffixHi = srcOooHi;
                        }

                        if (o3SplitPartitionSize > 0) {
                            LOG.info().$("dedup resulted in no merge, undo partition split [table=")
                                    .$(tableWriter.getTableToken())
                                    .$(", partition=").$ts(timestampDriver, oldPartitionTimestamp)
                                    .$(", split=").$ts(timestampDriver, partitionTimestamp)
                                    .I$();
                            partitionTimestamp = oldPartitionTimestamp;
                            srcDataNewPartitionSize += o3SplitPartitionSize;
                            o3SplitPartitionSize = 0;
                        }

                        // No merge anymore, free the merge index
                        timestampMergeIndexAddr = Unsafe.free(timestampMergeIndexAddr, timestampMergeIndexSize, MemoryTag.NATIVE_O3);

                        removePhantomPartitionDir(pathToTable, tableWriter, partitionTimestamp, txn);

                        prefixType = O3_BLOCK_DATA;
                        prefixLo = 0;
                        prefixHi = srcDataMax - 1;

                        if (openColumnMode == OPEN_LAST_PARTITION_FOR_MERGE) {
                            openColumnMode = OPEN_LAST_PARTITION_FOR_APPEND;
                        } else if (openColumnMode == OPEN_MID_PARTITION_FOR_MERGE) {
                            openColumnMode = OPEN_MID_PARTITION_FOR_APPEND;
                        } else {
                            assert false : "unexpected open column mode: " + openColumnMode;
                        }
                    }

                    // we could be de-duping a split partition
                    // in which case only its size will be affected
                    if (o3SplitPartitionSize > 0) {
                        o3SplitPartitionSize -= duplicateCount;
                    } else {
                        srcDataNewPartitionSize -= duplicateCount;
                    }
                    LOG.info()
                            .$("dedup row reduction [table=").$(tableWriter.getTableToken())
                            .$(", partition=").$ts(timestampDriver, partitionTimestamp)
                            .$(", duplicateCount=").$(duplicateCount)
                            .$(", srcDataNewPartitionSize=").$(srcDataNewPartitionSize)
                            .$(", srcDataOldPartitionSize=").$(srcDataOldPartitionSize)
                            .$(", o3SplitPartitionSize=").$(o3SplitPartitionSize)
                            .$(", mergeDataLo=").$(mergeDataLo)
                            .$(", mergeDataHi=").$(mergeDataHi)
                            .$(", mergeOOOLo=").$(mergeOOOLo)
                            .$(", mergeOOOHi=").$(mergeOOOHi)
                            .I$();
                } else if (tableWriter.isCommitReplaceMode()) {
                    // merge range is replaced by new data.
                    // Merge row count is the count of the new rows, compensated by 1 row that is start of the range
                    // and 1 row that is in the end of the range.
                    mergeType = O3_BLOCK_O3;
                } else {
                    throw new IllegalStateException("commit mode not supported");
                }
            }

            long dedupSortFlags = 0;
            if (isDedupSortClaimable) {
                if (openColumnMode == OPEN_NEW_PARTITION_FOR_APPEND) {
                    // The partition holds the O3 rows only.
                    dedupSortFlags = TableWriter.PARTITION_SINK_DEDUP_SORT_SET;
                } else if (isOpenColumnModeForAppend(openColumnMode)) {
                    if (isAppendKeyOrdered) {
                        dedupSortFlags = TableWriter.PARTITION_SINK_DEDUP_SORT_KEEP;
                    }
                } else {
                    // The partition, or with a split its tail, is written afresh: the merge block through the merge
                    // index, the data blocks around it as copies of the partition's rows. Only keep or claim the
                    // dedup key order when the source already has it or no copied data block remains; do not scan
                    // or widen the merge index to retroactively sort an unmarked partition.
                    final boolean isSplit = partitionTimestamp != oldPartitionTimestamp;
                    final boolean isKeyOrdered = isSourceDedupSorted
                            || (prefixType != O3_BLOCK_DATA && mergeType != O3_BLOCK_DATA && suffixType != O3_BLOCK_DATA);
                    if (isKeyOrdered) {
                        if (mergeType == O3_BLOCK_MERGE && !isSourceDedupSorted) {
                            final DedupColumnCommitAddresses dedupCommitAddresses = tableWriter.getDedupCommitAddresses();
                            final Path tempTablePath = Path.getThreadLocal(tableWriter.getConfiguration().getDbRoot()).concat(tableWriter.getTableToken());
                            orderDedupMergeIndexKeys(
                                    oldPartitionTimestamp,
                                    srcNameTxn,
                                    tableWriter.getColumnVersionWriter(),
                                    mergeDataHi,
                                    oooColumns,
                                    dedupCommitAddresses,
                                    dedupColSinkAddr,
                                    tableWriter,
                                    tempTablePath,
                                    timestampMergeIndexAddr,
                                    timestampMergeIndexSize / TIMESTAMP_MERGE_ENTRY_BYTES,
                                    true
                            );
                        }
                        dedupSortFlags = isSplit
                                ? TableWriter.PARTITION_SINK_DEDUP_SORT_KEEP | TableWriter.PARTITION_SINK_DEDUP_SORT_SPLIT_SET
                                : TableWriter.PARTITION_SINK_DEDUP_SORT_SET;
                    } else if (isSplit) {
                        // The rows that stay in the partition keep their order.
                        dedupSortFlags = TableWriter.PARTITION_SINK_DEDUP_SORT_KEEP;
                    }
                }
            }
            Unsafe.putLong(partitionUpdateSinkAddr + TableWriter.PARTITION_SINK_DEDUP_SORT_OFFSET, dedupSortFlags);

            if (openColumnMode == OPEN_MID_PARTITION_FOR_APPEND || openColumnMode == OPEN_LAST_PARTITION_FOR_APPEND) {
                tableWriter.notifyPartitionAppend(oldPartitionTimestamp, srcNameTxn, srcDataMax);
            }
        } catch (Throwable e) {
            tableWriter.o3BumpErrorCount(e);
            LOG.critical().$("open column error [table=").$(tableWriter.getTableToken())
                    .$(", partition=").$ts(timestampDriver, partitionTimestamp)
                    .$(", e=").$(e)
                    .I$();
            O3CopyJob.closeColumnIdleQuick(
                    timestampMergeIndexAddr,
                    timestampMergeIndexSize,
                    srcTimestampFd,
                    srcTimestampAddr,
                    srcTimestampSize,
                    tableWriter
            );
            throw e;
        }

        final boolean isAppend = isOpenColumnModeForAppend(openColumnMode);
        final long writtenRows = isAppend
                ? srcOooBatchRowSize
                : o3SplitPartitionSize == 0 ? srcDataNewPartitionSize : o3SplitPartitionSize;
        tableWriter.addPhysicallyWrittenRows(writtenRows);
        if (!isAppend) {
            // A classic O3 merge writes a fresh partition version, or with a split only the version's tail: what it
            // writes beyond the O3 rows is existing rows copied again. An append copies nothing and does not count
            // as touching the partition, same as in TableWriter's block budget.
            tableWriter.addO3CopyStats(false, srcDataMax, Math.max(0, writtenRows - srcOooBatchRowSize));
        }

        final int columnCount = metadata.getColumnCount();
        // Each live column the loop below publishes owns one count of the column counter: its open column
        // task counts it down, or its own error handler does when publishing it fails. Dropped columns own
        // none, so the counter and the published tally both cover live columns only.
        final int liveColumnCount = compressColumnCount(metadata);
        columnCounter.set(liveColumnCount);
        if (openColumnMode == OPEN_LAST_PARTITION_FOR_MERGE || openColumnMode == OPEN_MID_PARTITION_FOR_MERGE) {
            // Partition will be re-written. Jobs will set new column top values but by default they are 0
            Vect.memset(partitionUpdateSinkAddr + PARTITION_SINK_COL_TOP_OFFSET, (long) Long.BYTES * columnCount, 0);
        }

        int columnsPublished = 0;
        try {
            for (int i = 0; i < columnCount; i++) {
                final int columnType = metadata.getColumnType(i);
                if (columnType < 0) {
                    continue;
                }
                final int colOffset = getPrimaryColumnIndex(i);
                final boolean notTheTimestamp = i != timestampIndex;
                final MemoryCR oooMem1 = oooColumns.getQuick(colOffset);
                final MemoryCR oooMem2 = oooColumns.getQuick(colOffset + 1);
                final MemoryMA mem1 = columns.getQuick(colOffset);
                final MemoryMA mem2 = columns.getQuick(colOffset + 1);
                final long activeFixFd;
                final long activeVarFd;
                final long srcDataTop;
                final long srcOooFixAddr;
                final long srcOooVarAddr;
                if (!ColumnType.isVarSize(columnType)) {
                    activeFixFd = mem1.getFd();
                    activeVarFd = 0;
                    srcOooFixAddr = (i == timestampIndex) ? sortedTimestampsAddr : oooMem1.addressOf(0);
                    srcOooVarAddr = 0;
                } else {
                    activeFixFd = mem2.getFd();
                    activeVarFd = mem1.getFd();
                    srcOooFixAddr = oooMem2.addressOf(0);
                    srcOooVarAddr = oooMem1.addressOf(0);
                }

                final CharSequence columnName = metadata.getColumnName(i);
                final boolean isIndexed = metadata.isColumnIndexed(i);
                final int indexBlockCapacity = isIndexed ? metadata.getIndexValueBlockCapacity(i) : -1;
                final byte indexType = metadata.getColumnIndexType(i);
                if (openColumnMode == OPEN_LAST_PARTITION_FOR_APPEND || openColumnMode == OPEN_LAST_PARTITION_FOR_MERGE) {
                    srcDataTop = tableWriter.getColumnTop(i);
                } else {
                    srcDataTop = -1; // column open job will have to find out if top exists and its value
                }

                final IndexWriter indexWriter;
                if (isIndexed) {
                    indexWriter = o3Basket.nextIndexer(indexType);
                } else {
                    indexWriter = null;
                }

                final long columnNameTxn = tableWriter.getColumnNameTxn(oldPartitionTimestamp, i);
                final long cursor = tableWriter.getO3OpenColumnPubSeq().next();

                // From here on the column counts itself down, whether or not opening it succeeds.
                columnsPublished++;
                if (cursor > -1) {
                    publishOpenColumnTaskHarmonized(
                            cursor,
                            openColumnMode,
                            pathToTable,
                            columnName,
                            columnCounter,
                            o3Basket.nextPartCounter(),
                            notTheTimestamp ? columnType : ColumnType.setDesignatedTimestampBit(columnType, true),
                            timestampMergeIndexAddr,
                            timestampMergeIndexSize,
                            srcOooFixAddr,
                            srcOooVarAddr,
                            srcOooLo,
                            srcOooHi,
                            srcOooMax,
                            oooTimestampMin,
                            partitionTimestamp,
                            oldPartitionTimestamp,
                            srcDataTop,
                            srcDataMax,
                            srcNameTxn,
                            txn,
                            prefixType,
                            prefixLo,
                            prefixHi,
                            mergeType,
                            mergeDataLo,
                            mergeDataHi,
                            mergeOOOLo,
                            mergeOOOHi,
                            suffixType,
                            suffixLo,
                            suffixHi,
                            indexBlockCapacity,
                            srcTimestampFd,
                            srcTimestampAddr,
                            srcTimestampSize,
                            activeFixFd,
                            activeVarFd,
                            srcDataNewPartitionSize,
                            srcDataOldPartitionSize,
                            o3SplitPartitionSize,
                            tableWriter,
                            indexWriter,
                            partitionUpdateSinkAddr,
                            i,
                            columnNameTxn
                    );
                } else {
                    publishOpenColumnTaskContended(
                            cursor,
                            openColumnMode,
                            pathToTable,
                            columnName,
                            columnCounter,
                            o3Basket.nextPartCounter(),
                            notTheTimestamp ? columnType : ColumnType.setDesignatedTimestampBit(columnType, true),
                            timestampMergeIndexAddr,
                            timestampMergeIndexSize,
                            srcOooFixAddr,
                            srcOooVarAddr,
                            srcOooLo,
                            srcOooHi,
                            srcOooMax,
                            oooTimestampMin,
                            partitionTimestamp,
                            oldPartitionTimestamp,
                            srcDataTop,
                            srcDataMax,
                            srcNameTxn,
                            txn,
                            prefixType,
                            prefixLo,
                            prefixHi,
                            mergeType,
                            mergeDataLo,
                            mergeDataHi,
                            mergeOOOLo,
                            mergeOOOHi,
                            suffixType,
                            suffixLo,
                            suffixHi,
                            srcTimestampFd,
                            srcTimestampAddr,
                            srcTimestampSize,
                            indexBlockCapacity,
                            activeFixFd,
                            activeVarFd,
                            srcDataNewPartitionSize,
                            srcDataOldPartitionSize,
                            o3SplitPartitionSize,
                            tableWriter,
                            indexWriter,
                            partitionUpdateSinkAddr,
                            i,
                            columnNameTxn
                    );
                }
            }
        } catch (Throwable e) {
            // Record the error before the partition can complete: completing it releases the writer, which
            // then reads the error count.
            tableWriter.o3BumpErrorCount(e);
            LOG.critical().$("open column error [table=").$(tableWriter.getTableToken())
                    .$(", partition=").$ts(timestampDriver, partitionTimestamp)
                    .$(", e=").$(e)
                    .I$();
            O3CopyJob.closeUnpublishedColumns(
                    columnCounter,
                    liveColumnCount - columnsPublished,
                    timestampMergeIndexAddr,
                    timestampMergeIndexSize,
                    srcTimestampFd,
                    srcTimestampAddr,
                    srcTimestampSize,
                    tableWriter
            );
            throw e;
        }
        assert columnsPublished == liveColumnCount;
    }

    private static long readRowGroupTimestampBound(
            ParquetPartitionDecoder partitionDecoder,
            ParquetMetaFileReader meta,
            int rowGroupIndex,
            int timestampParquetIdx,
            boolean wantMax
    ) {
        final int statFlags = meta.getChunkStatFlags(rowGroupIndex, timestampParquetIdx);
        final boolean hasTimestampStats = (statFlags & 0x03) == 0x03 && (statFlags & 0x18) == 0x18;
        if (hasTimestampStats) {
            return wantMax
                    ? meta.getChunkMaxStat(rowGroupIndex, timestampParquetIdx)
                    : meta.getChunkMinStat(rowGroupIndex, timestampParquetIdx);
        }
        return wantMax
                ? partitionDecoder.rowGroupMaxTimestamp(rowGroupIndex, timestampParquetIdx)
                : partitionDecoder.rowGroupMinTimestamp(rowGroupIndex, timestampParquetIdx);
    }

    // Releases what getDedupRowsWithAdditionalKeys() acquired into the dedup sink, once the merge succeeded: per key
    // column, the mapping of its fixed-size data or aux vector with the fd behind it, and the mapping of a var-size
    // key's data vector with its fd. A failing release fails the commit, and the columns after it still release,
    // quietly, so that they cannot replace its error.
    private static void releaseDedupKeyColumns(FilesFacade ff, long dedupColSinkAddr, int columnCount) {
        int i = 0;
        try {
            for (; i < columnCount; i++) {
                try {
                    O3Utils.unmapAndClose(
                            ff,
                            DedupColumnCommitAddresses.getColReserved3(dedupColSinkAddr, i),
                            DedupColumnCommitAddresses.getColReserved1(dedupColSinkAddr, i),
                            DedupColumnCommitAddresses.getColReserved2(dedupColSinkAddr, i)
                    );
                } finally {
                    O3Utils.unmapAndClose(
                            ff,
                            DedupColumnCommitAddresses.getColReserved5(dedupColSinkAddr, i),
                            DedupColumnCommitAddresses.getColReserved4(dedupColSinkAddr, i),
                            DedupColumnCommitAddresses.getColVarDataLen(dedupColSinkAddr, i)
                    );
                }
            }
        } catch (Throwable th) {
            releaseDedupKeyColumnsQuietly(ff, dedupColSinkAddr, i + 1, columnCount);
            throw th;
        }
    }

    // The failed-commit counterpart of releaseDedupKeyColumns(), see O3Utils.closeQuietly().
    private static void releaseDedupKeyColumnsQuietly(FilesFacade ff, long dedupColSinkAddr, int columnLo, int columnHi) {
        for (int i = columnLo; i < columnHi; i++) {
            O3Utils.unmapAndCloseQuietly(
                    ff,
                    DedupColumnCommitAddresses.getColReserved3(dedupColSinkAddr, i),
                    DedupColumnCommitAddresses.getColReserved1(dedupColSinkAddr, i),
                    DedupColumnCommitAddresses.getColReserved2(dedupColSinkAddr, i)
            );
            O3Utils.unmapAndCloseQuietly(
                    ff,
                    DedupColumnCommitAddresses.getColReserved5(dedupColSinkAddr, i),
                    DedupColumnCommitAddresses.getColReserved4(dedupColSinkAddr, i),
                    DedupColumnCommitAddresses.getColVarDataLen(dedupColSinkAddr, i)
            );
        }
    }

    private static void removePhantomPartitionDir(
            Path pathToTable,
            TableWriter tableWriter,
            long partitionTimestamp,
            long txn
    ) {
        // Remove empty partition dir to not create a partition that is not used but can be counted
        // by partition purging logic as a valid version
        Path path = Path.getThreadLocal(pathToTable);
        setPathForNativePartition(path, tableWriter.getTimestampType(), tableWriter.getPartitionBy(), partitionTimestamp, txn);
        FilesFacade ff = tableWriter.getConfiguration().getFilesFacade();
        if (!ff.rmdir(path)) {
            // This is not critical, the read error will be transient
            LOG.error().$("could not remove phantom partition dir, it may cause transient missing file read errors [errno=").$(ff.errno()).$(", path=").$(path).I$();
        }
    }

    /**
     * Runs the pass that the first stage of the row group merge kept in the context left pending, see
     * {@link O3ParquetMergeContext#setMergeKeySortPending}: puts the rows of each timestamp of the merge index in
     * dedup key order, and the row groups that the merge writes claim the commit's version. The dedup key columns at
     * {@code dedupColSinkAddr} still describe that merge: it is the last one that a first stage prepared.
     */
    private static void sortPendingMergeKeys(TableWriter tableWriter, long dedupColSinkAddr, O3ParquetMergeContext ctx) {
        if (ctx.isMergeKeySortPending()) {
            O3ParquetCounters.onDedupKeySort();
            Vect.dedupMergeIndexSortKeys(
                    ctx.getMergeIndexAddr(),
                    ctx.getMergeRowCount(),
                    tableWriter.getDedupCommitAddresses().getColumnCount(),
                    DedupColumnCommitAddresses.getAddress(dedupColSinkAddr),
                    true
            );
            ctx.setMergeDedupSortVersion(getParquetDedupSortVersion(tableWriter));
            ctx.setMergeKeySortPending(false);
        }
    }

    private static void populateDecodedRowGroupColDesc(
            long colDescAddr,
            int tableColCount,
            RowGroupBuffers rowGroupBuffers,
            IntList decodeWriterIndices,
            IntList decodeTypes,
            long indexRowLo
    ) {
        // Reset all slots to all-NULL so missing columns and all-NULL chunks never
        // inherit stale pointers from an earlier row group.
        for (int c = 0; c < tableColCount; c++) {
            final long off = colDescAddr + (long) c * PartitionIndexStreamBuilder.COL_DESC_STRIDE_BYTES;
            Unsafe.putLong(off + PartitionIndexStreamBuilder.COL_DESC_OFFSET_DATA_ADDR, 0L);
            Unsafe.putLong(off + PartitionIndexStreamBuilder.COL_DESC_OFFSET_AUX_ADDR, 0L);
            Unsafe.putLong(off + PartitionIndexStreamBuilder.COL_DESC_OFFSET_DATA_SIZE, 0L);
            Unsafe.putLong(off + PartitionIndexStreamBuilder.COL_DESC_OFFSET_AUX_SIZE, 0L);
            Unsafe.putLong(off + PartitionIndexStreamBuilder.COL_DESC_OFFSET_COL_TOP, Long.MAX_VALUE);
        }
        for (int slot = 0, n = decodeWriterIndices.size(); slot < n; slot++) {
            final int wIdx = decodeWriterIndices.getQuick(slot);
            final int colType = decodeTypes.getQuick(slot);
            final long dataPtr = rowGroupBuffers.getChunkDataPtr(slot);
            final long dataSize = rowGroupBuffers.getChunkDataSize(slot);
            final long auxPtr = rowGroupBuffers.getChunkAuxPtr(slot);
            final long auxSize = rowGroupBuffers.getChunkAuxSize(slot);
            final boolean isVar = ColumnType.isVarSize(colType);
            // Inlined-only VARCHAR (and all-empty ARRAY) has dataPtr == 0 && auxPtr != 0;
            // check auxPtr/auxSize for var-size types so we do not misclassify it as all-NULL.
            final boolean isAllNull = isVar
                    ? (auxPtr == 0L || auxSize == 0L)
                    : (dataPtr == 0L || dataSize == 0L);
            if (!isAllNull) {
                final long off = colDescAddr + (long) wIdx * PartitionIndexStreamBuilder.COL_DESC_STRIDE_BYTES;
                Unsafe.putLong(off + PartitionIndexStreamBuilder.COL_DESC_OFFSET_DATA_ADDR, dataPtr);
                Unsafe.putLong(off + PartitionIndexStreamBuilder.COL_DESC_OFFSET_AUX_ADDR, isVar ? auxPtr : 0L);
                Unsafe.putLong(off + PartitionIndexStreamBuilder.COL_DESC_OFFSET_DATA_SIZE, dataSize);
                Unsafe.putLong(off + PartitionIndexStreamBuilder.COL_DESC_OFFSET_AUX_SIZE, isVar ? auxSize : 0L);
                Unsafe.putLong(off + PartitionIndexStreamBuilder.COL_DESC_OFFSET_COL_TOP, indexRowLo);
            }
        }
    }

    /**
     * Snapshots column data/aux pointers from an already-populated O3 {@link PartitionDescriptor}
     * into a reusable {@link DirectLongList} column descriptor for
     * {@link PartitionIndexStreamBuilder.Factory#buildSingleBatch}. Must be called before
     * {@link PartitionEncoder#encodeWithOptions} clears {@code descriptor}.
     */
    private static DirectLongList populateFreshO3IndexColDesc(
            O3ParquetMergeContext ctx,
            PartitionIndexStreamBuilder.Factory factory,
            PartitionDescriptor descriptor,
            TableRecordMetadata metadata,
            long mergeIndexAddr,
            long partitionRowCount
    ) {
        final int tableColCount = factory.getTableColCount();
        final DirectLongList colDesc = ctx.getIndexColDesc(tableColCount);
        final long colDescAddr = colDesc.getAddress();
        final long descPtr = descriptor.getColumnDataPtr();
        final int timestampIndex = metadata.getTimestampIndex();
        final int metaColCount = metadata.getColumnCount();

        int entryIdx = 0;
        for (int columnIndex = 0; columnIndex < metaColCount; columnIndex++) {
            final int columnType = metadata.getColumnType(columnIndex);
            if (columnType < 0) {
                continue;
            }
            final long descEntryBase = descPtr + (long) entryIdx * PartitionDescriptor.COLUMN_ENTRY_SIZE * Long.BYTES;
            entryIdx++;

            final int rawW = metadata.getWriterIndex(columnIndex);
            final int wIdx = rawW >= 0 ? rawW : columnIndex;
            if (!factory.isColumnReferenced(wIdx)) {
                continue;
            }

            final long colDescEntry = colDescAddr + (long) wIdx * PartitionIndexStreamBuilder.COL_DESC_STRIDE_BYTES;
            if (columnIndex == timestampIndex) {
                assert factory.isDesignatedTimestampCovered();
                // Designated timestamp lives as 16-byte (ts, rowId) entries in mergeIndexAddr;
                // materialize contiguous i64[partitionRowCount] so PostingIndexWriter preserves
                // linear-prediction delta encoding on the covered timestamp sidecar.
                final DirectLongList tsBuf = ctx.getIndexTimestampBuf(partitionRowCount);
                final long tsDstAddr = tsBuf.getAddress();
                for (long r = 0; r < partitionRowCount; r++) {
                    Unsafe.putLong(
                            tsDstAddr + (r << 3),
                            Unsafe.getLong(mergeIndexAddr + r * TableWriter.TIMESTAMP_MERGE_ENTRY_BYTES)
                    );
                }
                Unsafe.putLong(colDescEntry + PartitionIndexStreamBuilder.COL_DESC_OFFSET_DATA_ADDR, tsDstAddr);
                Unsafe.putLong(colDescEntry + PartitionIndexStreamBuilder.COL_DESC_OFFSET_AUX_ADDR, 0L);
                Unsafe.putLong(colDescEntry + PartitionIndexStreamBuilder.COL_DESC_OFFSET_DATA_SIZE, partitionRowCount * Long.BYTES);
                Unsafe.putLong(colDescEntry + PartitionIndexStreamBuilder.COL_DESC_OFFSET_AUX_SIZE, 0L);
                Unsafe.putLong(colDescEntry + PartitionIndexStreamBuilder.COL_DESC_OFFSET_COL_TOP, 0L);
            } else if (ColumnType.isVarSize(columnType)) {
                final long dataAddr = Unsafe.getLong(descEntryBase + PartitionDescriptor.COLUMN_ADDR_OFFSET * Long.BYTES);
                final long dataSize = Unsafe.getLong(descEntryBase + PartitionDescriptor.COLUMN_SIZE_OFFSET * Long.BYTES);
                final long auxAddr = Unsafe.getLong(descEntryBase + PartitionDescriptor.COLUMN_SECONDARY_ADDR_OFFSET * Long.BYTES);
                final long auxSize = Unsafe.getLong(descEntryBase + PartitionDescriptor.COLUMN_SECONDARY_SIZE_OFFSET * Long.BYTES);
                if (auxAddr != 0L && auxSize > 0L) {
                    Unsafe.putLong(colDescEntry + PartitionIndexStreamBuilder.COL_DESC_OFFSET_DATA_ADDR, dataAddr);
                    Unsafe.putLong(colDescEntry + PartitionIndexStreamBuilder.COL_DESC_OFFSET_AUX_ADDR, auxAddr);
                    Unsafe.putLong(colDescEntry + PartitionIndexStreamBuilder.COL_DESC_OFFSET_DATA_SIZE, dataSize);
                    Unsafe.putLong(colDescEntry + PartitionIndexStreamBuilder.COL_DESC_OFFSET_AUX_SIZE, auxSize);
                    Unsafe.putLong(colDescEntry + PartitionIndexStreamBuilder.COL_DESC_OFFSET_COL_TOP, 0L);
                }
            } else {
                // Fixed-width and SYMBOL columns: primary buffer holds contiguous native values;
                // descriptor's secondary slot may hold symbol dictionary values, so clear aux.
                final long dataAddr = Unsafe.getLong(descEntryBase + PartitionDescriptor.COLUMN_ADDR_OFFSET * Long.BYTES);
                final long dataSize = Unsafe.getLong(descEntryBase + PartitionDescriptor.COLUMN_SIZE_OFFSET * Long.BYTES);
                if (dataAddr != 0L && dataSize > 0L) {
                    Unsafe.putLong(colDescEntry + PartitionIndexStreamBuilder.COL_DESC_OFFSET_DATA_ADDR, dataAddr);
                    Unsafe.putLong(colDescEntry + PartitionIndexStreamBuilder.COL_DESC_OFFSET_AUX_ADDR, 0L);
                    Unsafe.putLong(colDescEntry + PartitionIndexStreamBuilder.COL_DESC_OFFSET_DATA_SIZE, dataSize);
                    Unsafe.putLong(colDescEntry + PartitionIndexStreamBuilder.COL_DESC_OFFSET_AUX_SIZE, 0L);
                    Unsafe.putLong(colDescEntry + PartitionIndexStreamBuilder.COL_DESC_OFFSET_COL_TOP, 0L);
                }
            }
        }
        assert entryIdx == descriptor.getColumnCount()
                : "descriptor column count mismatch [expected=" + descriptor.getColumnCount() + ", actual=" + entryIdx + ']';
        return colDesc;
    }

    /**
     * Rebuilds the partition's symbol indexes (BITMAP, POSTING*, and covering sidecars) from the
     * parquet file in ONE shared row-group decode pass at the index rows of the new file's index
     * row map. Rewrite mode writes them into the new partition directory under the committed column
     * name txns, except a name at or above {@code txn}, see {@link #isForeignParquetIndex}, which it
     * names {@code txn}; TableWriter.versionForeignParquetIndexes points _cv at those in the same
     * _txn. Update mode writes them beside the committed files, which pinned readers still use,
     * under column name txn {@code txn}; TableWriter.versionRebuiltParquetIndexes points _cv at them
     * in the same _txn.
     */
    private static void updateParquetIndexes(
            int partitionBy,
            long partitionTimestamp,
            TableWriter tableWriter,
            long srcNameTxn,
            long txn,
            long newPartitionSize,
            long newParquetSize,
            long newParquetMetaFileSize,
            Path pathToTable,
            Path path,
            FilesFacade ff,
            O3ParquetMergeContext ctx,
            ParquetPartitionDecoder partitionDecoder,
            TableRecordMetadata tableWriterMetadata,
            DirectIntList parquetColumns,
            RowGroupBuffers rowGroupBuffers,
            IntList rowGroupOrder,
            LongList rowGroupIndexRowLos,
            boolean isRewrite
    ) {
        final int metaColCount = tableWriterMetadata.getColumnCount();
        final IntList candidateWriterIndices = ctx.getIndexWriterIndices();
        int maxWriterIdx = -1;
        for (int i = 0; i < metaColCount; i++) {
            final int rawW = tableWriterMetadata.getWriterIndex(i);
            final int wIdx = rawW >= 0 ? rawW : i;
            if (wIdx > maxWriterIdx) {
                maxWriterIdx = wIdx;
            }
            if (isRebuiltParquetIndex(tableWriterMetadata, i)) {
                candidateWriterIndices.add(wIdx);
            }
        }
        if (candidateWriterIndices.size() == 0) {
            return;
        }

        // Compute exact post-commit columnNameTxn for EVERY live column (indexed AND covered).
        // Critical when a covered column is itself an indexed SYMBOL column whose _cv moves to
        // txn on in-place update or foreign rewrite.
        final int tableColCount = maxWriterIdx + 1;
        final long[] postCommitColNameTxns = new long[tableColCount];
        Arrays.fill(postCommitColNameTxns, TableUtils.COLUMN_NAME_TXN_NONE);
        for (int i = 0; i < metaColCount; i++) {
            if (tableWriterMetadata.getColumnType(i) <= 0) {
                continue;
            }
            final int rawW = tableWriterMetadata.getWriterIndex(i);
            final int wIdx = rawW >= 0 ? rawW : i;
            if (isRebuiltParquetIndex(tableWriterMetadata, i)) {
                // A committed name at or above txn sends the partition to a rewrite, which names the
                // index txn in the new directory. So in update mode committed names are below txn,
                // and the files named txn are new or left by an uncommitted attempt of this txn.
                final boolean isForeign = isForeignParquetIndex(
                        tableWriterMetadata,
                        tableWriter.columnVersionReader(),
                        partitionTimestamp,
                        i,
                        txn
                );
                assert isRewrite || !isForeign : "in-place update of an index named at or above the txn [columnIndex=" + i + ']';
                postCommitColNameTxns[wIdx] = isRewrite && !isForeign
                        ? tableWriter.getColumnNameTxn(partitionTimestamp, i)
                        : txn;
            } else {
                postCommitColNameTxns[wIdx] = tableWriter.getColumnNameTxn(partitionTimestamp, i);
            }
        }

        long parquetAddr = 0;
        long parquetMetaAddr = 0;
        try {
            // Map the _pm sidecar file from the same directory as the parquet file.
            final int parquetNameLen = path.size();
            final int partitionDirLen = parquetNameLen - TableUtils.PARQUET_PARTITION_NAME.length() - 1;
            path.trimTo(partitionDirLen).concat(TableUtils.PARQUET_METADATA_FILE_NAME).$();
            parquetMetaAddr = TableUtils.mapRO(ff, path.$(), LOG, newParquetMetaFileSize, MemoryTag.MMAP_PARQUET_METADATA_READER);

            path.trimTo(partitionDirLen).concat(TableUtils.PARQUET_PARTITION_NAME).$();
            parquetAddr = TableUtils.mapRO(ff, path.$(), LOG, newParquetSize, MemoryTag.MMAP_PARQUET_PARTITION_DECODER);
            partitionDecoder.of(
                    parquetMetaAddr,
                    newParquetMetaFileSize,
                    parquetAddr,
                    newParquetSize,
                    MemoryTag.NATIVE_PARQUET_PARTITION_DECODER
            );

            final ParquetMetaFileReader parquetMetadata = partitionDecoder.metadata();
            LOG.info()
                    .$("parquet o3 done [table=").$(tableWriter.getTableToken())
                    .$(", partition=").$(partitionTimestamp)
                    .$(", rowGroups=").$(parquetMetadata.getRowGroupCount())
                    .$(", fileSize=").$size(newParquetSize)
                    .I$();

            // Map parquet field_id (originalWriterIndex) -> parquet column position.
            final IntIntHashMap parquetColIdToIdx = ctx.getParquetColIdToIdx();
            for (int idx = 0, cnt = parquetMetadata.getColumnCount(); idx < cnt; idx++) {
                parquetColIdToIdx.put(parquetMetadata.getColumnId(idx), idx);
            }

            path.of(pathToTable);
            setPathForNativePartition(
                    path,
                    tableWriterMetadata.getTimestampType(),
                    partitionBy,
                    partitionTimestamp,
                    srcNameTxn
            );

            // Filter rebuilt indexed SYMBOL columns to those present in the parquet file.
            candidateWriterIndices.clear();
            for (int i = 0; i < metaColCount; i++) {
                if (!isRebuiltParquetIndex(tableWriterMetadata, i)) {
                    continue;
                }
                final int columnId = tableWriterMetadata.getColumnMetadata(i).getOriginalWriterIndex();
                final int parquetColIdx = parquetColIdToIdx.get(columnId);
                if (parquetColIdx < 0) {
                    if (!isRewrite) {
                        // A schema change forces rewrite mode; fail rather than let _cv
                        // publish a column name txn with no index files.
                        throw CairoException.critical(0)
                                .put("symbol column missing from parquet partition updated in place [path=").put(path)
                                .put(", columnIndex=").put(i)
                                .put(']');
                    }
                    LOG.error().$("could not find symbol column for indexing in parquet, skipping [path=").$(path)
                            .$(", columnIndex=").$(i)
                            .I$();
                    continue;
                }
                final int rawW = tableWriterMetadata.getWriterIndex(i);
                candidateWriterIndices.add(rawW >= 0 ? rawW : i);
            }
            if (candidateWriterIndices.size() == 0) {
                return;
            }

            // Tag chain entries with tableWriter.getTxn() + 1L BEFORE any add() call so an
            // intermediate spill or crash before txWriter.commit is droppable by recovery.
            // Build NOSYNC with pruneVersionsOnFinish=true (all files are brand-new unpublished
            // txn versions or live inside a new rewrite dir), then sync surviving files once below.
            final PartitionIndexStreamBuilder.Factory factory = PartitionIndexStreamBuilder.Factory.create(
                    tableWriter.getConfiguration(),
                    tableWriterMetadata,
                    postCommitColNameTxns,
                    null,
                    tableWriter.getTxn() + 1L,
                    CommitMode.NOSYNC,
                    true,
                    candidateWriterIndices
            );
            if (!factory.hasIndexedColumns()) {
                return;
            }

            // Collect union of needed Parquet columns ONCE: all indexed SYMBOL columns
            // plus all live (non-tombstoned) covered columns referenced by any covering index.
            parquetColumns.clear();
            final IntList decodeWriterIndices = ctx.getIndexDecodeWriterIndices();
            final IntList decodeTypes = ctx.getIndexDecodeTypes();
            for (int i = 0; i < metaColCount; i++) {
                final int colType = tableWriterMetadata.getColumnType(i);
                if (colType <= 0) {
                    continue;
                }
                final int rawW = tableWriterMetadata.getWriterIndex(i);
                final int wIdx = rawW >= 0 ? rawW : i;
                if (!factory.isColumnReferenced(wIdx)) {
                    continue;
                }
                final int columnId = tableWriterMetadata.getColumnMetadata(i).getOriginalWriterIndex();
                final int parquetColIdx = parquetColIdToIdx.get(columnId);
                if (parquetColIdx < 0) {
                    // Absent column in parquet stays all-NULL (colTop = Long.MAX_VALUE).
                    continue;
                }
                parquetColumns.add(parquetColIdx);
                parquetColumns.add(colType);
                decodeWriterIndices.add(wIdx);
                decodeTypes.add(colType);
            }

            final long indexRowCount = newPartitionSize > 0 ? parquetMetadata.getIndexRowCount() : 0L;
            if (indexRowCount == 0L) {
                factory.buildSingleBatch(path.$(), 0L, 0L, 0);
            } else {
                // Index values grow per key, so row groups go in index row order. Index rows
                // of replaced or dropped row groups stay without entries via per-batch colTop.
                parquetMetadata.collectRowGroupsInIndexRowOrder(rowGroupOrder, rowGroupIndexRowLos);
                final int rgCount = rowGroupOrder.size();
                if (rgCount == 0) {
                    factory.buildSingleBatch(path.$(), 0L, 0L, 0);
                } else {
                    final DirectLongList colDesc = ctx.getIndexColDesc(tableColCount);
                    final int firstRgIdx = rowGroupOrder.getQuick(0);
                    final long firstIndexRowLo = rowGroupIndexRowLos.getQuick(firstRgIdx);
                    final long firstRgSizeLong = parquetMetadata.getRowGroupSize(firstRgIdx);
                    assert firstRgSizeLong <= Integer.MAX_VALUE;
                    final boolean isSingleContiguousBatch = rgCount == 1
                            && firstIndexRowLo == 0L
                            && firstRgSizeLong == indexRowCount;
                    if (isSingleContiguousBatch) {
                        // Single-shot dense fast path: 1 shared decode, commitDense() (no sealTxn
                        // rotation), and direct rebuildSidecars() with zero raw .pc*.0 write amp.
                        final int rgSize = (int) firstRgSizeLong;
                        partitionDecoder.decodeRowGroup(rowGroupBuffers, parquetColumns, firstRgIdx, 0, rgSize);
                        populateDecodedRowGroupColDesc(
                                colDesc.getAddress(),
                                tableColCount,
                                rowGroupBuffers,
                                decodeWriterIndices,
                                decodeTypes,
                                0L
                        );
                        factory.buildSingleBatch(path.$(), indexRowCount, colDesc.getAddress(), tableColCount);
                    } else {
                        // Streaming mode: 1 shared decode per row group for all indexed + covered
                        // columns, zero temp .d/.i files, exact indexRowLo gap handling.
                        final PartitionIndexStreamBuilder builder = factory.openPartition(path.$(), false);
                        try {
                            for (int i = 0; i < rgCount; i++) {
                                final int rowGroupIndex = rowGroupOrder.getQuick(i);
                                final long indexRowLo = rowGroupIndexRowLos.getQuick(rowGroupIndex);
                                final long rgSizeLong = parquetMetadata.getRowGroupSize(rowGroupIndex);
                                assert rgSizeLong <= Integer.MAX_VALUE;
                                final int rgSize = (int) rgSizeLong;
                                partitionDecoder.decodeRowGroup(
                                        rowGroupBuffers,
                                        parquetColumns,
                                        rowGroupIndex,
                                        0,
                                        rgSize
                                );
                                populateDecodedRowGroupColDesc(
                                        colDesc.getAddress(),
                                        tableColCount,
                                        rowGroupBuffers,
                                        decodeWriterIndices,
                                        decodeTypes,
                                        indexRowLo
                                );
                                builder.pushBatch(indexRowLo, rgSize, colDesc.getAddress(), tableColCount);
                            }
                            builder.finish(indexRowCount);
                        } catch (Throwable th) {
                            builder.abort();
                            throw th;
                        } finally {
                            builder.close();
                        }
                    }
                }
            }

            // Reconstruct partition dir path (PostingIndexWriter uses Path.getThreadLocal)
            // and sync only surviving index files (data.parquet and _pm are synced by caller).
            path.of(pathToTable);
            setPathForNativePartition(
                    path,
                    tableWriterMetadata.getTimestampType(),
                    partitionBy,
                    partitionTimestamp,
                    srcNameTxn
            );
            TableUtils.fsyncStagedParquetPartitionDir(
                    ff,
                    path,
                    tableWriterMetadata,
                    postCommitColNameTxns,
                    tableWriter.getFlushCommitMode(),
                    false
            );
        } finally {
            // Release decoder handle (which borrows parquetMetaAddr/parquetAddr) before munmap.
            partitionDecoder.close();
            if (parquetAddr != 0) {
                ff.munmap(parquetAddr, newParquetSize, MemoryTag.MMAP_PARQUET_PARTITION_DECODER);
            }
            if (parquetMetaAddr != 0) {
                ff.munmap(parquetMetaAddr, newParquetMetaFileSize, MemoryTag.MMAP_PARQUET_METADATA_READER);
            }
        }
    }

    private static void updatePartition(
            FilesFacade ff,
            long srcTimestampAddr,
            long srcTimestampSize,
            long srcTimestampFd,
            TableWriter tableWriter,
            long partitionUpdateSinkAddr,
            long partitionTimestamp,
            long timestampMin,
            long newPartitionSize,
            long oldPartitionSize,
            int partitionMutates
    ) {
        updatePartitionSink(partitionUpdateSinkAddr, partitionTimestamp, timestampMin, newPartitionSize, oldPartitionSize, partitionMutates);

        // Completes the partition exactly once and never throws: every caller sits inside a try block whose
        // catch completes the partition too. A release that fails, a double close or a failed munmap, fails
        // the commit through the error count instead.
        try {
            O3Utils.unmapAndClose(ff, srcTimestampFd, srcTimestampAddr, srcTimestampSize);
        } catch (Throwable th) {
            LOG.error().$("release error [table=").$(tableWriter.getTableToken())
                    .$(", e=").$(th)
                    .I$();
            tableWriter.o3BumpErrorCount(th);
        } finally {
            tableWriter.o3ClockDownPartitionUpdateCount();
            tableWriter.o3CountDownDoneLatch();
        }
    }

    private static void updatePartitionSink(long partitionUpdateSinkAddr, long partitionTimestamp, long o3TimestampMin, long newPartitionSize, long oldPartitionSize, long partitionMutates) {
        Unsafe.putLong(partitionUpdateSinkAddr, partitionTimestamp);
        Unsafe.putLong(partitionUpdateSinkAddr + Long.BYTES, o3TimestampMin);
        Unsafe.putLong(partitionUpdateSinkAddr + 2 * Long.BYTES, newPartitionSize); // new partition size
        Unsafe.putLong(partitionUpdateSinkAddr + 3 * Long.BYTES, oldPartitionSize);
        Unsafe.putLong(partitionUpdateSinkAddr + 4 * Long.BYTES, partitionMutates); // partitionMutates
        Unsafe.putLong(partitionUpdateSinkAddr + 5 * Long.BYTES, 0); // o3SplitPartitionSize
        Unsafe.putLong(partitionUpdateSinkAddr + 7 * Long.BYTES, -1); // update parquet partition file size
    }

    /**
     * Emits a fresh parquet file for a brand-new partition on a FORMAT PARQUET
     * table, sourcing data directly from the O3 in-memory column buffers. Unlike
     * {@link #processParquetPartition}, this path does not assume an existing
     * parquet file or _pm sidecar.
     */
    private static void writeFreshParquetFromO3(
            Path pathToTable,
            int timestampType,
            int partitionBy,
            ReadOnlyObjList<? extends MemoryCR> oooColumns,
            long srcOooLo,
            long srcOooHi,
            long o3TimestampMin,
            long partitionTimestamp,
            long sortedTimestampsAddr,
            TableWriter tableWriter,
            long txn,
            long seqTxn,
            long partitionUpdateSinkAddr,
            O3Basket o3Basket,
            long newPartitionSize
    ) {
        assert !tableWriter.getTableToken().isMatView() : "FORMAT PARQUET should be rejected on mat views at SQL level";

        final TableRecordMetadata metadata = tableWriter.getMetadata();
        final long partitionRowCount = srcOooHi - srcOooLo + 1;
        final FilesFacade ff = tableWriter.getFilesFacade();
        final CairoConfiguration configuration = tableWriter.getConfiguration();
        final int flushCommitMode = tableWriter.getFlushCommitMode();
        final boolean isSync = flushCommitMode != CommitMode.NOSYNC;
        final boolean isPowerLossDurable = CommitMode.isPowerLossDurable(flushCommitMode);
        final long partitionNameTxn = txn - 1;
        final long mergeIndexAddr = sortedTimestampsAddr + srcOooLo * TableWriter.TIMESTAMP_MERGE_ENTRY_BYTES;

        final Path path = Path.getThreadLocal(pathToTable);
        final int pathSize = path.size();
        final Path parquetPath = Path.getThreadLocal2(pathToTable);

        // Source O3 column buffers reach this method already sorted (see
        // TableWriter.cthO3SortColumn / swapO3ColumnsExcept) and deduped, so
        // there is no reorder work left to do here. Hand the encoder pointers
        // into those buffers directly, with srcOooLo as the slice offset.
        //
        // For the designated timestamp the O3 buffer itself is unsorted
        // (cthO3SortColumn skips it); sorted timestamps live as 16-byte
        // (ts, rowId) entries in sortedTimestampsAddr. The Rust encoder
        // accepts that strided layout directly when the column type carries
        // PARQUET_TIMESTAMP_STRIDED_16 — supported by all three timestamp
        // encodings (Plain, DeltaBinaryPacked, RleDictionary), so no
        // encoding-aware fallback is needed.
        //
        // populateO3DescriptorColumns handles var-column data/aux pointers
        // (including rebasing offset-mapped WAL aux into the context arena).
        //
        // The descriptor itself is non-owning and does not free anything on
        // clear -- every pointer it carries references O3 source memory (or the
        // context rebase arena) owned by the TableWriter for this call.
        final O3ParquetMergeContext ctx = PARQUET_MERGE_CONTEXT.get();
        final PartitionDescriptor descriptor = ctx.getFreshPartitionDescriptor();
        descriptor.clear();

        long parquetFileSize;
        long parquetMetaFd = -1;
        boolean partitionDirCreated = false;
        try {
            setPathForNativePartition(path.trimTo(pathSize), timestampType, partitionBy, partitionTimestamp, partitionNameTxn);
            createDirsOrFail(ff, path.slash(), configuration.getMkDirMode());
            partitionDirCreated = true;

            final int readerTimestampIndex = metadata.getTimestampIndex();
            final int writerTimestampIndex = readerTimestampIndex >= 0
                    ? metadata.getColumnMetadata(readerTimestampIndex).getWriterIndex()
                    : -1;
            descriptor.of(tableWriter.getTableToken().getTableName(), partitionRowCount, writerTimestampIndex);
            populateO3DescriptorColumns(
                    ctx,
                    descriptor,
                    metadata,
                    oooColumns,
                    tableWriter,
                    srcOooLo,
                    srcOooHi,
                    mergeIndexAddr
            );

            // Snapshot column pointers for zero-decode symbol + covering index build
            // BEFORE PartitionEncoder.encodeWithOptions() clears descriptor in its finally.
            PartitionIndexStreamBuilder.Factory indexFactory = null;
            long[] indexColNameTxns = null;
            DirectLongList indexColDesc = null;
            final IntList indexedWriterIndices = ctx.getIndexWriterIndices();
            final int metaColCount = metadata.getColumnCount();
            int maxWriterIdx = -1;
            for (int i = 0; i < metaColCount; i++) {
                final int rawW = metadata.getWriterIndex(i);
                final int wIdx = rawW >= 0 ? rawW : i;
                if (wIdx > maxWriterIdx) {
                    maxWriterIdx = wIdx;
                }
                if (isRebuiltParquetIndex(metadata, i)) {
                    indexedWriterIndices.add(wIdx);
                }
            }
            if (indexedWriterIndices.size() > 0) {
                final int tableColCount = maxWriterIdx + 1;
                indexColNameTxns = new long[tableColCount];
                Arrays.fill(indexColNameTxns, TableUtils.COLUMN_NAME_TXN_NONE);
                for (int i = 0; i < metaColCount; i++) {
                    if (metadata.getColumnType(i) > 0) {
                        final int rawW = metadata.getWriterIndex(i);
                        final int wIdx = rawW >= 0 ? rawW : i;
                        indexColNameTxns[wIdx] = tableWriter.getColumnNameTxn(partitionTimestamp, i);
                    }
                }
                indexFactory = PartitionIndexStreamBuilder.Factory.create(
                        configuration,
                        metadata,
                        indexColNameTxns,
                        null,
                        tableWriter.getTxn() + 1L,
                        CommitMode.NOSYNC,
                        true,
                        indexedWriterIndices
                );
                if (!indexFactory.hasIndexedColumns()) {
                    indexFactory = null;
                } else if (partitionRowCount > 0) {
                    indexColDesc = populateFreshO3IndexColDesc(
                            ctx,
                            indexFactory,
                            descriptor,
                            metadata,
                            mergeIndexAddr,
                            partitionRowCount
                    );
                }
            }

            // Open _pm so the Rust encoder writes parquet metadata alongside
            // the data file.
            setPathForParquetPartitionMetadata(parquetPath.trimTo(pathSize), timestampType, partitionBy, partitionTimestamp, partitionNameTxn);
            parquetMetaFd = TableUtils.openRW(ff, parquetPath.$(), LOG, configuration.getWriterFileOpenOpts());

            setPathForParquetPartition(parquetPath.trimTo(pathSize), timestampType, partitionBy, partitionTimestamp, partitionNameTxn);

            final int compressionCodec = configuration.getPartitionEncoderParquetCompressionCodec();
            final int compressionLevel = configuration.getPartitionEncoderParquetCompressionLevel();
            final int rowGroupSize = configuration.getPartitionEncoderParquetRowGroupSize();
            final long rowGroupMaxBytes = configuration.getPartitionEncoderParquetRowGroupMaxBytes();
            final int dataPageSize = configuration.getPartitionEncoderParquetDataPageSize();
            final boolean statisticsEnabled = configuration.isPartitionEncoderParquetStatisticsEnabled();
            final boolean rawArrayEncoding = configuration.isPartitionEncoderParquetRawArrayEncoding();
            final boolean byteStreamSplitEnabled = configuration.isPartitionEncoderParquetByteStreamSplitEnabled();
            final int parquetVersion = configuration.getPartitionEncoderParquetVersion();
            final double minCompressionRatio = configuration.getPartitionEncoderParquetMinCompressionRatio();

            // Honor per-column bloom filter flags (bit 25 of the parquet encoding
            // config), exactly as the CONVERT path does in produceParquetFromNative.
            final DirectIntList bloomFilterIndexes = ctx.getBloomFilterColumns();
            bloomFilterIndexes.clear();
            TableUtils.deriveBloomFilterColumnIndexes(metadata, bloomFilterIndexes);
            long bloomFilterColumnIndexesPtr = 0;
            int bloomFilterColumnCount = 0;
            if (bloomFilterIndexes.size() > 0) {
                bloomFilterColumnIndexesPtr = bloomFilterIndexes.getAddress();
                bloomFilterColumnCount = (int) bloomFilterIndexes.size();
            }

            final long dedupSortVersion = getParquetDedupSortVersion(tableWriter);
            final DirectIntList dedupKeyIds = ctx.getDedupKeyIds();
            dedupKeyIds.clear();
            if (dedupSortVersion != ParquetMetaFileReader.DEDUP_SORT_VERSION_UNSET) {
                TableUtils.collectDedupKeyIds(metadata, dedupKeyIds);
            }
            PartitionEncoder.encodeWithOptions(
                    descriptor,
                    parquetPath,
                    ParquetCompression.packCompressionCodecLevel(compressionCodec, compressionLevel),
                    statisticsEnabled,
                    rawArrayEncoding,
                    rowGroupSize,
                    rowGroupMaxBytes,
                    dataPageSize,
                    parquetVersion,
                    bloomFilterColumnIndexesPtr,
                    bloomFilterColumnCount,
                    configuration.getPartitionEncoderParquetBloomFilterFpp(),
                    minCompressionRatio,
                    Files.toOsFd(parquetMetaFd),
                    -1L,
                    seqTxn,
                    // the partition holds O3 rows only, in the dedup key order of the commit, see copyO3ToRowGroup()
                    dedupSortVersion,
                    dedupKeyIds.getAddress(),
                    (int) dedupKeyIds.size(),
                    false,
                    byteStreamSplitEnabled
            );

            parquetFileSize = ff.length(parquetPath.$());

            if (isPowerLossDurable) {
                // Data before metadata: the freshly encoded parquet data must be durable before _pm. ASYNC
                // flushes _pm alone, as on the base release.
                TableUtils.fsyncFileDurable(ff, parquetPath.$());
            }
            if (isSync) {
                ff.fsync(parquetMetaFd);
            }

            ff.close(parquetMetaFd);
            parquetMetaFd = -1;

            // Build all BITMAP, POSTING*, and covering sidecar indexes directly from the
            // already-sorted O3 buffers via single-shot dense mode (0x Parquet decode, 0 temp files).
            if (indexFactory != null) {
                path.of(pathToTable);
                setPathForNativePartition(path, timestampType, partitionBy, partitionTimestamp, partitionNameTxn);
                if (partitionRowCount > 0) {
                    indexFactory.buildSingleBatch(
                            path.$(),
                            partitionRowCount,
                            indexColDesc.getAddress(),
                            indexFactory.getTableColCount()
                    );
                } else {
                    indexFactory.buildSingleBatch(path.$(), 0L, 0L, 0);
                }
                // Reconstruct partition dir path (PostingIndexWriter uses Path.getThreadLocal)
                // and sync only surviving index files (data.parquet and _pm are synced above).
                path.of(pathToTable);
                setPathForNativePartition(path, timestampType, partitionBy, partitionTimestamp, partitionNameTxn);
                TableUtils.fsyncStagedParquetPartitionDir(
                        ff,
                        path,
                        metadata,
                        indexColNameTxns,
                        flushCommitMode,
                        false
                );
            }
            ctx.clear();

            // Hand off to the consumer via the partition update sink. The
            // consumer (o3ConsumePartitionUpdateSink) will register the
            // partition in txWriter and mark it as parquet.
            Unsafe.putLong(partitionUpdateSinkAddr, partitionTimestamp);
            Unsafe.putLong(partitionUpdateSinkAddr + Long.BYTES, o3TimestampMin);
            Unsafe.putLong(partitionUpdateSinkAddr + 2 * Long.BYTES, newPartitionSize);
            Unsafe.putLong(partitionUpdateSinkAddr + 3 * Long.BYTES, 0L); // oldPartitionSize
            // partitionMutates=0 (fresh write), POSTING_INDEX_PUBLISHED (all posting and covering
            // sidecars were built and sealed above; skip TableWriter.sealPostingIndexesForO3Partitions).
            Unsafe.putLong(partitionUpdateSinkAddr + 4 * Long.BYTES, Numbers.encodeLowHighInts(0, POSTING_INDEX_PUBLISHED));
            Unsafe.putLong(partitionUpdateSinkAddr + 5 * Long.BYTES, 0L); // o3SplitPartitionSize
            Unsafe.putLong(partitionUpdateSinkAddr + 7 * Long.BYTES, parquetFileSize);
        } catch (Throwable th) {
            LOG.error().$("could not write fresh parquet partition [table=").$(tableWriter.getTableToken())
                    .$(", ts=").$ts(ColumnType.getTimestampDriver(timestampType), partitionTimestamp)
                    .$(", e=").$(th)
                    .I$();
            // Close parquetMetaFd before rmdir; on Windows the open _pm file
            // would prevent the partition dir from being removed, leaving an
            // orphan directory behind. The finally block tolerates -1. The close
            // is quiet: had it thrown, the finally block would close the same
            // descriptor again and never complete the partition.
            if (parquetMetaFd != -1) {
                O3Utils.closeQuietly(ff, parquetMetaFd);
                parquetMetaFd = -1;
            }
            if (partitionDirCreated) {
                path.of(pathToTable);
                setPathForNativePartition(path, timestampType, partitionBy, partitionTimestamp, partitionNameTxn);
                if (!ff.rmdir(path.slash())) {
                    LOG.error().$("could not remove fresh parquet partition dir [path=").$(path).I$();
                }
            }
            tableWriter.o3BumpErrorCount(th);
            throw th;
        } finally {
            // Encoder calls descriptor.clear() in its own finally; descriptor
            // is non-owning so this is just a metadata reset either way.
            descriptor.clear();
            // frees the rebase arena, index colDesc/ts buffers, and any decode buffers
            ctx.releaseDecodeBuffers();
            if (parquetMetaFd != -1) {
                ff.close(parquetMetaFd);
            }
            path.of(pathToTable);
            parquetPath.of(pathToTable);
            tableWriter.o3ClockDownPartitionUpdateCount();
            tableWriter.o3CountDownDoneLatch();
        }
    }

    @Override
    protected boolean doRun(long cursor, WorkerContext workerContext) {
        processPartition(queue.get(cursor), cursor, subSeq);
        return true;
    }

    /**
     * The composite plan's scratch, reused across partitions on one worker.
     */
    private static class O3CompositeContext implements ColumnTopSink, Mutable, Closeable {
        private final LongList bounds = new LongList();
        private final WalTxnClusterer clusterer = new WalTxnClusterer();
        // What ofColumnCount() last sized the two arrays below for.
        private int columnCount;
        // Pooled scratch, index = column index, -1 = never reported.
        private long[] columnTopAfter = new long[0];
        // Where setColumnTop() stages a report until commitColumnTops() folds it in; same indexing and
        // sentinel as columnTopAfter, separate so a fold knows which columns reported since the last one.
        private long[] columnTopPending = new long[0];
        // Worker-local scratch for the covered-column description a covering POSTING index needs.
        private final IntList coverIndices = new IntList();
        private final LongList coverNameTxns = new LongList();
        private final ObjList<CharSequence> coverNames = new ObjList<>();
        private final IntList coverShifts = new IntList();
        private final LongList coverTops = new LongList();
        private final IntList coverTypes = new IntList();
        private final LongList cuts = new LongList();
        // The source rows a plan writes, as lo/hi pairs, for executeCompositePlan to size its reservation off.
        private final LongList o3Ranges = new LongList();
        private final LongList pieceRanges = new LongList();
        // Own Path buffers rather than Path.getThreadLocal(): the composite executors hold their
        // partition path ACROSS a FrameAlgebra call, which work-steals arbitrary other tasks onto this
        // thread mid-call - any one of which would rewrite the shared thread-local path.
        private final Path dstPath = new Path();
        private final Path srcPath = new Path();
        // One instance, reused across every partition and table this worker plans.
        private final PartitionGeometry geometry = new PartitionGeometry();
        // True when executeCompositePlan published and sealed every plain and covering posting index for this plan.
        private boolean isPostingIndexesPublished;
        // Flat quads describing what the executor actually wrote: tsLo, tsHi, rowOffset, rowCount.
        private final LongList pieces = new LongList();
        // computeActions resets plan.actions itself so its pooled Action objects survive a shorter plan.
        private final O3CompositeMergeStrategy.Plan plan = new O3CompositeMergeStrategy.Plan();
        // Partition setColumnTop() upserts into - set before every use, like transientVersions itself.
        private long sinkPartitionTimestamp;
        // Frozen source snapshot for assembleFreshPartitionVersion's piece copies.
        private final ColumnVersionReader srcColumnVersions = new ColumnVersionReader();
        // executeCompositePlan's own private, in-memory column-version view - see TransientColumnVersions.
        private final TransientColumnVersions transientVersions = new TransientColumnVersions();

        @Override
        public void clear() {
            bounds.clear();
            cuts.clear();
            pieces.clear();
        }

        @Override
        public void close() {
            dstPath.close();
            geometry.close();
            srcColumnVersions.close();
            srcPath.close();
            transientVersions.close();
        }

        @Override
        public void commitColumnTops() {
            for (int i = 0; i < columnCount; i++) {
                final long columnTop = columnTopPending[i];
                if (columnTop > -1) {
                    columnTopPending[i] = -1L;
                    // The upsert underneath this can insert into the MIDDLE of transientVersions'
                    // record list, shifting every entry above it - which is exactly why it waits for
                    // the join instead of running inside setColumnTop().
                    transientVersions.mergeColumnTop(sinkPartitionTimestamp, i, columnTop);
                    columnTopAfter[i] = transientVersions.getColumnTop(sinkPartitionTimestamp, i);
                }
            }
        }

        @Override
        public void ofColumnCount(int columnCount) {
            if (columnTopAfter.length < columnCount) {
                columnTopAfter = new long[columnCount];
                columnTopPending = new long[columnCount];
            }
            this.columnCount = columnCount;
            Arrays.fill(columnTopAfter, 0, columnCount, -1L);
            Arrays.fill(columnTopPending, 0, columnCount, -1L);
        }

        @Override
        public void setColumnTop(int columnIndex, long columnTop) {
            // A plain slot write, nothing else: the array is already sized for every column, this
            // column's slot is shared with nothing, and the merge into transientVersions that used to
            // happen here now waits for commitColumnTops(). Safe with one thread per column.
            columnTopPending[columnIndex] = columnTop;
        }
    }
}
