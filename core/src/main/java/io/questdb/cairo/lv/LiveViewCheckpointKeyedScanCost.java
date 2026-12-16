/*******************************************************************************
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

package io.questdb.cairo.lv;

import io.questdb.cairo.PartitionGeometry;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.FwdTableReaderPageFrameCursor;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import org.jetbrains.annotations.NotNull;

/**
 * Prices indexed repair against a whole-range scan using actual postings from the
 * pinned reader, so hot keys are not hidden by an average rows-per-key estimate.
 * The price combines posting rows, a per-row ceil(log2 |Q|) merge charge, one index
 * open per partition and one seek per (key, frame). Setup uses configured row-equivalent
 * open cost and {@link #INDEX_SEEKS_PER_INDEX_OPEN} seeks per open.
 * <p>
 * Postings and frame counts cover whole intersecting partitions, conservatively
 * overpricing partial end partitions. Frame estimates omit extra column-top splits.
 * Partitions must open before obtaining index readers: an unopened partition can
 * cache a no-op reader that both misprices and later misses rows.
 * <p>
 * Unknown posting sizes require a bounded walk. Saturation means the budget already
 * decides the caller's verdict, but the partial counts cannot price a different
 * comparison. A total-cost budget includes setup, since empty postings alone do not
 * bound index-open and seek work. One worker reuses the estimator across repairs.
 */
public final class LiveViewCheckpointKeyedScanCost {
    /**
     * The divisor that derives the per-{@code (key, frame)} seek price from the configured
     * index-open price, so the seek needs no knob of its own. A policy number, not the ratio
     * an open and a seek measure at.
     * <p>
     * An open is two file opens, two mmaps and a header verification; a seek pops a pooled
     * cursor off the already-open reader and positions it. Measured against a bare
     * sequential scan of the same fixture, an open is about 4,000 base rows and a warm seek
     * 33 to 44 - nearer 90:1 than 6:1, and on an already-pooled reader the open is free
     * while the seek is not. Six is picked against the seek rather than the open: at the
     * shipped 256-row open price it derives a seek of 42, the top of that band, and the seek
     * is the half that carries {@code |Q| * F}. So the configured price is what six seeks
     * are worth, and setting it to a machine's real open cost would over-charge every seek
     * by the same factor.
     */
    public static final int INDEX_SEEKS_PER_INDEX_OPEN = 6;
    /**
     * The keys could not be priced at all: the interval's partitions carry no index for
     * the column, or the reader refused one. The caller reads the whole range.
     */
    public static final long UNPRICEABLE = Numbers.LONG_NULL;
    private long indexOpens;
    private long indexSeeks;
    private boolean isSaturated;
    private int pageFrameMaxRows;
    private int pageFrameMinRows;
    private long postingRows;
    private TableReader reader;
    private int sharedQueryWorkerCount;

    /**
     * What one per-{@code (key, frame)} index seek is charged, in base rows: the configured
     * open price divided by {@link #INDEX_SEEKS_PER_INDEX_OPEN}.
     * <p>
     * Never zero for a non-zero open price - a seek that costs nothing would let an
     * arbitrarily wide key domain price as free - and zero for a zero one, because a
     * configured zero disables the setup term outright and the seek must not smuggle it
     * back in.
     */
    public static long indexSeekRows(long indexOpenRows) {
        return indexOpenRows <= 0 ? 0 : Math.max(1, indexOpenRows / INDEX_SEEKS_PER_INDEX_OPEN);
    }

    /**
     * Whether a keyed scan of {@code keyCount} keys yielding {@code postingRows} rows,
     * behind {@code indexOpens} index opens and {@code indexSeeks} index seeks, reads less
     * than a whole-range scan of {@code wholeRangeRows}.
     * <p>
     * A tie keeps the whole-range scan: it needs no key domain, no index and no merge, and
     * this estimate rounds the keyed side down in exactly one place - the budget - so a tie
     * is as likely to be a saturated count as a real draw.
     */
    public static boolean isKeyedScanCheaper(
            long postingRows,
            long indexOpens,
            long indexSeeks,
            int keyCount,
            long wholeRangeRows,
            long indexOpenRows,
            long indexSeekRows
    ) {
        if (postingRows == UNPRICEABLE || keyCount < 1) {
            return false;
        }
        return keyedScanCostRows(postingRows, indexOpens, indexSeeks, keyCount, indexOpenRows, indexSeekRows)
                < wholeRangeRows;
    }

    /**
     * The keyed scan's price in whole-range row equivalents: its posting rows, each carrying
     * what the merge costs to yield it, plus the per-partition index opens and the
     * per-key-per-frame index seeks the setup costs.
     * <p>
     * Saturating rather than overflowing: an unpriceably wide key domain has to read as
     * expensive, and a wrapped long would read as free.
     */
    public static long keyedScanCostRows(
            long postingRows,
            long indexOpens,
            long indexSeeks,
            int keyCount,
            long indexOpenRows,
            long indexSeekRows
    ) {
        // The merge runs on IntLongSortedList, a binary min-heap: yielding a row sifts its
        // replacement down from the root through a number of levels logarithmic in
        // keyCount, whatever order the keys' rows interleave in. The charge is the bit
        // width of keyCount - 1, which is ceil(log2(keyCount)) and at most 31, so it cannot
        // overflow. A single-key scan merges nothing and pays one row per posting row, and a
        // key count below one prices the same way.
        final long merge = keyCount <= 1
                ? 1L
                : 1L + (Integer.SIZE - Integer.numberOfLeadingZeros(keyCount - 1));
        final long merged = postingRows > Long.MAX_VALUE / merge ? Long.MAX_VALUE : postingRows * merge;
        final long setup = Numbers.saturatedAddNonNegative(
                Numbers.saturatedMultiplyNonNegative(indexOpens, indexOpenRows),
                Numbers.saturatedMultiplyNonNegative(indexSeeks, indexSeekRows)
        );
        return Numbers.saturatedAddNonNegative(merged, setup);
    }

    /**
     * Estimates how many base rows a keyed scan of {@code symbolKeys} over the inclusive
     * interval pulls, and records the setup term beside it.
     *
     * @param columnIndex the key column's index in the <b>reader's</b> metadata, which a
     *                    caller holding a scan position resolves through
     *                    {@code PageFrameRecordCursorFactory.getBaseColumnIndex}
     * @param budgetRows  the point above which the answer cannot change the verdict, so
     *                    the count saturates rather than continuing. Pass
     *                    {@link Long#MAX_VALUE} to count exactly. A count that stopped
     *                    there is an understatement and not a total, which
     *                    {@link #isSaturated()} reports
     * @return the posting rows, or {@link #UNPRICEABLE}
     */
    public long estimateKeyedScanRows(
            long lowTs,
            long highTsInclusive,
            int columnIndex,
            @NotNull IntList symbolKeys,
            long budgetRows
    ) {
        return estimate(lowTs, highTsInclusive, columnIndex, symbolKeys, budgetRows, false, 0, 0);
    }

    /**
     * {@link #estimateKeyedScanRows(long, long, int, IntList, long)}, with the budget bounding
     * the keyed scan's whole price - {@link #keyedScanCostRows} at {@code indexOpenRows} and
     * {@code indexSeekRows} - rather than its posting rows alone.
     * <p>
     * A partition's setup is known before any of its keys is looked up, so the walk stops
     * ahead of the first partition whose setup carries the price to the budget, rather than
     * probing every key of every partition while a sparse key domain's postings stay below
     * it. The figures it reports then include that partition's setup, which prices them at
     * the budget or more - the verdict a full count reaches - and {@link #isSaturated()}
     * reports every posting from that partition up as uncounted. The check runs once per
     * partition, so the posting rows a partition's keys add stop the walk at the next
     * partition, or at the posting budget.
     *
     * @param budgetRows    the keyed price at or above which the caller's verdict cannot
     *                      change, which also bounds the posting rows
     * @param indexOpenRows the price of one index open, in base rows, as
     *                      {@link #keyedScanCostRows} takes it
     * @param indexSeekRows the price of one index seek, in base rows, as
     *                      {@link #keyedScanCostRows} takes it
     * @return the posting rows, or {@link #UNPRICEABLE}
     */
    public long estimateKeyedScanRows(
            long lowTs,
            long highTsInclusive,
            int columnIndex,
            @NotNull IntList symbolKeys,
            long budgetRows,
            long indexOpenRows,
            long indexSeekRows
    ) {
        return estimate(lowTs, highTsInclusive, columnIndex, symbolKeys, budgetRows, true, indexOpenRows, indexSeekRows);
    }

    /**
     * @return how many index opens {@link #estimateKeyedScanRows} counted - one per
     * <b>partition</b> it visited, including the one whose setup stopped the walk short of
     * opening its index, independent of the key count and of the frame split, because
     * {@code TableReader.getIndexReader} caches its reader per (partition, column, direction)
     * and every key of every frame is handed the same one
     */
    public long getIndexOpens() {
        return indexOpens;
    }

    /**
     * @return how many index seeks {@link #estimateKeyedScanRows} counted - one per key per
     * <b>page frame</b> of every partition it visited, which is what
     * {@code HeapRowCursorFactory} rebuilds: {@code PageFrameRecordCursorImpl.hasNext} asks
     * it for a cursor once per frame, and it builds one per key each time, off the index
     * reader the partition already opened
     */
    public long getIndexSeeks() {
        return indexSeeks;
    }

    /**
     * @return the posting rows the last estimate reached, saturating at its budget.
     * {@link #isSaturated()} says whether that is a total or a floor
     */
    public long getPostingRows() {
        return postingRows;
    }

    /**
     * Whether the last {@link #estimateKeyedScanRows} stopped on its budget with postings
     * still uncounted, so that {@link #getPostingRows()}, {@link #getIndexOpens()} and
     * {@link #getIndexSeeks()} are floors rather than totals.
     * <p>
     * {@link #isKeyedScanCheaper} needs no such warning - a count that reached the budget
     * already answers "not cheaper", because the merge charge is at least one row per
     * posting row. Any consumer that prices the keyed side against something the budget
     * does <b>not</b> bound - an elapsed-time model whose other term is a state restore,
     * say - has to read this before it trusts the figure, because the estimate is least
     * accurate exactly where the keyed route is most expensive: the more postings there
     * really are, the earlier the walk stops and the closer the reported count sits to the
     * budget it was given.
     */
    public boolean isSaturated() {
        return isSaturated;
    }

    /**
     * Binds the estimate to the snapshot one repair plans against, which is the same reader
     * {@link LiveViewCheckpointScanCost} prices the whole-range side against: two readers
     * at two {@code seqTxn}s would describe two different scans.
     * <p>
     * The context comes with it because the setup term is per page frame, and how many
     * frames a partition splits into is the context's own: it carries the frame row bounds
     * and the shared query worker count {@code FwdTableReaderPageFrameCursor} divides by.
     * The estimate has to read them off the context the priced cursor will open under, not
     * off the configuration, because a caller may narrow the pair for one query.
     */
    public void of(@NotNull TableReader reader, @NotNull SqlExecutionContext executionContext) {
        this.reader = reader;
        this.pageFrameMinRows = executionContext.getPageFrameMinRows();
        this.pageFrameMaxRows = executionContext.getPageFrameMaxRows();
        this.sharedQueryWorkerCount = executionContext.getSharedQueryWorkerCount();
    }

    /**
     * Counts the page frames one whole partition splits into, which is how many times the
     * scan rebuilds each key's index-backed row cursor inside it. A composite partition's
     * frames also end at every piece boundary, so each piece starts a frame of its own.
     */
    private long countPartitionFrames(int partitionIndex, long partitionRows) {
        // Clamped the way calculatePageFrameRowLimit clamps its own worker count. A row
        // bound of zero reaches it as a divisor, and PropServerConfiguration rejects one -
        // but a hand-built CairoConfiguration is under no such rule.
        final long rowsPerFrame = FwdTableReaderPageFrameCursor.calculatePageFrameRowLimit(
                0,
                partitionRows,
                Math.max(1, pageFrameMinRows),
                Math.max(1, pageFrameMaxRows),
                sharedQueryWorkerCount
        );
        if (!reader.getTxFile().isPartitionComposite(partitionIndex)) {
            return (partitionRows + rowsPerFrame - 1) / rowsPerFrame;
        }
        final PartitionGeometry geometry = reader.getGeometry();
        long frames = 0;
        for (int piece = 0, n = geometry.getPieceCount(partitionIndex); piece < n; piece++) {
            final long pieceRows = geometry.getPieceRowCount(partitionIndex, piece);
            frames += (pieceRows + rowsPerFrame - 1) / rowsPerFrame;
        }
        return frames;
    }

    /**
     * Counts one key's postings inside one partition.
     * <p>
     * The index keys a posting by FILE row. An ordinary partition's live rows are file rows
     * {@code [0, partitionRows)}, but a composite partition's are the pieces its geometry
     * lists: a rewritten piece parks at the tail of the column files and leaves the rows it
     * superseded behind as dead space, so counting {@code [0, partitionRows)} there would
     * count dead postings and miss live ones.
     */
    private long countPostings(IndexReader indexReader, int symbolKey, int partitionIndex, long partitionRows, long budgetRows) {
        if (!reader.getTxFile().isPartitionComposite(partitionIndex)) {
            return countRangePostings(indexReader, symbolKey, 0, partitionRows - 1, budgetRows);
        }
        final PartitionGeometry geometry = reader.getGeometry();
        final int pieceCount = geometry.getPieceCount(partitionIndex);
        long rows = 0;
        for (int piece = 0; piece < pieceCount; piece++) {
            final long pieceRows = geometry.getPieceRowCount(partitionIndex, piece);
            if (pieceRows <= 0) {
                continue;
            }
            if (rows >= budgetRows) {
                // The pieces left are uncounted, which the caller's budget check cannot see.
                isSaturated = true;
                break;
            }
            final long rowLo = geometry.getPieceRowOffset(partitionIndex, piece);
            rows += countRangePostings(indexReader, symbolKey, rowLo, rowLo + pieceRows - 1, budgetRows - rows);
        }
        return rows;
    }

    /**
     * Counts one key's postings in the file rows {@code [rowLo, rowHi]}, in constant time
     * where the index can and by walking where it cannot.
     */
    private long countRangePostings(IndexReader indexReader, int symbolKey, long rowLo, long rowHi, long budgetRows) {
        // The index keys its postings by symbolKey + 1, with 0 reserved for the null value,
        // which is what SymbolIndexRowCursorFactory converts on the way in. Passing the
        // table-local key straight through would count the neighbouring key's rows.
        try (RowCursor cursor = indexReader.getCursor(TableUtils.toIndexKey(symbolKey), rowLo, rowHi)) {
            final long size = cursor.size();
            if (size > -1) {
                return size;
            }
            long rows = 0;
            while (rows < budgetRows && cursor.hasNext()) {
                cursor.next();
                rows++;
            }
            // A walk that stopped on the budget leaves this one key's own postings
            // uncounted, which the caller's own budget check cannot see: the count it
            // reads back is the budget either way. The extra hasNext is the first call
            // for that position - the loop short-circuits before making it - so it costs
            // one step and misreports neither an exhausted cursor nor a truncated one.
            isSaturated |= rows >= budgetRows && cursor.hasNext();
            return rows;
        }
    }

    private long estimate(
            long lowTs,
            long highTsInclusive,
            int columnIndex,
            IntList symbolKeys,
            long budgetRows,
            boolean isSetupBudgeted,
            long indexOpenRows,
            long indexSeekRows
    ) {
        indexOpens = 0;
        indexSeeks = 0;
        postingRows = 0;
        isSaturated = false;
        if (highTsInclusive < lowTs || symbolKeys.size() == 0 || reader.size() == 0) {
            return 0;
        }
        final int partitionCount = reader.getPartitionCount();
        final long tableMaxTs = reader.getMaxTimestamp();
        // PARTITION BY NONE maintains no table minimum - it reads back as Long.MAX_VALUE,
        // above the maximum - so the single partition's own floor is the only lower bound
        // there is. The same clamp LiveViewCheckpointScanCost applies, for the same reason.
        final long tableMinTs = reader.getMinTimestamp() <= tableMaxTs
                ? reader.getMinTimestamp()
                : reader.getPartitionMinTimestampFromMetadata(0);
        final int keyCount = symbolKeys.size();
        long rows = 0;
        // An interval starting below the table's own minimum searches to -1, which is the
        // first partition.
        for (int i = Math.max(0, reader.getPartitionIndexByTimestamp(lowTs)); i < partitionCount; i++) {
            final long partitionLowTs = i == 0 ? tableMinTs : reader.getPartitionMinTimestampFromMetadata(i);
            if (partitionLowTs > highTsInclusive) {
                break;
            }
            final long partitionHighTs = i + 1 < partitionCount
                    ? reader.getPartitionMaxTimestampFromMetadata(i)
                    : tableMaxTs;
            if (partitionHighTs < lowTs) {
                continue;
            }
            final long partitionRows;
            final long partitionSeeks;
            final IndexReader indexReader;
            try {
                // Opened, not just counted. TableReader hands out an index reader per
                // partition, and for a partition whose columns it has not mapped yet it
                // hands out - and caches - a null reader that yields no row at all. Pricing
                // through that would report the keyed scan as free AND leave the cached null
                // reader behind for the next index-driven query on this reader, which would
                // then miss rows. The open is not extra work either: it maps exactly the
                // partitions the scan being priced would read.
                partitionRows = reader.openPartition(i);
                if (partitionRows <= 0) {
                    continue;
                }
                partitionSeeks = countPartitionFrames(i, partitionRows);
                if (isSetupBudgeted) {
                    // This partition's setup - its open, and a seek per key per frame - is
                    // known before its index is opened or a key looked up. Where it carries
                    // the keyed price to the budget, the verdict is settled, and probing
                    // these keys would pay for an answer nothing reads. The figures take
                    // the partition's setup, so they price at the budget as the full count
                    // would, and every posting from this partition up is uncounted.
                    final long seeksWithPartition = Numbers.saturatedAddNonNegative(
                            indexSeeks,
                            Numbers.saturatedMultiplyNonNegative(partitionSeeks, keyCount)
                    );
                    if (keyedScanCostRows(rows, indexOpens + 1, seeksWithPartition, keyCount, indexOpenRows, indexSeekRows)
                            >= budgetRows) {
                        indexOpens++;
                        indexSeeks = seeksWithPartition;
                        postingRows = rows;
                        isSaturated = true;
                        return rows;
                    }
                }
                indexReader = reader.getIndexReader(i, columnIndex, IndexReader.DIR_FORWARD);
            } catch (Throwable ignore) {
                // A partition written before the column was indexed, a Parquet partition, or
                // an index this reader cannot open. None is an error here: the repair reads
                // the whole range, exactly as it did before this estimate existed.
                indexOpens = 0;
                indexSeeks = 0;
                postingRows = 0;
                return UNPRICEABLE;
            }
            // One open for the whole partition, whatever |Q| and F are: TableReader caches
            // the index reader per (partition, column, direction) and hands the same one to
            // every key of every frame. What repeats per (key, frame) is the seek that
            // HeapRowCursorFactory rebuilds, and it is charged below at its own, far lower
            // price.
            indexOpens++;
            for (int k = 0; k < keyCount; k++) {
                indexSeeks += partitionSeeks;
                try {
                    rows += countPostings(indexReader, symbolKeys.getQuick(k), i, partitionRows, budgetRows - rows);
                } catch (Throwable ignore) {
                    // Residual cold Delta indexes cannot serve data-row cursors without a source-row resolver.
                    indexOpens = 0;
                    indexSeeks = 0;
                    postingRows = 0;
                    return UNPRICEABLE;
                }
                if (rows >= budgetRows) {
                    // The verdict is settled. Report what is known and stop paying for an
                    // answer nothing reads - but say that it is what is known and not what
                    // there is, because every key below k and every partition above i is
                    // now uncounted in all three figures.
                    postingRows = rows;
                    final boolean hasPartitionAbove = i + 1 < partitionCount
                            && reader.getPartitionMinTimestampFromMetadata(i + 1) <= highTsInclusive;
                    isSaturated |= k + 1 < keyCount || hasPartitionAbove;
                    return rows;
                }
            }
        }
        postingRows = rows;
        return rows;
    }
}
