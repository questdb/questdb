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

package io.questdb.cairo.mv;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.wal.WalEventCursor;
import io.questdb.cairo.wal.WalEventReader;
import io.questdb.cairo.wal.WalTxnDetails;
import io.questdb.cairo.wal.WalTxnType;
import io.questdb.cairo.wal.seq.TransactionLogCursor;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.std.DirectLongList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.QuietCloseable;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import static io.questdb.cairo.wal.WalUtils.*;

public class WalTxnRangeLoader implements QuietCloseable {
    // The scan starts txnIntervals at this capacity, in longs, so that it holds 1,024 transactions without growing,
    // and drops a larger buffer for one of this capacity after the load, so that a scan over a long backlog does not
    // hold its buffer until restart.
    public static final int TXN_INTERVALS_RETAINED_CAPACITY = 3 * 1024;
    // the data intervals of the scanned transactions as triples: min timestamp, max timestamp, transaction index
    private final LongList txnIntervals = new LongList(TXN_INTERVALS_RETAINED_CAPACITY);
    private final WalEventReader walEventReader;
    private boolean hasTruncate;
    private long maxTimestamp;
    private long minTimestamp;
    private DirectLongList txnDetails = new DirectLongList(10 * 4L, MemoryTag.NATIVE_TABLE_READER);

    public WalTxnRangeLoader(CairoConfiguration configuration) {
        walEventReader = new WalEventReader(configuration);
    }

    @Override
    public void close() {
        txnDetails = Misc.free(txnDetails);
    }

    public long getMaxTimestamp() {
        return maxTimestamp;
    }

    public long getMinTimestamp() {
        return minTimestamp;
    }

    @TestOnly
    public int getTxnIntervalsCapacity() {
        return txnIntervals.capacity();
    }

    /**
     * Returns true when one of the table's transactions in {@code (txnLo, txnHi]} is an SQL one, such as a DROP
     * PARTITION. The scan reads only the types of the transactions, up to the first SQL one it meets, so its cost grows
     * linearly with their number, while {@link #load} also merges their intervals.
     */
    public boolean hasSql(
            @NotNull CairoEngine engine,
            @NotNull Path tempPath,
            @NotNull TableToken tableToken,
            long txnLo,
            long txnHi
    ) {
        return !load(engine, tempPath, tableToken, null, txnLo, txnHi, false);
    }

    // True when the last load() scan saw a base-table TRUNCATE in the scanned (txnLo, txnHi] range. The scan
    // then keeps only the intervals of the transactions after the last truncate (the TRUNCATE cut), and the
    // caller must drop the intervals it collected before the scan too, since they all predate the truncate.
    // False when the base is a materialized view whose truncate may have kept rows, see isTruncateCut().
    public boolean hasTruncate() {
        return hasTruncate;
    }

    /**
     * Loads the data intervals of the base table's transactions in {@code (txnLo, txnHi]} into {@code intervals},
     * which the caller passes empty. A TRUNCATE drops the intervals of the transactions sequenced before it, unless it
     * is a materialized view's and may have kept their rows, see {@link #hasTruncate()}.
     */
    public void load(
            @NotNull CairoEngine engine,
            @NotNull Path tempPath,
            @NotNull TableToken tableToken,
            @NotNull LongList intervals,
            long txnLo,
            long txnHi
    ) {
        load(engine, tempPath, tableToken, intervals, txnLo, txnHi, false);
    }

    /**
     * Loads the intervals that hold the rows of the table's transactions in {@code (txnLo, txnHi]} into
     * {@code intervals}, which the caller passes empty. Unlike {@link #load}, a data transaction gives the interval of
     * the timestamps of its rows, not its replace range: the rows a replace range deletes do not count, and neither
     * does a data transaction without rows. Other transactions add no rows and give nothing, and a TRUNCATE drops no
     * interval.
     *
     * @return false when a transaction has a type of a downstream distribution, which may write rows that this code
     * cannot read; {@code intervals} is incomplete then
     */
    public boolean loadRowIntervals(
            @NotNull CairoEngine engine,
            @NotNull Path tempPath,
            @NotNull TableToken tableToken,
            @NotNull LongList intervals,
            long txnLo,
            long txnHi
    ) {
        return load(engine, tempPath, tableToken, intervals, txnLo, txnHi, true);
    }

    // Whether the base table's last TRUNCATE in the scanned range removed the rows of every transaction before it. A
    // table's does. A materialized view's, which its full refresh writes, keeps the partitions that are read-only when
    // it applies, and the full refresh leaves them alone: no transaction after the TRUNCATE carries the changes they got
    // before it, so a cut would lose these changes for the views over this one. A view's TRUNCATE cuts only when the
    // view's _txn, the TRUNCATE applied, has no read-only partition. An older _txn does not tell what the TRUNCATE will
    // keep.
    private static boolean isTruncateCut(CairoEngine engine, TableToken tableToken, long truncateSeqTxn) {
        if (!tableToken.isMatView()) {
            return true;
        }
        final CairoConfiguration configuration = engine.getConfiguration();
        try (TxReader viewTxReader = new TxReader(configuration.getFilesFacade())) {
            MatViewRefreshJob.loadViewTxn(configuration, viewTxReader, tableToken);
            if (viewTxReader.getSeqTxn() < truncateSeqTxn) {
                return false;
            }
            for (int i = 0, n = viewTxReader.getPartitionCount(); i < n; i++) {
                if (viewTxReader.isPartitionReadOnly(i)) {
                    return false;
                }
            }
        }
        return true;
    }

    // A scan without a list to fill only looks for an SQL transaction. Returns false when the scan ends at a transaction
    // that settles its answer: an SQL one without a list to fill, one of a downstream type in a scan for row intervals.
    private boolean load(
            CairoEngine engine,
            Path tempPath,
            TableToken tableToken,
            @Nullable LongList intervals,
            long txnLo,
            long txnHi,
            boolean isRowIntervals
    ) {
        try (TransactionLogCursor transactionLogCursor = engine.getTableSequencerAPI().getCursor(tableToken, txnLo)) {
            // We need to load replace range timestamps from WAL-E files, even when we can read min/max timestamps
            // from the transaction log when it's in V2 format.
            tempPath.of(engine.getConfiguration().getDbRoot()).concat(tableToken);
            int rootLen = tempPath.size();
            return loadTransactionDetailsFromWalE(engine, tableToken, tempPath, rootLen, transactionLogCursor, intervals, txnLo, txnHi, isRowIntervals);
        }
    }

    private boolean loadTransactionDetailsFromWalE(
            CairoEngine engine,
            TableToken tableToken,
            Path tempPath,
            int rootLen,
            TransactionLogCursor transactionLogCursor,
            @Nullable LongList intervals,
            long txnLo,
            long txnHi,
            boolean isRowIntervals
    ) {
        txnDetails.clear();

        minTimestamp = Long.MAX_VALUE;
        maxTimestamp = Long.MIN_VALUE;
        hasTruncate = false;
        txnIntervals.clear();
        // WalTxnDetails.loadTxns() sorts the transactions by WAL and segment, so the scan reads them out of their
        // sequencer order, and the TRUNCATE cut compares transaction indexes instead of reading order.
        int lastTruncateTxnIndex = -1;

        try (WalEventReader eventReader = walEventReader) {
            final int maxLoadTxnCount = (int) (txnHi - txnLo);
            int txnsToLoad = (int) Math.min(maxLoadTxnCount, transactionLogCursor.getMaxTxn() - txnLo + 1);
            if (txnsToLoad > 0) {
                txnsToLoad = WalTxnDetails.loadTxns(transactionLogCursor, txnsToLoad, txnDetails);

                int lastWalId = -1;
                int lastSegmentId = -1;
                int lastSegmentTxn = -2;

                WalEventCursor walEventCursor = null;
                for (int i = 0; i < txnsToLoad; i++) {
                    long long1 = txnDetails.get(2L * i);
                    long long2 = txnDetails.get(2L * i + 1);

                    final int txnIndex = Numbers.decodeHighInt(long2);
                    long seqTxn = txnIndex + txnLo;
                    int walId = Numbers.decodeHighInt(long1) + MIN_WAL_ID;
                    int segmentId = Numbers.decodeLowInt(long1);
                    int segmentTxn = Numbers.decodeLowInt(long2);

                    if (walId > 0) {
                        if (lastWalId == walId && segmentId == lastSegmentId) {
                            assert segmentTxn > lastSegmentTxn;
                            while (lastSegmentTxn < segmentTxn && walEventCursor.hasNext()) {
                                // Skip uncommitted transactions
                                lastSegmentTxn++;
                            }
                            if (lastSegmentTxn != segmentTxn) {
                                walEventCursor = WalTxnDetails.openWalEFile(tempPath, eventReader, segmentTxn, seqTxn);
                                lastSegmentTxn = segmentTxn;
                            }
                        } else {
                            tempPath.trimTo(rootLen).concat(WAL_NAME_BASE).put(walId).slash().put(segmentId);
                            walEventCursor = WalTxnDetails.openWalEFile(tempPath, eventReader, segmentTxn, seqTxn);
                            lastWalId = walId;
                            lastSegmentId = segmentId;
                            lastSegmentTxn = segmentTxn;
                        }

                        final byte txnType = walEventCursor.getType();
                        if (intervals == null) {
                            if (txnType == WalTxnType.SQL) {
                                return false;
                            }
                            continue;
                        }
                        if (!WalTxnType.isDataType(txnType)) {
                            if (isRowIntervals) {
                                // The OSS types other than data write no rows. A downstream type may.
                                if (WalTxnType.isDownstreamType(txnType)) {
                                    return false;
                                }
                                continue;
                            }
                            // Skip non-inserts for interval computation. A TRUNCATE cuts: the base no longer
                            // holds the rows of the transactions before it, and recomputing their intervals
                            // would delete the view's rows there, so the scan drops them. A base that is a
                            // materialized view may still hold them, see isTruncateCut() below. DROP / DETACH
                            // PARTITION get no cut: the partition clip keeps a refresh out of the removed
                            // range while it stays removed. ATTACH PARTITION and UPDATE reach the view's cache
                            // through the range tasks of the WAL apply job instead.
                            if (txnType == WalTxnType.TRUNCATE) {
                                hasTruncate = true;
                                lastTruncateTxnIndex = Math.max(lastTruncateTxnIndex, txnIndex);
                            }
                            continue;
                        }

                        final WalEventCursor.DataInfo dataInfo = walEventCursor.getDataInfo();
                        long minTimestamp1 = dataInfo.getMinTimestamp();
                        long maxTimestamp1 = dataInfo.getMaxTimestamp();
                        if (!isRowIntervals && dataInfo.getDedupMode() == WAL_DEDUP_MODE_REPLACE_RANGE) {
                            minTimestamp1 = dataInfo.getReplaceRangeTsLow();
                            // Replace range high is exclusive, so we subtract 1 to make it maximum inclusive.
                            maxTimestamp1 = dataInfo.getReplaceRangeTsHi() - 1;
                        } else if (dataInfo.getEndRowID() == dataInfo.getStartRowID()) {
                            // No rows, e.g. a REBASE WAL seed: nothing to refresh. Rows only: a replace range
                            // commit that only deletes rows, too.
                            continue;
                        }
                        txnIntervals.add(minTimestamp1, maxTimestamp1);
                        txnIntervals.add(txnIndex);
                    }
                }

                if (intervals == null) {
                    return true;
                }
                // the scan's first transaction, at index 0, follows txnLo
                if (hasTruncate && !isTruncateCut(engine, tableToken, txnLo + 1 + lastTruncateTxnIndex)) {
                    hasTruncate = false;
                    lastTruncateTxnIndex = -1;
                }
                for (int i = 0, n = txnIntervals.size(); i < n; i += 3) {
                    if (txnIntervals.getQuick(i + 2) > lastTruncateTxnIndex) {
                        intervals.add(txnIntervals.getQuick(i), txnIntervals.getQuick(i + 1));
                        IntervalUtils.unionInPlace(intervals, intervals.size() - 2);
                    }
                }

                if (intervals.size() > 0) {
                    minTimestamp = intervals.getQuick(0);
                    maxTimestamp = intervals.getQuick(intervals.size() - 1);
                }
            }
        } finally {
            txnDetails.resetCapacity();
            if (txnIntervals.capacity() > TXN_INTERVALS_RETAINED_CAPACITY) {
                txnIntervals.restoreInitialCapacity();
            } else {
                txnIntervals.clear();
            }
        }
        return true;
    }
}
