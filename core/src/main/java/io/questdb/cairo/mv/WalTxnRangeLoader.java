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
import io.questdb.std.IntList;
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
    // Sorted, disjoint inclusive [lo, hi] ranges of the base view's logical partitions that have a read-only part
    // and survived every TRUNCATE in the last load() scan. Empty for a full cut (a regular table, or a view with no
    // surviving read-only partition) or when hasTruncate is false.
    private final LongList truncateKeptIntervals = new LongList();
    // Sorted exclusive partition boundary timestamps of the base view collected during the TRUNCATE cut, used by
    // capIntervals() to avoid merging kept sealed-partition changes with a post-truncate rebuild across dropped days.
    private final LongList truncateBarriers = new LongList();
    // Triples (logicalLo, logicalHi, cutoffTxnIndex) for read-only logical partitions that an earlier TRUNCATE
    // removed (at cutoffTxnIndex), a later commit rebuilt, a seal made read-only, and lastTruncateTxnIndex then kept.
    private final LongList partiallyKeptPartitions = new LongList();
    // Sorted txn indices of TRUNCATE transactions seen in the current scan.
    private final IntList truncateTxnIndices = new IntList();
    // the data intervals of the scanned transactions as triples: min timestamp, max timestamp, transaction index
    private final LongList txnIntervals = new LongList(TXN_INTERVALS_RETAINED_CAPACITY);
    // Actual row intervals (minTs, maxTs, txnIndex) of non-empty data transactions on a mat view base, used to detect
    // read-only partitions that were rebuilt after a TRUNCATE and sealed afterwards.
    private final LongList txnRowIntervals = new LongList();
    private final WalEventReader walEventReader;
    private boolean hasTruncate;
    private boolean hasTruncateKeptChanges;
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

    /**
     * Returns the sorted exclusive partition boundary timestamps collected during the last {@link #load} scan's
     * TRUNCATE cut on a materialized view base. Empty when {@link #hasTruncate()} is false or the base is not a
     * materialized view.
     */
    public @NotNull LongList getTruncateBarriers() {
        return truncateBarriers;
    }

    /**
     * Returns the sorted, disjoint inclusive {@code [lo, hi]} ranges of the base view's logical partitions that have
     * a read-only part and that survived every TRUNCATE in the last {@link #load} scan. Empty when
     * {@link #hasTruncate()} is false or when the cut dropped every partition.
     */
    public @NotNull LongList getTruncateKeptIntervals() {
        return truncateKeptIntervals;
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
        return !load(engine, tempPath, tableToken, null, txnLo, txnHi, false, null);
    }

    // True when the last load() scan applied a base-table TRUNCATE cut in the scanned (txnLo, txnHi] range.
    // The scan drops pre-truncate intervals outside getTruncateKeptIntervals() (all of them for a regular table
    // or a view without surviving read-only partitions), and the caller must apply the same cut to intervals it cached
    // before the scan via unionCachedIntervals(). False when a base view's truncate has not applied to _txn yet.
    public boolean hasTruncate() {
        return hasTruncate;
    }

    // True when the last load() scan's TRUNCATE cut (including a subsequent unionCachedIntervals() call) kept at
    // least one pre-truncate interval from a read-only base-view partition.
    public boolean hasTruncateKeptChanges() {
        return hasTruncateKeptChanges;
    }

    /**
     * Loads the data intervals of the base table's transactions in {@code (txnLo, txnHi]} into {@code intervals},
     * which the caller passes empty. A TRUNCATE drops the intervals of the transactions sequenced before it outside
     * {@link #getTruncateKeptIntervals()}, see {@link #hasTruncate()}.
     */
    public void load(
            @NotNull CairoEngine engine,
            @NotNull Path tempPath,
            @NotNull TableToken tableToken,
            @NotNull LongList intervals,
            long txnLo,
            long txnHi
    ) {
        load(engine, tempPath, tableToken, intervals, txnLo, txnHi, false, null);
    }

    /**
     * Variant of {@link #load(CairoEngine, Path, TableToken, LongList, long, long)} that reads a materialized view
     * base's partition state from {@code baseTxReader} (for example, a checkpointed {@code _txn}) instead of opening
     * the live {@code _txn} file.
     */
    public void load(
            @NotNull CairoEngine engine,
            @NotNull Path tempPath,
            @NotNull TableToken tableToken,
            @NotNull LongList intervals,
            long txnLo,
            long txnHi,
            @Nullable TxReader baseTxReader
    ) {
        load(engine, tempPath, tableToken, intervals, txnLo, txnHi, false, baseTxReader);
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
        return load(engine, tempPath, tableToken, intervals, txnLo, txnHi, true, null);
    }

    /**
     * Unions the caller's pre-scan cached intervals into {@code intervals} (sorted and disjoint), applying the last
     * {@link #load} scan's TRUNCATE cut to them first: when {@link #hasTruncate()} is true, only the parts overlapping
     * {@link #getTruncateKeptIntervals()} survive (empty for a full cut). Leaves {@code cached} untouched.
     */
    public void unionCachedIntervals(@NotNull LongList intervals, @Nullable LongList cached) {
        if (cached == null || cached.size() == 0) {
            return;
        }
        if (!hasTruncate) {
            final int divider = intervals.size();
            intervals.addAll(cached);
            IntervalUtils.unionInPlace(intervals, divider);
            return;
        }
        if (truncateKeptIntervals.size() == 0) {
            return;
        }
        txnIntervals.clear();
        try {
            txnIntervals.addAll(cached);
            final int divider = txnIntervals.size();
            txnIntervals.addAll(truncateKeptIntervals);
            IntervalUtils.intersectInPlace(txnIntervals, divider);
            if (txnIntervals.size() > 0) {
                hasTruncateKeptChanges = true;
                final int unionDivider = intervals.size();
                intervals.addAll(txnIntervals);
                IntervalUtils.unionInPlace(intervals, unionDivider);
            }
        } finally {
            clearRetained(txnIntervals);
        }
    }

    private static void clearRetained(LongList list) {
        if (list.capacity() > TXN_INTERVALS_RETAINED_CAPACITY) {
            list.restoreInitialCapacity();
        } else {
            list.clear();
        }
    }

    private int findLastTruncateBeforeWrite(long partLo, long partHi, int effectiveLastDownstreamTxnIndex) {
        int maxWriteTxnIndex = -1;
        for (int j = 0, m = txnRowIntervals.size(); j < m; j += 3) {
            final int writeTxnIndex = (int) txnRowIntervals.getQuick(j + 2);
            if (writeTxnIndex < effectiveLastDownstreamTxnIndex
                    && writeTxnIndex > maxWriteTxnIndex
                    && txnRowIntervals.getQuick(j) <= partHi
                    && txnRowIntervals.getQuick(j + 1) >= partLo) {
                maxWriteTxnIndex = writeTxnIndex;
            }
        }
        if (maxWriteTxnIndex <= truncateTxnIndices.getQuick(0)) {
            return -1;
        }
        for (int k = truncateTxnIndices.size() - 1; k > 0; k--) {
            final int t = truncateTxnIndices.getQuick(k);
            if (t < maxWriteTxnIndex) {
                return t;
            }
        }
        return truncateTxnIndices.getQuick(0);
    }

    // Computes the TRUNCATE cut for the base table's TRUNCATE transaction(s) in the scanned range, filling
    // truncateKeptIntervals with the sorted, disjoint inclusive [lo, hi] ranges of the logical partitions that
    // survived every TRUNCATE in the scan, partiallyKeptPartitions with read-only logical partitions removed by an
    // earlier TRUNCATE and kept by lastTruncateTxnIndex, and truncateBarriers with the view's partition boundaries.
    // Returns true when the cut applies, and false when it cannot be decided yet.
    //
    // A regular table's TRUNCATE removes every partition, so truncateKeptIntervals stays empty (full cut).
    // A materialized view's TRUNCATE (TableWriter.removeWritablePartitions()) keeps every logical partition
    // that has a read-only physical part at TRUNCATE time, and the full refresh skips those read-only parts: no
    // transaction after the TRUNCATE carries the changes they got before it, while writable logical partitions were
    // removed (so pre-truncate intervals over them must be dropped to avoid deleting child rows on days the base
    // table dropped). When a partition was writable at a TRUNCATE, rebuilt after it, and then sealed before this scan
    // reads _txn, a post-truncate data transaction wrote rows into its read-only part before the downstream seal
    // event (or before _txn advanced past txnHi), so we drop its pre-truncate changes from before that TRUNCATE.
    // When the view's _txn has not applied the last TRUNCATE yet, what it will keep is not known, so the cut does not
    // apply and the scan keeps every pre-truncate interval.
    private boolean loadTruncateKeptIntervals(
            CairoEngine engine,
            TableToken tableToken,
            long truncateSeqTxn,
            long txnHi,
            int lastTruncateTxnIndex,
            int lastDownstreamTxnIndex,
            @Nullable TxReader baseTxReader
    ) {
        truncateKeptIntervals.clear();
        truncateBarriers.clear();
        partiallyKeptPartitions.clear();
        if (!tableToken.isMatView()) {
            return true;
        }
        final CairoConfiguration configuration = engine.getConfiguration();
        TxReader ownedTxReader = null;
        try {
            final TxReader viewTxReader;
            if (baseTxReader != null) {
                viewTxReader = baseTxReader;
            } else {
                ownedTxReader = new TxReader(configuration.getFilesFacade());
                MatViewRefreshJob.loadViewTxn(configuration, ownedTxReader, tableToken);
                viewTxReader = ownedTxReader;
            }
            if (viewTxReader.getSeqTxn() < truncateSeqTxn) {
                return false;
            }
            final int partitionCount = viewTxReader.getPartitionCount();
            final int effectiveLastDownstreamTxnIndex = viewTxReader.getSeqTxn() > txnHi ? Integer.MAX_VALUE : lastDownstreamTxnIndex;
            final boolean isCheckingPostTruncateWrites = effectiveLastDownstreamTxnIndex > truncateTxnIndices.getQuick(0);
            long prevLogicalHi = Long.MIN_VALUE;
            int i = 0;
            while (i < partitionCount) {
                final long partTs = viewTxReader.getPartitionTimestampByIndex(i);
                final long logicalLo = viewTxReader.getLogicalPartitionTimestamp(partTs);
                final long logicalHiExcl = viewTxReader.getNextLogicalPartitionTimestamp(logicalLo);
                final long logicalHi = logicalHiExcl - 1;

                final int logicalStart = i;
                while (i < partitionCount && viewTxReader.getLogicalPartitionTimestamp(viewTxReader.getPartitionTimestampByIndex(i)) == logicalLo) {
                    i++;
                }
                final int logicalEnd = i;

                boolean hasReadOnlyPart = false;
                int logicalCutoff = Integer.MAX_VALUE;
                for (int p = logicalStart; p < logicalEnd; p++) {
                    if (!viewTxReader.isPartitionReadOnly(p)) {
                        continue;
                    }
                    hasReadOnlyPart = true;
                    if (!isCheckingPostTruncateWrites) {
                        logicalCutoff = -1;
                        break;
                    }
                    final long partLo = viewTxReader.getPartitionTimestampByIndex(p);
                    final long partHi = (p + 1 < logicalEnd) ? viewTxReader.getPartitionTimestampByIndex(p + 1) - 1 : logicalHi;
                    final int partCutoff = findLastTruncateBeforeWrite(partLo, partHi, effectiveLastDownstreamTxnIndex);
                    logicalCutoff = Math.min(logicalCutoff, partCutoff);
                    if (logicalCutoff == -1) {
                        break;
                    }
                }

                if (prevLogicalHi == Long.MIN_VALUE) {
                    MatViewRefreshJob.addClusterBarrier(truncateBarriers, logicalLo);
                } else if (prevLogicalHi < logicalLo) {
                    MatViewRefreshJob.addClusterBarrier(truncateBarriers, prevLogicalHi);
                    MatViewRefreshJob.addClusterBarrier(truncateBarriers, logicalLo);
                }
                if (hasReadOnlyPart) {
                    MatViewRefreshJob.addClusterBarrier(truncateBarriers, logicalLo);
                    MatViewRefreshJob.addClusterBarrier(truncateBarriers, logicalHiExcl);

                    if (logicalCutoff == -1) {
                        final int size = truncateKeptIntervals.size();
                        if (size > 0 && logicalLo <= truncateKeptIntervals.getQuick(size - 1) + 1) {
                            assert logicalHi > truncateKeptIntervals.getQuick(size - 1);
                            truncateKeptIntervals.setQuick(size - 1, logicalHi);
                        } else {
                            truncateKeptIntervals.add(logicalLo, logicalHi);
                        }
                    } else if (logicalCutoff < lastTruncateTxnIndex) {
                        partiallyKeptPartitions.add(logicalLo, logicalHi);
                        partiallyKeptPartitions.add(logicalCutoff);
                    }
                }
                prevLogicalHi = logicalHiExcl;
            }
            if (prevLogicalHi != Long.MIN_VALUE) {
                MatViewRefreshJob.addClusterBarrier(truncateBarriers, prevLogicalHi);
            }
        } finally {
            Misc.free(ownedTxReader);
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
            boolean isRowIntervals,
            @Nullable TxReader baseTxReader
    ) {
        try (TransactionLogCursor transactionLogCursor = engine.getTableSequencerAPI().getCursor(tableToken, txnLo)) {
            // We need to load replace range timestamps from WAL-E files, even when we can read min/max timestamps
            // from the transaction log when it's in V2 format.
            tempPath.of(engine.getConfiguration().getDbRoot()).concat(tableToken);
            int rootLen = tempPath.size();
            return loadTransactionDetailsFromWalE(engine, tableToken, tempPath, rootLen, transactionLogCursor, intervals, txnLo, txnHi, isRowIntervals, baseTxReader);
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
            boolean isRowIntervals,
            @Nullable TxReader baseTxReader
    ) {
        txnDetails.clear();

        minTimestamp = Long.MAX_VALUE;
        maxTimestamp = Long.MIN_VALUE;
        hasTruncate = false;
        hasTruncateKeptChanges = false;
        clearRetained(truncateKeptIntervals);
        clearRetained(truncateBarriers);
        partiallyKeptPartitions.clear();
        truncateTxnIndices.clear();
        txnIntervals.clear();
        txnRowIntervals.clear();
        // WalTxnDetails.loadTxns() sorts the transactions by WAL and segment, so the scan reads them out of their
        // sequencer order, and the TRUNCATE cut compares transaction indexes instead of reading order.
        int lastTruncateTxnIndex = -1;
        int lastDownstreamTxnIndex = -1;
        final boolean isTrackingMatViewRows = tableToken.isMatView() && !isRowIntervals;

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
                            // materialized view keeps its read-only logical partitions, see
                            // loadTruncateKeptIntervals() above. DROP / DETACH PARTITION get no cut: the
                            // partition clip keeps a refresh out of the removed range while it stays
                            // removed. ATTACH PARTITION and UPDATE reach the view's cache through the range
                            // tasks of the WAL apply job instead.
                            if (txnType == WalTxnType.TRUNCATE) {
                                hasTruncate = true;
                                truncateTxnIndices.add(txnIndex);
                                lastTruncateTxnIndex = Math.max(lastTruncateTxnIndex, txnIndex);
                            } else if (WalTxnType.isDownstreamType(txnType)) {
                                lastDownstreamTxnIndex = Math.max(lastDownstreamTxnIndex, txnIndex);
                            }
                            continue;
                        }

                        final WalEventCursor.DataInfo dataInfo = walEventCursor.getDataInfo();
                        final long rowMinTs = dataInfo.getMinTimestamp();
                        final long rowMaxTs = dataInfo.getMaxTimestamp();
                        final boolean hasRows = dataInfo.getEndRowID() != dataInfo.getStartRowID();
                        long minTimestamp1 = rowMinTs;
                        long maxTimestamp1 = rowMaxTs;
                        if (!isRowIntervals && dataInfo.getDedupMode() == WAL_DEDUP_MODE_REPLACE_RANGE) {
                            minTimestamp1 = dataInfo.getReplaceRangeTsLow();
                            // Replace range high is exclusive, so we subtract 1 to make it maximum inclusive.
                            maxTimestamp1 = dataInfo.getReplaceRangeTsHi() - 1;
                        } else if (!hasRows) {
                            // No rows, e.g. a REBASE WAL seed: nothing to refresh. Rows only: a replace range
                            // commit that only deletes rows, too.
                            continue;
                        }
                        txnIntervals.add(minTimestamp1, maxTimestamp1);
                        txnIntervals.add(txnIndex);
                        if (isTrackingMatViewRows && hasRows) {
                            txnRowIntervals.add(rowMinTs, rowMaxTs);
                            txnRowIntervals.add(txnIndex);
                        }
                    }
                }

                if (intervals == null) {
                    return true;
                }
                if (hasTruncate) {
                    if (truncateTxnIndices.size() > 1) {
                        truncateTxnIndices.sortGroups(1);
                    }
                    // the scan's first transaction, at index 0, follows txnLo
                    if (!loadTruncateKeptIntervals(
                            engine,
                            tableToken,
                            txnLo + 1 + lastTruncateTxnIndex,
                            txnHi,
                            lastTruncateTxnIndex,
                            lastDownstreamTxnIndex,
                            baseTxReader
                    )) {
                        hasTruncate = false;
                        lastTruncateTxnIndex = -1;
                    }
                }
                if (hasTruncate && truncateKeptIntervals.size() > 0) {
                    // Pre-truncate intervals survive only where they overlap a logical partition kept across every TRUNCATE.
                    for (int i = 0, n = txnIntervals.size(); i < n; i += 3) {
                        if (txnIntervals.getQuick(i + 2) < lastTruncateTxnIndex) {
                            intervals.add(txnIntervals.getQuick(i), txnIntervals.getQuick(i + 1));
                            IntervalUtils.unionInPlace(intervals, intervals.size() - 2);
                        }
                    }
                    if (intervals.size() > 0) {
                        final int divider = intervals.size();
                        intervals.addAll(truncateKeptIntervals);
                        IntervalUtils.intersectInPlace(intervals, divider);
                        if (intervals.size() > 0) {
                            hasTruncateKeptChanges = true;
                        }
                    }
                }
                if (hasTruncate && partiallyKeptPartitions.size() > 0) {
                    for (int p = 0, pn = partiallyKeptPartitions.size(); p < pn; p += 3) {
                        final long partLo = partiallyKeptPartitions.getQuick(p);
                        final long partHi = partiallyKeptPartitions.getQuick(p + 1);
                        final long cutoff = partiallyKeptPartitions.getQuick(p + 2);
                        for (int i = 0, n = txnIntervals.size(); i < n; i += 3) {
                            final long txnIdx = txnIntervals.getQuick(i + 2);
                            if (txnIdx > cutoff && txnIdx < lastTruncateTxnIndex) {
                                final long lo = Math.max(txnIntervals.getQuick(i), partLo);
                                final long hi = Math.min(txnIntervals.getQuick(i + 1), partHi);
                                if (lo <= hi) {
                                    intervals.add(lo, hi);
                                    IntervalUtils.unionInPlace(intervals, intervals.size() - 2);
                                    hasTruncateKeptChanges = true;
                                }
                            }
                        }
                    }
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
            clearRetained(txnIntervals);
            clearRetained(txnRowIntervals);
            partiallyKeptPartitions.clear();
            truncateTxnIndices.clear();
        }
        return true;
    }
}
