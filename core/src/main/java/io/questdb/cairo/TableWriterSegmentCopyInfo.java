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

import io.questdb.std.BoolList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;

/**
 * This is a helper class that stores information about segments and transactions
 * that are processed as single transaction block.
 * It is used by {@link TableWriter} and {@link io.questdb.cairo.wal.WalTxnDetails}
 */
public class TableWriterSegmentCopyInfo implements QuietCloseable {
    private final BoolList lastSegmentUse = new BoolList();
    private final IntList seqTxnOrder = new IntList();
    private boolean allDataInOrder;
    private boolean hasSegmentGap;
    private long maxTimestamp = Long.MIN_VALUE;
    private long maxTxnRowCount;
    private long minTimestamp = Long.MAX_VALUE;
    private DirectLongList segments = new DirectLongList(4, MemoryTag.NATIVE_TABLE_WRITER);
    private long startSeqTxn;
    private long totalRows;
    private DirectLongList txns = new DirectLongList(4, MemoryTag.NATIVE_TABLE_WRITER);

    public void addSegment(int walId, int segmentId, long segmentLo, long segmentHi, boolean isLastSegmentUse) {
        assert segmentLo >= 0 && segmentHi >= segmentLo;
        segments.add(walId);
        segments.add(segmentId);
        segments.add(segmentLo);
        segments.add(segmentHi);
        lastSegmentUse.add(isLastSegmentUse);
    }

    public void addTxn(long segmentRowOffset, int relativeSeqTxn, long committedRowsCount, int segmentIndex, long minTimestamp, long maxTimestamp) {
        txns.add(segmentRowOffset);
        txns.add(relativeSeqTxn);
        txns.add(committedRowsCount);
        txns.add(segmentIndex);

        if (seqTxnOrder.size() > 0) {
            seqTxnOrder.set(relativeSeqTxn, (int) (txns.size() / 4 - 1));
        }
        maxTxnRowCount = Math.max(maxTxnRowCount, committedRowsCount);
        totalRows += committedRowsCount;
        this.minTimestamp = Math.min(this.minTimestamp, minTimestamp);
        this.maxTimestamp = Math.max(this.maxTimestamp, maxTimestamp);
    }

    public void clear() {
        segments.clear();
        lastSegmentUse.clear();
        txns.clear();
        seqTxnOrder.clear();
        totalRows = 0;
        maxTxnRowCount = 0;
        startSeqTxn = 0;
        minTimestamp = Long.MAX_VALUE;
        maxTimestamp = Long.MIN_VALUE;
        hasSegmentGap = false;
        allDataInOrder = false;
    }

    @Override
    public void close() {
        segments = Misc.free(segments);
        txns = Misc.free(txns);
    }

    public boolean getAllTxnDataInOrder() {
        return allDataInOrder;
    }

    public int getMappingOrder(long absoluteSeqTxn) {
        return seqTxnOrder.get((int) (absoluteSeqTxn - startSeqTxn));
    }

    public long getMaxTimestamp() {
        return maxTimestamp;
    }

    public long getMaxTxRowCount() {
        return maxTxnRowCount;
    }

    public long getMinTimestamp() {
        return minTimestamp;
    }

    public long getRowHi(int segmentIndex) {
        return segments.get(segmentIndex * 4L + 3);
    }

    public long getRowLo(int segmentIndex) {
        return segments.get(segmentIndex * 4L + 2);
    }

    public int getSegmentCount() {
        return (int) (segments.size() / 4);
    }

    public int getSegmentId(int segmentIndex) {
        return (int) segments.get(segmentIndex * 4L + 1);
    }

    public long getSegmentsAddress() {
        return segments.getAddress();
    }

    public long getStartTxn() {
        return startSeqTxn;
    }

    public long getTotalRows() {
        return totalRows;
    }

    public long getTxnCount() {
        return txns.size() / 4;
    }

    public long getTxnInfoAddress() {
        return txns.getAddress();
    }

    /**
     * Returns the seqTxn of the transaction at {@code txnIndex}, in the order the block's sort enumerates its
     * rows, as its offset from the block's first.
     */
    public int getTxnRelativeSeqTxn(int txnIndex) {
        return (int) txns.get(txnIndex * 4L + 1);
    }

    public long getTxnRowCount(int txnIndex) {
        return txns.get(txnIndex * 4L + 2);
    }

    /**
     * Returns the segment row of the first row of the transaction at {@code txnIndex}.
     */
    public long getTxnSegmentRowOffset(int txnIndex) {
        return txns.get(txnIndex * 4L);
    }

    public int getWalId(int segmentIndex) {
        return (int) segments.get(segmentIndex * 4L);
    }

    public boolean hasSegmentGaps() {
        return hasSegmentGap;
    }

    public void initBlock(long startSeqTxn, int txnCount, boolean hasSymbols) {
        this.startSeqTxn = startSeqTxn;
        if (hasSymbols) {
            seqTxnOrder.setPos(txnCount);
        }
    }

    public boolean isLastSegmentUse(int segmentIndex) {
        return lastSegmentUse.get(segmentIndex);
    }

    public void setAllTxnDataInOrder(boolean allInOrder) {
        this.allDataInOrder = allInOrder;
    }

    public void setSegmentGap(boolean value) {
        hasSegmentGap = value;
    }
}
