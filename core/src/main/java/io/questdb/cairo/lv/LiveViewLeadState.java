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

package io.questdb.cairo.lv;

import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;

/**
 * The rows readers have seen above a live view's flushed point, which no derivation of the view
 * from the applied base may lose, and what the drains learned about base rows they came from.
 * <p>
 * The un-flushed lead itself stays on the instance ({@link LiveViewInstance#getLeadRowCount()}).
 * Beside it this keeps two notes, in BASE space:
 * <ul>
 *     <li>The leads a recovery discarded with the runtime they came from: their top seqTxn and
 *     the timestamp of their lowest row. The refreshes after the recovery derive those rows again
 *     from the base WAL before they publish them, and check the base as they do behind a published
 *     lead until they have stored them.</li>
 *     <li>The highest seqTxn of a commit a drain walked past that can remove base rows: a
 *     structural sequencer entry, or a non-DATA commit such as DROP PARTITION, DETACH PARTITION,
 *     TRUNCATE or SET TTL. The lead holds the output of the commits above the processed
 *     watermark, so one such commit above it may have taken the base rows of a lead row away.</li>
 * </ul>
 * Both notes expire the same way: a note decides nothing once the processed watermark stands at
 * or above its seqTxn, because the view has then stored or replaced every row it covers. Both
 * live in RAM only, as the lead does: a restart starts with no lead, and the drains that build
 * one walk every commit above the watermark again. Mutated and read under the refresh latch.
 */
public class LiveViewLeadState {
    private final LiveViewInstance instance;
    private long discardedLowTs = Long.MAX_VALUE;
    private long discardedSeqTxn = Numbers.LONG_NULL;
    private long removingCommitSeqTxn = Numbers.LONG_NULL;

    LiveViewLeadState(LiveViewInstance instance) {
        this.instance = instance;
    }

    /**
     * Discards the un-flushed lead with the runtime it was derived from and notes it, so the
     * refreshes that derive its rows again check the base as they do behind a published lead. A
     * lead discarded before the refreshes stored the previous one again extends that note.
     */
    public void discard() {
        final long leadRows = instance.getLeadRowCount();
        if (leadRows > 0) {
            final long leadSeqTxn = instance.getRefreshedUpToSeqTxn();
            final long leadLowTs = getPublishedLeadLowTs(leadRows);
            if (isDiscardPending()) {
                discardedLowTs = Math.min(discardedLowTs, leadLowTs);
                discardedSeqTxn = Math.max(discardedSeqTxn, leadSeqTxn);
            } else {
                discardedLowTs = leadLowTs;
                discardedSeqTxn = leadSeqTxn;
            }
            instance.setLeadRowCount(0);
        }
    }

    /**
     * {@link #discard()}, recording in {@code undo} what {@link #restoreIfUnchanged} needs to put
     * the lead back.
     *
     * @param viewTxnTracker the tracker of the view's own sequencer
     */
    public void discard(Discard undo, SeqTxnTracker viewTxnTracker) {
        undo.leadRows = instance.getLeadRowCount();
        undo.processedSeqTxn = instance.getLastProcessedSeqTxn();
        undo.viewTxnTracker = viewTxnTracker;
        undo.viewSeqTxn = viewTxnTracker.getSeqTxn();
        discard();
    }

    /**
     * @return the top seqTxn of the discarded leads the view has not stored again, or
     * {@link Numbers#LONG_NULL} when there are none
     */
    public long getDiscardedSeqTxn() {
        return isDiscardPending() ? discardedSeqTxn : Numbers.LONG_NULL;
    }

    /**
     * @return the timestamp of the lowest row readers have seen above the flushed point, of the
     * published lead or of a discarded lead the view has not stored again, or
     * {@link Long#MAX_VALUE} when there is none. Reads the published slot's own timestamp index,
     * so it answers while the compiled plan is freed.
     */
    public long getServedLowTs() {
        final long leadRows = instance.getLeadRowCount();
        final long leadLowTs = leadRows > 0 ? getPublishedLeadLowTs(leadRows) : Long.MAX_VALUE;
        return isDiscardPending() ? Math.min(leadLowTs, discardedLowTs) : leadLowTs;
    }

    /**
     * Whether readers have seen rows the view's table does not hold yet, which a derivation from
     * the applied base of the commits above {@code fromSeqTxn} would replace: the published lead,
     * or a discarded lead whose commits reach above {@code fromSeqTxn}, which a lead drain from
     * there derives and publishes again.
     */
    public boolean hasUnflushedServedRows(long fromSeqTxn) {
        return instance.getLeadRowCount() > 0 || getDiscardedSeqTxn() > fromSeqTxn;
    }

    /**
     * Whether a drain walked past a commit above the processed watermark that can remove base
     * rows ({@link #noteRemovingCommit}).
     */
    public boolean hasWalkedRemovingCommit() {
        return removingCommitSeqTxn > instance.getLastProcessedSeqTxn();
    }

    /**
     * Notes a commit a drain walked past that can remove base rows.
     */
    public void noteRemovingCommit(long seqTxn) {
        // LONG_NULL is Long.MIN_VALUE, so the first commit takes the max as well.
        removingCommitSeqTxn = Math.max(removingCommitSeqTxn, seqTxn);
    }

    /**
     * Puts back the lead {@link #discard(Discard, SeqTxnTracker)} discarded when nothing the lead
     * covers has moved since: the published slot still serves exactly its rows, the tier is not
     * stale, no repair parked, and neither the processed watermark nor the view's sequencer moved,
     * so nothing stored overlaps the lead. Otherwise the lead stays discarded. The discard's note
     * stays either way; it covers the rows the lead holds.
     */
    public void restoreIfUnchanged(Discard undo) {
        if (undo.leadRows == 0) {
            return;
        }
        final LiveViewInMemoryTier tier = instance.getInMemoryTier();
        if (tier.getSlot(tier.getPublishedIdx()).leadRowCount() == undo.leadRows
                && !instance.isTierStale()
                && instance.getSuspendedRepair() == null
                && instance.getLastProcessedSeqTxn() == undo.processedSeqTxn
                && undo.viewTxnTracker.getSeqTxn() == undo.viewSeqTxn) {
            instance.setLeadRowCount(undo.leadRows);
        }
    }

    private long getPublishedLeadLowTs(long leadRows) {
        final LiveViewInMemoryTier tier = instance.getInMemoryTier();
        final LiveViewInMemoryBuffer slot = tier.getSlot(tier.getPublishedIdx());
        return slot.getTimestamp(slot.rowCount() - leadRows, slot.getTimestampColumnIndex());
    }

    private boolean isDiscardPending() {
        return discardedSeqTxn > instance.getLastProcessedSeqTxn();
    }

    /**
     * What {@link #discard(Discard, SeqTxnTracker)} found, for {@link #restoreIfUnchanged}.
     * Holds no lead until a discard fills it.
     */
    public static class Discard implements Mutable {
        private long leadRows;
        private long processedSeqTxn;
        private long viewSeqTxn;
        private SeqTxnTracker viewTxnTracker;

        @Override
        public void clear() {
            leadRows = 0;
            viewTxnTracker = null;
        }
    }
}
