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

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.wal.WalEventCursor;
import io.questdb.cairo.wal.WalEventReader;
import io.questdb.cairo.wal.WalTxnDetails;
import io.questdb.cairo.wal.WalTxnType;
import io.questdb.cairo.wal.seq.TransactionLogCursor;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.QuietCloseable;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.Nullable;

import static io.questdb.cairo.wal.WalUtils.WAL_NAME_BASE;

/**
 * Tells whether a base snapshot may lack a base row that a row readers have seen above a live
 * view's flushed point was derived from ({@link LiveViewLeadState}). A derivation of the view from
 * the applied base over such a snapshot would not derive that row again, and readers would lose
 * it, so the caller stores the served rows first. A false positive costs that flush. A false
 * negative would retract the served rows of the removed base rows instead of freezing them.
 * <p>
 * The served rows hold the output of the base commits above the processed watermark, and the base
 * applies commits in seqTxn order, so only a commit above that watermark can have removed such a
 * row, through its apply at or below the snapshot's seqTxn. Every derivation counts:
 * <ul>
 *     <li>A non-DATA commit above {@code fromSeqTxn} - DROP PARTITION, DETACH PARTITION,
 *     TRUNCATE, SET TTL and any other SQL operation. The walk reads to the end of the sequencer
 *     log, not to the snapshot's seqTxn: the apply skips a DATA commit that a later TRUNCATE or
 *     REPLACE_RANGE commit covers, and the snapshot can stand below that commit.</li>
 *     <li>A RESUME WAL FROM TXN that skipped a commit above the watermark. The base never applies
 *     a skipped commit, so the served rows can hold rows of one the base never held, and a skip
 *     takes them from the view's input as a removal does.</li>
 *     <li>TTL eviction, which the apply of any commit can run. It drops whole partitions, oldest
 *     first, once their end falls the TTL behind the base's maximum timestamp. Every commit that
 *     can lower that maximum is one of the above, so no apply in the window evicted against a
 *     maximum above the snapshot's, and the lowest served row must sit in a partition the TTL has
 *     not expired at that maximum.</li>
 * </ul>
 * {@link Derivation#OUT_OF_ORDER_REPAIR} counts more.
 */
public class LiveViewLeadRemovalCheck implements QuietCloseable {
    private static final Log LOG = LogFactory.getLog(LiveViewLeadRemovalCheck.class);
    private final CairoEngine engine;
    // Its own reader, apart from the drain's: the out-of-order hand-off walks in the middle of a
    // drain whose reader still maps the out-of-order commit's event file. Every walk binds it in a
    // try-with-resources, so no walk leaves an event file mapped.
    private final WalEventReader eventReader;
    private final Path walPath = new Path();

    public LiveViewLeadRemovalCheck(CairoEngine engine) {
        this.engine = engine;
        this.eventReader = new WalEventReader(engine.getConfiguration());
    }

    @Override
    public void close() {
        Misc.free(eventReader);
        Misc.free(walPath);
    }

    /**
     * Whether {@code reader} may lack a base row that a row readers have seen above the flushed
     * point of {@code instance} was derived from, for a derivation of the commits above
     * {@code fromSeqTxn}.
     *
     * @throws CairoException when the walk cannot read a commit's event file
     */
    public boolean isRemovalPossible(LiveViewInstance instance, TableReader reader, long fromSeqTxn, Derivation derivation) {
        final boolean isOutOfOrderRepair = derivation == Derivation.OUT_OF_ORDER_REPAIR;
        final LiveViewLeadState leadState = instance.getLeadState();
        if (isOutOfOrderRepair && leadState.hasWalkedRemovingCommit()) {
            return true;
        }
        final TableToken baseToken = instance.getDefinition().getBaseTableToken();
        if (engine.getTableSequencerAPI().getTxnTracker(baseToken).getWalSkippedUpToSeqTxn() > instance.getLastProcessedSeqTxn()) {
            return true;
        }
        // A WAL table is partitioned, so a TTL applies to it.
        final int ttl = reader.getMetadata().getTtlHoursOrMonths();
        if (ttl != 0) {
            final TxReader txReader = reader.getTxFile();
            if (TableUtils.checkTtl(
                    txReader,
                    ColumnType.getTimestampDriver(instance.getDefinition().getBaseTimestampType()),
                    txReader.getPartitionFloor(leadState.getServedLowTs()),
                    reader.getMaxTimestamp(),
                    ttl
            )) {
                return true;
            }
        }
        try (
                TransactionLogCursor txnCursor = engine.getTableSequencerAPI().getCursor(baseToken, fromSeqTxn);
                WalEventReader eventReader = this.eventReader
        ) {
            while (txnCursor.hasNext()) {
                final int walId = txnCursor.getWalId();
                if (walId <= 0) {
                    if (isOutOfOrderRepair) {
                        return true;
                    }
                    continue;
                }
                walPath.of(engine.getConfiguration().getDbRoot())
                        .concat(baseToken)
                        .concat(WAL_NAME_BASE).put(walId).slash().put(txnCursor.getSegmentId());
                final WalEventCursor eventCursor = WalTxnDetails.openWalEFile(
                        walPath,
                        eventReader,
                        txnCursor.getSegmentTxn(),
                        txnCursor.getTxn()
                );
                if (!WalTxnType.isDataType(eventCursor.getType())
                        || (isOutOfOrderRepair && LiveViewRefreshJob.effectiveReplaceRangeDeleteLo(
                        eventCursor.getDataInfo(),
                        instance.getDefinition().getViewLowerBoundTimestamp()
                ) != Numbers.LONG_NULL)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * {@link #isRemovalPossible} over {@code reader} for an {@link Derivation#APPLIED_BASE}
     * derivation from the processed watermark, answering true where the walk cannot read a
     * commit, as after a base WAL loss: that commit may be a removal, and storing the served rows
     * is the answer that loses no row. A base that does not open answers the other way, see
     * {@link #openBaseOrNull}.
     */
    public boolean isRemovalPossibleOrUnknown(LiveViewInstance instance, TableReader reader) {
        try {
            return isRemovalPossible(instance, reader, instance.getLastProcessedSeqTxn(), Derivation.APPLIED_BASE);
        } catch (CairoException e) {
            LiveViewEvent.LEAD_REMOVAL_CHECK_FAILED.info(LOG)
                    .$("live view could not tell whether its base still holds the rows of its lead, storing the lead [view=")
                    .$safe(instance.getDefinition().getViewName())
                    .$(", msg=").$safe(e.getFlyweightMessage())
                    .$(", errno=").$(e.getErrno())
                    .I$();
            return true;
        }
    }

    /**
     * Opens the base as it stands, for {@link #isRemovalPossibleOrUnknown} ahead of a recovery
     * that replaces the runtime, or returns null where the base does not open, which the caller
     * takes for no removal: the recovery reads the base as well and most likely fails on it too,
     * and a recovery that gets past it leaves the lead to the refreshes after it, which check the
     * base again. The caller owns the reader.
     */
    public @Nullable TableReader openBaseOrNull(LiveViewInstance instance) {
        try {
            return engine.getReader(instance.getDefinition().getBaseTableToken());
        } catch (CairoException e) {
            return null;
        }
    }

    /**
     * What the derivation that asks replaces, which decides what counts as a removal beside the
     * commits every derivation counts.
     */
    public enum Derivation {
        /**
         * A derivation over the applied base that replaces the view from the low end of any
         * REPLACE_RANGE delete band up, where the view follows the base, and reads the base
         * through a plan compiled against it as it stands, or through one a structural entry such
         * as DEDUP ENABLE sent it to. Neither a REPLACE_RANGE band nor a structural entry is a
         * removal for it.
         */
        APPLIED_BASE,
        /**
         * The repair of an out-of-order commit a lead drain meets, which replaces the view from
         * the late row up through the plan the drain ran, and walks from that commit up. The
         * out-of-order commit itself is no removal: one whose REPLACE_RANGE band reaches a row
         * the drain consumed has the repair replace the view from its band's low end up, where
         * the view follows the base. It also counts:
         * <ul>
         *     <li>A removing commit the drain walked past above the watermark, below the
         *     out-of-order commit ({@link LiveViewLeadState#hasWalkedRemovingCommit}).</li>
         *     <li>A REPLACE_RANGE commit above the out-of-order commit whose delete band reaches
         *     into the view, and so can reach below the late row.</li>
         *     <li>A structural entry. None removes a row, but the repair reads the base past the
         *     change through a plan that predates it, faults, and recovers from the applied
         *     base.</li>
         * </ul>
         */
        OUT_OF_ORDER_REPAIR
    }
}
