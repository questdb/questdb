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

package io.questdb.cairo.wal;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.cairo.wal.seq.TableSequencerAPI;
import io.questdb.mp.SynchronizedJob;
import io.questdb.std.FilesFacade;
import io.questdb.std.Misc;
import io.questdb.std.ObjHashSet;
import io.questdb.std.QuietCloseable;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.NotNull;

public class CheckWalTransactionsJob extends SynchronizedJob implements QuietCloseable {
    private final long checkInterval;
    private final TableSequencerAPI.TableSequencerCallback checkNotifyOutstandingTxnInWalRef;
    private final CharSequence dbRoot;
    private final CairoEngine engine;
    private final FilesFacade ff;
    private final MillisecondClock millisecondClock;
    private final long minScanInterval;
    private final long spinLockTimeout;
    private final ObjHashSet<TableToken> tableTokenBucket = new ObjHashSet<>();
    // Empty list means that all tables should be checked.
    private final TxReader txReader;
    private long lastProcessedCount = 0;
    private long lastRunMs;
    private long lastScanMs;
    private boolean notificationQueueIsFull = false;
    private Path threadLocalPath;

    public CheckWalTransactionsJob(CairoEngine engine) {
        this.engine = engine;
        this.ff = engine.getConfiguration().getFilesFacade();
        txReader = new TxReader(engine.getConfiguration().getFilesFacade());
        dbRoot = engine.getConfiguration().getDbRoot();
        millisecondClock = engine.getConfiguration().getMillisecondClock();
        spinLockTimeout = engine.getConfiguration().getSpinLockTimeout();
        checkNotifyOutstandingTxnInWalRef = (tableId, token, txn, packStartTxn) -> checkNotifyOutstandingTxnInWal(token, txn, packStartTxn);
        checkInterval = engine.getConfiguration().getSequencerCheckInterval();
        minScanInterval = engine.getConfiguration().getSequencerCheckMinInterval();
        lastRunMs = millisecondClock.getTicks();
        lastScanMs = lastRunMs - minScanInterval;
    }

    @Override
    public void close() {
        Misc.free(txReader);
    }

    private void checkMissingWalTransactions() {
        threadLocalPath = Path.PATH.get().of(dbRoot);
        engine.getTableSequencerAPI().forAllWalTables(tableTokenBucket, true, checkNotifyOutstandingTxnInWalRef);
    }

    protected void checkNotifyOutstandingTxnInWal(@NotNull TableToken tableToken, long seqTxn, long packStartTxn) {
        if (notificationQueueIsFull) {
            return;
        }

        if (
                seqTxn < 0 && TableUtils.exists(
                        ff,
                        threadLocalPath,
                        dbRoot,
                        tableToken.getDirName()
                ) == TableUtils.TABLE_EXISTS
        ) {
            // Dropped table
            notificationQueueIsFull = !engine.notifyWalTxnCommitted(tableToken);
        } else {
            if (engine.getTableSequencerAPI().isTxnTrackerInitialised(tableToken)) {
                if (engine.getTableSequencerAPI().notifyOnCheck(tableToken, seqTxn) || isOpenDeltaTableSwitchPending(tableToken, seqTxn)) {
                    notificationQueueIsFull = !engine.notifyWalTxnCommitted(tableToken);
                }
            } else {
                LPSZ txnPath = threadLocalPath.trimTo(dbRoot.length()).concat(tableToken).concat(TableUtils.TXN_FILE_NAME).$();
                if (ff.exists(txnPath)) {
                    // only seqTxn is read, so _meta is not needed: it may be missing until the writer repairs it
                    try (TxReader txReader = this.txReader.ofRO(txnPath, ColumnType.TIMESTAMP, PartitionBy.NONE)) {
                        TableUtils.safeReadTxn(this.txReader, millisecondClock, spinLockTimeout);
                        if (engine.getTableSequencerAPI().initTxnTracker(tableToken, txReader.getSeqTxn(), seqTxn)
                                || isInterruptedDeltaTableSwitch(tableToken, seqTxn, packStartTxn)) {
                            notificationQueueIsFull = !engine.notifyWalTxnCommitted(tableToken);
                        }
                    } catch (CairoException e) {
                        if (!e.isFileCannotRead()) {
                            throw e;
                        } // race, table is dropped, ApplyWal2TableJob is already deleting the files
                    }
                } // else table is dropped, ApplyWal2TableJob already is deleting the files
            }
        }
    }

    @Override
    public boolean runSerially() {
        long unpublishedWalTxnCount = engine.getUnpublishedWalTxnCount();
        if (unpublishedWalTxnCount == lastProcessedCount || notificationQueueIsFull) {
            // when notification queue was full last run, re-evaluate tables after a timeout
            final long t = millisecondClock.getTicks();
            if (lastRunMs + checkInterval < t) {
                lastRunMs = t;
                notificationQueueIsFull = !republishNotificationsFromTrackers();
            }
            return false;
        }
        // The scan below reads every table off disk, and a moved counter alone used to start one on the
        // very next poll. Under load the counter moves constantly, so it ran back to back. A skipped scan
        // leaves lastProcessedCount where it is, so this defers the work rather than dropping it.
        final long now = millisecondClock.getTicks();
        if (now - lastScanMs < minScanInterval) {
            return false;
        }
        lastScanMs = now;
        checkMissingWalTransactions();
        lastProcessedCount = unpublishedWalTxnCount;
        return !notificationQueueIsFull;
    }

    /**
     * The first scan after a restart finds a Delta switch interrupted after the table committed it but before the
     * table became Delta. An open sequencer knows its switch; of the closed ones, only a non-Delta table whose
     * header carries a pack boundary had a SWITCH accepted, so only its sequencer is opened.
     */
    private boolean isInterruptedDeltaTableSwitch(TableToken tableToken, long seqTxn, long packStartTxn) {
        final TableSequencerAPI sequencerAPI = engine.getTableSequencerAPI();
        return seqTxn > 0 && !tableToken.isDelta() && !sequencerAPI.isSuspended(tableToken)
                && (sequencerAPI.isDeltaTableSwitchPendingIfOpen(tableToken)
                || packStartTxn != 0 && sequencerAPI.getPendingDeltaTableSwitch(tableToken) > 0);
    }

    /**
     * Later scans read an open sequencer's switch flag without I/O: in-process, the apply job finishes a switch
     * itself, through suspension and RESUME WAL, or a retry that resets the tracker.
     */
    private boolean isOpenDeltaTableSwitchPending(TableToken tableToken, long seqTxn) {
        final TableSequencerAPI sequencerAPI = engine.getTableSequencerAPI();
        return seqTxn > 0 && !tableToken.isDelta() && !sequencerAPI.isSuspended(tableToken)
                && sequencerAPI.isDeltaTableSwitchPendingIfOpen(tableToken);
    }

    private boolean republishNotificationsFromTrackers() {
        engine.getTableTokens(tableTokenBucket, false);
        for (int i = 0, n = tableTokenBucket.size(); i < n; i++) {
            TableToken tableToken = tableTokenBucket.get(i);
            if (engine.isWalApplySuspended(tableToken)) {
                continue;
            }
            SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(tableToken);
            if (!tracker.isSuspended() && (tracker.getWriterTxn() < tracker.getSeqTxn()
                    || tableToken.isWal() && !tableToken.isDelta()
                    && engine.getTableSequencerAPI().isDeltaTableSwitchPendingIfOpen(tableToken))) {
                if (!engine.notifyWalTxnCommitted(tableToken)) {
                    return false;
                }
            }
        }
        return true;
    }
}
