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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.wal.seq.TableSequencerAPI;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.FilesFacade;
import io.questdb.std.Misc;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import static io.questdb.cairo.wal.WalUtils.WAL_NAME_BASE;
import static io.questdb.cairo.wal.seq.TableSequencer.NO_TXN;

abstract class WalWriterBase implements AutoCloseable {
    private static final Log LOG = LogFactory.getLog(WalWriterBase.class);

    final CairoConfiguration configuration;
    final WalEventWriter events;
    final FilesFacade ff;
    final int mkDirMode;
    final Path path;
    final int pathRootSize;
    final int pathSize;
    final TableSequencerAPI sequencer;
    final WalDirectoryPolicy walDirectoryPolicy;
    final int walId;
    final int walIdEpoch;
    final WalLocker walLocker;
    final String walName;
    boolean distressed;
    int lastSegmentTxn = -1;
    long lastSeqTxn = NO_TXN;
    int minSegmentLocked = -1;
    boolean open;
    boolean rollSegmentOnNextRow = false;
    int segmentId = -1;
    TableToken tableToken;

    WalWriterBase(
            CairoConfiguration configuration,
            TableToken tableToken,
            TableSequencerAPI tableSequencerAPI,
            WalDirectoryPolicy walDirectoryPolicy,
            WalLocker walLocker
    ) {
        tableSequencerAPI.throwIfDurabilityFailed();
        this.sequencer = tableSequencerAPI;
        this.configuration = configuration;
        this.walDirectoryPolicy = walDirectoryPolicy;
        this.tableToken = tableToken;
        this.walLocker = walLocker;

        mkDirMode = configuration.getMkDirMode();
        ff = configuration.getFilesFacade();
        // Before the ID: an epoch that starts in between outdates this writer too early, never too late.
        walIdEpoch = tableSequencerAPI.getWalIdEpoch();
        walId = tableSequencerAPI.getNextWalId(tableToken);
        walName = WAL_NAME_BASE + walId;
        path = new Path();
        path.of(configuration.getDbRoot());
        pathRootSize = configuration.getDbLogName() == null ? path.size() : 0;
        path.concat(tableToken).concat(walName);
        pathSize = path.size();
        open = true;
        events = new WalEventWriter(configuration);
    }

    public long getLastSeqTxn() {
        return lastSeqTxn;
    }

    public @NotNull TableToken getTableToken() {
        return tableToken;
    }

    public int getSegmentId() {
        return segmentId;
    }

    public int getWalId() {
        return walId;
    }

    public String getWalName() {
        return walName;
    }

    public boolean isDistressed() {
        return distressed;
    }

    public boolean isOpen() {
        return open;
    }

    /**
     * Whether the node was promoted after this writer took its WAL ID, so that the writer commits nothing any more.
     */
    public boolean isWalIdOutdated() {
        return sequencer.isWalIdOutdated(tableToken, walIdEpoch);
    }

    int createSegmentDir(int segmentId) {
        path.trimTo(pathSize);
        path.slash().put(segmentId);
        final int segmentPathLen = path.size();
        if (ff.mkdirs(path.slash(), mkDirMode) != 0) {
            throw CairoException.critical(ff.errno()).put("Cannot create WAL segment directory: ").put(path);
        }
        walDirectoryPolicy.initDirectory(path, tableToken);
        path.trimTo(segmentPathLen);
        return segmentPathLen;
    }

    /**
     * Makes a new segment's entry in {@code wal<N>} durable, and for segment 0 the entry of {@code wal<N>} in the
     * table directory, in the modes that promise durability across a power loss. The writer's first record in the
     * segment names both, so they must survive a power loss by the time it is sequenced. One table directory
     * barrier per writer is enough: later segments add entries to {@code wal<N>}, not to the table directory.
     */
    void fsyncSegmentDirEntries(int commitMode, int newSegmentId) {
        if (CommitMode.isPowerLossDurable(commitMode)) {
            TableUtils.fsyncDirDurable(ff, path.trimTo(pathSize).$());
            if (newSegmentId == 0) {
                final int tableDirLen = pathSize - walName.length() - 1;
                try {
                    TableUtils.fsyncDirDurable(ff, path.trimTo(tableDirLen).$());
                } finally {
                    // $() wrote a NUL over the separator in front of wal<N>, and every other use of `path` extends it
                    // past that point again, so restore the prefix.
                    path.trimTo(tableDirLen).concat(walName);
                }
            }
        }
    }

    void lockWal() {
        walLocker.lockWriter(tableToken, walId, 0);
        minSegmentLocked = 0;
        LOG.debug().$("locked WAL [walId=").$(walId).I$();
    }

    void mkWalDir() {
        final int walDirLength = path.size();
        if (ff.mkdirs(path.slash(), mkDirMode) != 0) {
            throw CairoException.critical(ff.errno()).put("Cannot create WAL directory: ").put(path);
        }
        path.trimTo(walDirLength);
    }

    /**
     * Move the minimum segment lock forward.
     *
     * @return true if the lock was moved, false if the newMinSegmentId is not greater than the current minSegmentLocked
     */
    boolean moveMinSegmentLock(int newSegmentId) {
        if (newSegmentId <= minSegmentLocked) {
            return false;
        }

        walLocker.setWalSegmentMinId(tableToken, walId, newSegmentId);
        minSegmentLocked = newSegmentId;
        return true;
    }

    /**
     * Sequences the writer's last record. It first makes the files the record relies on durable, in the modes that
     * promise it: every record the writer has appended and not flushed, and the segment's own files
     * ({@link #syncSegmentFilesBeforeSequencing(int)}). This method and {@link #nextSeqTxnIfLastTxn} are the only
     * calls a WAL writer makes to sequence a record, so no write path can get a sequencer record ahead of a file it
     * names.
     */
    long nextSeqTxn(long structureVersion, long txnMinTimestamp, long txnMaxTimestamp, long txnRowCount) {
        syncBeforeSequencing();
        discardRecordIfOutdated();
        return sequencer.nextTxn(tableToken, walId, structureVersion, segmentId, lastSegmentTxn, txnMinTimestamp, txnMaxTimestamp, txnRowCount);
    }

    /**
     * Sequences the writer's last record like {@link #nextSeqTxn}, but only while {@code expectedLastTxn} is still
     * the table's latest txn, and returns {@code TableSequencer.FENCE_REJECTED} otherwise. It makes the same files
     * durable first, whichever way the sequencer decides.
     */
    long nextSeqTxnIfLastTxn(long expectedLastTxn, long structureVersion, long txnMinTimestamp, long txnMaxTimestamp, long txnRowCount) {
        syncBeforeSequencing();
        discardRecordIfOutdated();
        return sequencer.nextTxnIfLastTxn(tableToken, expectedLastTxn, walId, structureVersion, segmentId, lastSegmentTxn, txnMinTimestamp, txnMaxTimestamp, txnRowCount);
    }

    void notifySegmentClosure(long oldLastSegmentTxn, int segmentId) {
        if (oldLastSegmentTxn >= 0) {
            sequencer.notifySegmentClosed(tableToken, lastSeqTxn, walId, segmentId);
            LOG.debug().$("notified segment closed [walId=").$(walId)
                    .$(", segmentId=").$(segmentId)
                    .I$();
        } else {
            path.trimTo(pathSize).slash().put(segmentId);
            walDirectoryPolicy.rollbackDirectory(path);
            path.trimTo(pathSize);
        }
    }

    void notifyWalClosure() {
        if (lastSeqTxn != NO_TXN) {
            sequencer.notifyWalClosed(tableToken, lastSeqTxn, walId);
            LOG.debug().$("notified WAL closed [walId=").$(walId).$(", txn=").$(lastSeqTxn).I$();
        }
    }

    @NotNull Throwable recordCloseFailure(@Nullable Throwable closeError, @NotNull Throwable th) {
        if (sequencer.isDataSyncFailureFatal(th)) {
            distressed = true;
            final CairoError fatal = sequencer.poisonOnDataSyncFailure(th);
            return Misc.foldCleanupFailurePreferringError(closeError, fatal != null ? fatal : th);
        }
        return Misc.foldCleanupFailurePreferringError(closeError, th);
    }

    void releaseWalLock() {
        walLocker.unlockWriter(tableToken, walId);
        LOG.debug().$("released WAL lock [walId=").$(walId).I$();
    }

    /**
     * Makes the writer's per-segment files other than the event files durable before {@link #nextSeqTxn} or
     * {@link #nextSeqTxnIfLastTxn} sequences a record in the segment, in the modes that promise durability across a
     * power loss, and does nothing for a file that has not changed since its last flush.
     */
    abstract void syncSegmentFilesBeforeSequencing(int commitMode);

    // Asked right before the sequencer, so that no kind of record and no holder of a writer can miss it. The
    // segment's closure must not count the refused record: a segment without transactions gives up its upload marker.
    private void discardRecordIfOutdated() {
        if (isWalIdOutdated()) {
            lastSegmentTxn--;
            distressed = true;
            throw CairoException.readOnlyAccess();
        }
    }

    private void syncBeforeSequencing() {
        // Local WAL commits keep the configured grade; a replica does not upload them.
        final int commitMode = configuration.getCommitMode();
        events.syncBeforeSequencing(commitMode);
        syncSegmentFilesBeforeSequencing(commitMode);
    }
}
