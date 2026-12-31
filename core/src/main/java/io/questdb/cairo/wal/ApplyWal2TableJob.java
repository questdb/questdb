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

import io.questdb.Telemetry;
import io.questdb.TelemetryEvent;
import io.questdb.TelemetryOrigin;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CairoKeywords;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.ErrorTag;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.file.BlockFileReader;
import io.questdb.cairo.file.BlockFileWriter;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.mv.MatViewRefreshTask;
import io.questdb.cairo.mv.MatViewBackfillValidator;
import io.questdb.cairo.mv.MatViewBareNameGuard;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.mv.MatViewStateReader;
import io.questdb.cairo.mv.MatViewStateStore;
import io.questdb.cairo.pool.RecentWriteTracker;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.wal.seq.SeqTxnTracker;
import io.questdb.cairo.wal.seq.TableMetadataChange;
import io.questdb.cairo.wal.seq.TableMetadataChangeLog;
import io.questdb.cairo.wal.seq.TableSequencerAPI;
import io.questdb.cairo.wal.seq.TableWriterPressureControlImpl;
import io.questdb.cairo.wal.seq.TransactionLogCursor;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.groupby.TimestampSampler;
import io.questdb.griffin.engine.ops.AlterOperation;
import io.questdb.griffin.engine.ops.UpdateOperation;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.log.LogRecord;
import io.questdb.mp.AbstractQueueConsumerJob;
import io.questdb.mp.Job;
import io.questdb.std.Chars;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.ReadOnlyObjList;
import io.questdb.std.Transient;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8s;
import io.questdb.tasks.TelemetryTask;
import io.questdb.tasks.TelemetryWalTask;
import io.questdb.tasks.WalTxnNotificationTask;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.Closeable;

import static io.questdb.TelemetryEvent.*;
import static io.questdb.cairo.ErrorTag.OUT_OF_MEMORY;
import static io.questdb.cairo.ErrorTag.resolveTag;
import static io.questdb.cairo.TableUtils.*;
import static io.questdb.cairo.wal.WalTxnDetails.dedupModeOf;
import static io.questdb.cairo.wal.WalTxnDetails.walTxnTypeOf;
import static io.questdb.cairo.wal.WalTxnType.MAT_VIEW_INVALIDATE;
import static io.questdb.cairo.wal.WalTxnType.*;
import static io.questdb.cairo.wal.WalUtils.*;
import static io.questdb.tasks.TableWriterTask.CMD_ALTER_TABLE;
import static io.questdb.tasks.TableWriterTask.CMD_UPDATE_TABLE;

public class ApplyWal2TableJob extends AbstractQueueConsumerJob<WalTxnNotificationTask> implements Closeable {
    // this field is modified via reflection from tests, via LogFactory.enableGuaranteedLogging
    @SuppressWarnings("FieldMayBeFinal")
    private static Log LOG = LogFactory.getLog(ApplyWal2TableJob.class);
    private final BlockFileWriter blockFileWriter;
    private final CairoConfiguration config;
    private final ObjList<TableToken> dependentViewSink = new ObjList<>();
    private final CairoEngine engine;
    private final MatViewBareNameGuard matViewBareNameGuard;
    // Reader + reusable state reader for the backfill-frontier read-modify-write of the _mv.s
    // state file (preserves the existing refresh state + invalidation reason while bumping the
    // persisted frozen-zone frontier). Lazily allocated on first backfill persist.
    private final BlockFileReader matViewStateBlockReader;
    private final MatViewStateReader matViewStateReader = new MatViewStateReader();
    private final WalMetrics metrics;
    private final MicrosecondClock microClock;
    private final MatViewRefreshTask mvRefreshTask = new MatViewRefreshTask();
    private final OperationExecutor operationExecutor;
    private final int sharedQueryWorkerCount;
    private final long tableTimeQuotaMicros;
    private final Telemetry<TelemetryTask> telemetry;
    private final TelemetryFacade telemetryFacade;
    private final WalEventReader walEventReader;
    private final Telemetry<TelemetryWalTask> walTelemetry;
    private final WalTelemetryFacade walTelemetryFacade;
    private boolean isLastApplyStoppedByDeltaPressure;
    // Set by processWalCommit for the live-view dedup-base signal: true if the just-processed
    // commit's applied state diverges from its raw WAL stream (dedup / skip / non-DATA op).
    // Read once by applyOutstandingWalTransactions right after processWalCommit returns.
    private boolean lastCommitDiverged;
    private long lastAttemptSeqTxn;
    // The last log record that the current run checked for being a SKIP record, Long.MAX_VALUE before it checked any.
    private long lastSkipScanSeqTxn;
    private long lastCommittedRows;
    // The union of the base ranges, inclusive, that the ATTACH PARTITION and UPDATE operations of the current apply
    // batch changed, and the seqTxn of the newest of them; LONG_NULL while the batch has none. The WAL interval scan
    // of a mat view refresh skips these SQL transactions, so the batch queues the range for the dependent views once
    // it commits. A TRUNCATE in the batch clears the range collected before it.
    private long changedRangeHi = Numbers.LONG_NULL;
    private long changedRangeLo = Numbers.LONG_NULL;
    private long changedRangeSeqTxn = Numbers.LONG_NULL;
    // The highest bucket end and frontier anchor of the user backfills that the last reconstructBackfillFrontier() call
    // read on a view without live state, a replica's or a demoted primary's, or Long.MIN_VALUE when it read none. Such
    // a node keeps the backfill records in the view's _mv.s state file alone.
    private long statelessBackfillBucketEnd = Long.MIN_VALUE;
    private long statelessBackfillFrontier = Long.MIN_VALUE;

    public ApplyWal2TableJob(CairoEngine engine, int sharedQueryWorkerCount) {
        super(engine.getMessageBus().getWalTxnNotificationQueue(), engine.getMessageBus().getWalTxnNotificationSubSequence());
        this.engine = engine;
        this.sharedQueryWorkerCount = sharedQueryWorkerCount;
        walTelemetry = engine.getTelemetryWal();
        walTelemetryFacade = walTelemetry.isEnabled() ? this::doStoreWalTelemetry : this::storeWalTelemetryNoop;
        telemetry = engine.getTelemetry();
        telemetryFacade = telemetry.isEnabled() ? this::doStoreTelemetry : this::storeTelemetryNoOp;
        operationExecutor = new OperationExecutor(engine, sharedQueryWorkerCount);
        CairoConfiguration configuration = engine.getConfiguration();
        microClock = configuration.getMicrosecondClock();
        walEventReader = new WalEventReader(configuration);
        metrics = engine.getMetrics().walMetrics();
        tableTimeQuotaMicros = configuration.getWalApplyTableTimeQuota() >= 0 ? configuration.getWalApplyTableTimeQuota() * 1000L : Micros.DAY_MICROS;
        config = engine.getConfiguration();
        blockFileWriter = new BlockFileWriter(config.getFilesFacade(), engine.getResolvedCommitMode());
        matViewStateBlockReader = new BlockFileReader(config);
        matViewBareNameGuard = new MatViewBareNameGuard(engine);
    }

    @Override
    public Job cloneInstance() {
        return new ApplyWal2TableJob(engine, sharedQueryWorkerCount);
    }

    @Override
    public void close() {
        Misc.free(operationExecutor);
        Misc.free(walEventReader);
        Misc.free(blockFileWriter);
        Misc.free(matViewStateBlockReader);
        Misc.free(matViewBareNameGuard);
    }

    @Override
    public void closeInstance() {
        // cloneInstance() mints a fresh job per worker, so the pool frees each
        // instance's native resources through this hook at halt.
        close();
    }

    private static long calculateSkipTransactionCount(
            TableToken tableToken,
            long initialSeqTxn,
            WalTxnDetails walTxnDetails
    ) {
        // Check all future transactions to see if any fully replace this transaction's range or table is truncated.
        // A transaction that RESUME WAL FROM TXN skipped never applies, so it replaces and truncates nothing: it
        // loads as a non-data record, see WalTxnDetails.
        final long lastSeqTxn = walTxnDetails.getLastSeqTxn();
        // Loop-invariant for the whole scan; hoisted out of the inner loop below.
        final boolean isMatView = tableToken.isMatView();

        // Initial loop condition, as if the previous transaction was skipped
        for (long seqTxn = initialSeqTxn; seqTxn < lastSeqTxn; seqTxn++) {
            int walId = walTxnDetails.getWalId(seqTxn);
            // Read the packed type+flags slot once when present: both the txn type and the dedup mode
            // (checked further below) decode from it, mirroring the inner scan. NONE for structural
            // (walId < 1) transactions, which carry no data txn type and short-circuit the data check below.
            long typeAndFlags = walId > 0 ? walTxnDetails.getWalTxnTypeAndFlags(seqTxn) : 0L;
            if (walId < 1 || !isDataType(walTxnTypeOf(typeAndFlags))) {
                // This is not a data transaction
                return seqTxn - initialSeqTxn;
            }

            long txnTsLo = walTxnDetails.getMinTimestamp(seqTxn);
            long txnTsHi = walTxnDetails.getMaxTimestamp(seqTxn) + 1; // Max is inclusive, make txnTsHi exclusive
            if (dedupModeOf(typeAndFlags) == WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE) {
                txnTsLo = walTxnDetails.getReplaceRangeTsLow(seqTxn);
                txnTsHi = walTxnDetails.getReplaceRangeTsHi(seqTxn);
            }

            long firstNonSkippableTxn = Long.MAX_VALUE;
            boolean seqTxnCanBeSkipped = false;

            // Even though it's O(N^2) complexity, the number of transactions we can skip is expected to be
            // small, so the outer loop usually exits after the 1st iteration. It runs longer only when many
            // transactions are skippable: a TRUNCATE ahead (the early return below stops the scan at it), or,
            // for a materialized view, a run of inserts covered by a later REPLACE_RANGE across recorded
            // barriers (the mat-view exemption below keeps scanning past non-data transactions).
            for (long futureSeqTxn = seqTxn + 1; futureSeqTxn <= lastSeqTxn; futureSeqTxn++) {
                int futureWalId = walTxnDetails.getWalId(futureSeqTxn);
                // Read the packed type+flags slot once when present: both the txn type and the dedup mode
                // (checked further below) decode from it, so the dedup check does not re-read the same slot.
                // NONE for structural (walId < 1) transactions, which carry no data txn type; the barrier
                // check below treats them by walId, so the exact value is irrelevant there.
                long futureTypeAndFlags = futureWalId > 0 ? walTxnDetails.getWalTxnTypeAndFlags(futureSeqTxn) : 0L;
                byte futureType = futureWalId > 0 ? walTxnTypeOf(futureTypeAndFlags) : NONE;
                if (futureType == TRUNCATE) {
                    // Truncate fully removes any prior data, no point applying it first. Skip straight to the
                    // truncate, but not past a non-skippable transaction recorded before it. For a regular table
                    // firstNonSkippableTxn stays MAX (we break at the first barrier below before ever reaching a
                    // truncate), so this skips everything up to the truncate. For a mat view we scan past
                    // structural changes (see below), so the clamp prevents skipping past one.
                    return Math.min(firstNonSkippableTxn, futureSeqTxn) - initialSeqTxn;
                }

                if (futureWalId < 1 || !isDataType(futureType)) {
                    // Not a data transaction: either an SQL statement (e.g. an UPDATE that uses existing data)
                    // or a structural change (e.g. a column type conversion). Skipping the data before such a
                    // transaction can diverge across instances - a STRING->SYMBOL conversion builds the column's
                    // symbol map from the rows present at conversion time, so a primary and a replica that
                    // skipped different transactions before it would build different maps. So treat it as a
                    // barrier and stop scanning.
                    //
                    // Materialized views are exempt: a column type conversion cannot run on a mat view, so the
                    // divergence cannot arise, while the optimization is worth keeping - a full mat view refresh
                    // truncates, and materialising the data only to truncate it immediately afterwards is wasted
                    // work. So for a mat view, record the barrier and keep scanning (the original behaviour), so
                    // a later TRUNCATE or covering REPLACE_RANGE can still skip the data before it. An SQL
                    // transaction stays a hard barrier even for a mat view, as it may read existing data.
                    //
                    // This mat-view exemption is safe only because no structural change a mat view takes reads
                    // the rows before it. The structural changes a mat view takes are view ADD COLUMN and DROP
                    // COLUMN (ALTER MATERIALIZED VIEW ... ADD | DROP COLUMN): a new column starts empty behind a
                    // column top, and a dropped column goes without its rows being read, so skipping an insert
                    // across either leaves the same rows as applying it. The one row-order-dependent structural
                    // change, a column type conversion, is rejected on a mat view
                    // (SqlCompilerImpl.checkViewModification), and the column alters that a mat view does permit
                    // (ADD INDEX, DROP INDEX, SYMBOL CAPACITY) are non-structural, so they commit as walId > 0 SQL
                    // transactions and stay hard barriers via the futureType != SQL check below. Making a
                    // row-dependent op structural and allowing it on a mat view would reopen the cross-instance
                    // divergence; WalWriterReplaceRangeTest's testMatViewPermittedColumnAltersStayNonStructural
                    // pins which alters are structural, and testReplaceRangeSkipsInsertAcrossViewColumnChanges
                    // that a skip across view ADD and DROP COLUMN leaves the rows a full apply leaves.
                    if (isMatView && futureType != SQL) {
                        firstNonSkippableTxn = Math.min(firstNonSkippableTxn, futureSeqTxn);
                        continue;
                    }
                    break;
                }

                // If the future transaction is a replace range operation.
                // Exclude REMOTE_DATA: a future REMOTE_DATA replace-range txn may itself be
                // skipped as an already-applied duplicate, so letting it skip earlier txns
                // would silently drop data.
                if (futureType != REMOTE_DATA && dedupModeOf(futureTypeAndFlags) == WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE) {
                    long futureRangeTsLo = walTxnDetails.getReplaceRangeTsLow(futureSeqTxn);
                    long futureRangeTsHi = walTxnDetails.getReplaceRangeTsHi(futureSeqTxn);

                    // Check if the future transaction's replace range fully covers this transaction
                    if (futureRangeTsLo <= txnTsLo && futureRangeTsHi >= txnTsHi) {
                        // Found that seqTxn is fully replaced by a future transaction
                        // Skip it and continue checking further transactions
                        seqTxnCanBeSkipped = true;
                        break;
                    }
                }
            }

            if (!seqTxnCanBeSkipped) {
                return seqTxn - initialSeqTxn;
            }
        }

        return lastSeqTxn - initialSeqTxn;
    }

    private static void cleanDroppedTableDirectory(CairoEngine engine, Path tempPath, TableToken tableToken) {
        // Clean all the files inside table folder name except WAL directories and SEQ_DIR directory
        boolean allClean = true;
        FilesFacade ff = engine.getConfiguration().getFilesFacade();
        tempPath.of(engine.getConfiguration().getDbRoot()).concat(tableToken);
        int rootLen = tempPath.size();

        long p = ff.findFirst(tempPath.$());
        if (p > 0) {
            try {
                do {
                    long pUtf8NameZ = ff.findName(p);
                    int type = ff.findType(p);
                    if (ff.isDirOrSoftLinkDirNoDots(tempPath, rootLen, pUtf8NameZ, type)) {
                        if (!CairoKeywords.isTxnSeq(pUtf8NameZ) && !CairoKeywords.isWal(pUtf8NameZ)) {
                            if (!ff.unlinkOrRemove(tempPath, LOG)) {
                                allClean = false;
                            }
                        }
                    } else if (type == Files.DT_FILE) {
                        tempPath.trimTo(rootLen);
                        tempPath.concat(pUtf8NameZ);

                        // `_rebase_new` / `_rebase_source` must survive this sweep. The replication
                        // uploader stats `_rebase_source` on the OLD dir of an ALTER TABLE ... REBASE WAL
                        // to record it in the index as a rebase SOURCE (high bit on last_txn) rather than
                        // a plain drop, which is what keeps the object-store baseline for the rebased
                        // table. This sweep can get there first: the drop is applied a whole boot later
                        // whenever the rebase itself could not tombstone the dir (its
                        // `removeQuiet(_txn/_meta)` is best-effort and loses to open handles on Windows),
                        // and deleting the marker turns the source into a drop that wipes the replica.
                        // Skipping the entry (rather than bailing out of the sweep) keeps `allClean`
                        // true, so `_txn`/`_meta` are still removed below - WalPurgeJob reclaims the dir,
                        // markers included, only once the table no longer looks like it exists.
                        // The extension's definition files stay too: they say where the table's WAL goes,
                        // which the drop has yet to reach. WalPurgeJob removes them with the directory.
                        if (CairoKeywords.isTxn(pUtf8NameZ)
                                || CairoKeywords.isMeta(pUtf8NameZ)
                                || CairoKeywords.isRebaseMarker(pUtf8NameZ)
                                || matchesWalLock(tempPath)
                                || isDefinitionFile(engine, tempPath, rootLen + 1)) {
                            continue;
                        }

                        allClean &= removeOrLog(tempPath, ff);
                    }
                } while (ff.findNext(p) > 0);

                if (allClean) {
                    // Remove _txn and _meta files when all other files are removed
                    if (!removeOrLog(tempPath.trimTo(rootLen).concat(TableUtils.TXN_FILE_NAME), ff)) {
                        return;
                    }
                    ff.removeQuiet(tempPath.trimTo(rootLen).concat(TableUtils.META_FILE_NAME).$());
                }
            } finally {
                ff.findClose(p);
            }
        }
    }

    // A distressed writer wraps the failure that distressed it in a CairoError; returns that failure
    @Nullable
    private static CairoException findCairoException(Throwable throwable) {
        for (Throwable t = throwable; t != null; t = t.getCause()) {
            if (t instanceof CairoException e) {
                return e;
            }
        }
        return null;
    }

    // The boundary floor that a rewrite of the view's _mv.s carries: the live state's, or none on a view without live
    // state, see persistMatViewBackfillFrontier().
    private static long frozenBoundaryFloor(@Nullable MatViewState state) {
        return state != null ? state.getLastRefreshFrozenBoundaryFloor() : Numbers.LONG_NULL;
    }

    private static int frozenBoundaryLimitHoursOrMonths(@Nullable MatViewState state) {
        return state != null ? state.getLastRefreshFrozenBoundaryLimitHoursOrMonths() : 0;
    }

    // Whether the file name that path holds from nameLo on is one of the extension's definition files
    private static boolean isDefinitionFile(CairoEngine engine, Path path, int nameLo) {
        final ReadOnlyObjList<String> fileNames = engine.getTableDefinitionExtension().getDefinitionFileNames();
        for (int i = 0, n = fileNames.size(); i < n; i++) {
            if (Utf8s.equalsAscii(fileNames.getQuick(i), path, nameLo, path.size())) {
                return true;
            }
        }
        return false;
    }

    private static boolean matchesWalLock(Utf8Sequence name) {
        if (Utf8s.endsWithAscii(name, ".lock")) {
            for (int i = name.size() - ".lock".length() - 1; i > 0; i--) {
                byte b = name.byteAt(i);
                if (b < '0' || b > '9') {
                    return Utf8s.equalsAscii(WAL_NAME_BASE, 0, WAL_NAME_BASE.length(), name, i - WAL_NAME_BASE.length() + 1, i + 1);
                }
            }
        }

        for (int i = 0, n = name.size(); i < n; i++) {
            byte b = name.byteAt(i);
            if (b < '0' || b > '9') {
                return false;
            }
        }
        return true;
    }

    /**
     * Attempts to remove writer from the pool and delete the files. In that order,
     * specifically for windows. Sometimes there is writer in the context of this call.
     * In any case, this method will try to lock the writer and hold the lock until
     * table's files are removed. It takes only a writer the pool already holds; with none
     * there, it locks the pool entry rather than open a writer, because an earlier attempt
     * may have deleted some of the files and a writer cannot open over what is left.
     *
     * @param tableToken table token of the table to be purged
     * @param writer     writer instance if we have one
     * @param engine     the engine, used for its writer pool
     * @param tempPath   path used to check table dir existence
     */
    private static void purgeTableFiles(
            TableToken tableToken,
            @Nullable TableWriter writer,
            CairoEngine engine,
            @Transient Path tempPath
    ) {
        if (engine.lockReadersAndMetadata(tableToken)) {
            TableWriter writerToClose = null;
            boolean isWriterLocked = false;
            try {
                final CairoConfiguration configuration = engine.getConfiguration();
                if (writer == null && TableUtils.exists(configuration.getFilesFacade(), tempPath, configuration.getDbRoot(), tableToken.getDirName()) == TABLE_EXISTS) {
                    if (engine.getWriterId(tableToken) != -1) {
                        // The pool holds a writer, take it to release its files below.
                        try {
                            writer = writerToClose = engine.getWriterUnsafe(tableToken, WAL_2_TABLE_WRITE_REASON);
                        } catch (EntryUnavailableException ex) {
                            // Table is being written to, we cannot destroy it at the moment
                            return;
                        } catch (CairoException ex) {
                            // The pool closed, or the reaper evicted the writer and a new one failed to open:
                            // remove the files without a writer.
                        }
                    } else if (engine.lockTableWriter(tableToken, WAL_2_TABLE_WRITE_REASON) == null) {
                        isWriterLocked = true;
                    } else {
                        // Another thread owns the writer pool entry, or another process holds the table lock:
                        // a later purge removes the files.
                        return;
                    }
                }
                // we want to release files, so that we can remove them, but we do not want
                // the writer to go back to the pool, in case someone else is about to use it.
                if (writer != null) {
                    // Force writer to close all the files.
                    writer.destroy();
                }

                // while holding the writer and essentially the lock on the table,
                // we can remove the files.
                if (engine.notifyDroppedTablePurge(tableToken)) {
                    cleanDroppedTableDirectory(engine, tempPath, tableToken);
                }
            } finally {
                Misc.free(writerToClose);
                if (isWriterLocked) {
                    engine.unlockTableWriter(tableToken);
                }
                engine.unlockReadersAndMetadata(tableToken);
            }
        } else {
            LOG.info().$("table is dropped, waiting to acquire Table Readers lock to delete the table files [table=")
                    .$(tableToken).I$();
        }
    }

    // Records in the view's live state, if any, that its _mv.s state file holds the given backfill records, which can
    // be higher than the state's own: the WAL apply wrote the records of the backfills that applied while a promote
    // loaded the state.
    private static void recordBackfillRecordsPersisted(@Nullable MatViewState state, long frontier, long bucketEnd) {
        if (state != null) {
            state.advanceBackfillFrontier(frontier);
            state.advanceBackfillBucketEnd(bucketEnd);
            state.setPersistedBackfillFrontier(frontier);
            state.setPersistedBackfillBucketEnd(bucketEnd);
        }
    }

    private static boolean removeOrLog(Path path, FilesFacade ff) {
        if (!ff.removeQuiet(path.$())) {
            LOG.info().$("could not remove, will retry [path=").$(path).$(", errno=").$(ff.errno()).I$();
            return false;
        }
        return true;
    }

    /**
     * Iterates over all outstanding transactions in the WAL.
     * Interrupts if time limit is reached or termination is requested.
     * Returns true if it applied all the transactions, and false if it was terminated early
     *
     * @param tableToken        table token
     * @param writer            table writer
     * @param engine            cairo engine
     * @param operationExecutor operation executor
     * @param tempPath          temporary path
     * @param runStatus         run status
     */
    private void applyOutstandingWalTransactions(
            TableToken tableToken,
            TableWriter writer,
            CairoEngine engine,
            OperationExecutor operationExecutor,
            Path tempPath,
            WorkerContext runStatus,
            TableWriterPressureControlImpl pressureControl
    ) {
        final TableSequencerAPI tableSequencerAPI = engine.getTableSequencerAPI();
        // Long-lived, never-evicted per-table home for the live-view dedup-base signal.
        // Recorded per applied batch/op below (never per row); a coupled dedup-base LV
        // reads it to route provably-clean ranges through the raw-WAL path.
        final SeqTxnTracker seqTxnTracker = tableSequencerAPI.getTxnTracker(tableToken);
        boolean isTerminating;
        boolean finishedAll = true;
        long initialSeqTxn = writer.getSeqTxn();
        final long initialAppliedSeqTxn = writer.getAppliedSeqTxn();
        // Every apply batch notifies the dependent mat views with an incremental refresh.
        mvRefreshTask.clear();
        mvRefreshTask.operation = MatViewRefreshTask.INCREMENTAL_REFRESH;
        mvRefreshTask.baseTableToken = writer.getTableToken();
        clearChangedRange();
        // Before anything is applied lazily, match the table's adaptive durable-epoch anchor to the local
        // durability policy: no anchor on a replica, where it would go stale behind purged WAL, and a real one
        // once the node is primary again. A no-op until the policy changes.
        writer.reconcileDurableEpochAnchor();

        try (TransactionLogCursor transactionLogCursor = tableSequencerAPI.getCursor(tableToken, writer.getAppliedSeqTxn())) {
            TableMetadataChangeLog structuralChangeCursor = null;
            // WAL_APPLY tracker for the batch; SQL applied below inherits it. Acquired
            // after the cursor open (so that can't leak it), released in the finally.
            final MemoryTracker memoryTracker = operationExecutor.acquireMemoryTracker(tableToken.getTableId());
            try {
                int iTransaction = 0;
                int totalTransactionCount = 0;
                long rowsAdded = 0;
                long physicalRowsAdded = 0;
                long insertTimespan = 0;

                tempPath.of(engine.getConfiguration().getDbRoot()).concat(tableToken).slash();

                final long timeLimit = microClock.getTicks() + tableTimeQuotaMicros;

                // Populate transactionMeta with timestamps of future transactions
                // to avoid O3 commits by pre-calculating safe to commit timestamp for every commit.
                // The lookahead pre-read is bounded by timeLimit so a huge backlog cannot
                // monopolize the apply worker for arbitrarily long before any commit happens.
                writer.readWalTxnDetails(transactionLogCursor, timeLimit);
                transactionLogCursor.toTop();
                isTerminating = runStatus.isTerminating();
                boolean firstRun = true;

                try {
                    try {
                        WHILE_TRANSACTION_CURSOR:
                        while (!isTerminating && ((finishedAll = microClock.getTicks() <= timeLimit) || firstRun) && transactionLogCursor.hasNext()) {
                            firstRun = false;
                            if (writer.isAdaptiveFormatUpgradeNeeded()) {
                                writer.completeAdaptiveFormatUpgrade();
                            }
                            final long seqTxn = transactionLogCursor.getTxn();
                            if (writer.readWalSkips(transactionLogCursor)) {
                                transactionLogCursor.setPosition(seqTxn - 1);
                                transactionLogCursor.hasNext();
                            }
                            final int walId = transactionLogCursor.getWalId();
                            final int segmentId = transactionLogCursor.getSegmentId();
                            final long segmentTxn = transactionLogCursor.getSegmentTxn();
                            final long commitTimestamp = transactionLogCursor.getCommitTimestamp();

                            lastAttemptSeqTxn = seqTxn;
                            pressureControl.onApplyStart();
                            if (seqTxn != writer.getAppliedSeqTxn() + 1) {
                                throw CairoException.critical(0)
                                        .put("unexpected sequencer transaction, expected ").put(writer.getAppliedSeqTxn() + 1)
                                        .put(" but was ").put(seqTxn);
                            }

                            final long skipEnd = walId == SKIP_WAL_ID
                                    ? seqTxn - 1
                                    : writer.getWalSkipStop(seqTxn, writer.getWalSkipEnd(seqTxn));
                            if (skipEnd >= seqTxn) {
                                // Whatever the transactions are, data, SQL or structural changes, as the primary did
                                // when it recorded the skip.
                                if (writer.hasWalLag()) {
                                    writer.commitWalLag(pressureControl);
                                }
                                seqTxnTracker.recordWalSkip(skipEnd);
                                writer.skipWalTransactions(skipEnd);
                                transactionLogCursor.setPosition(skipEnd);
                                seqTxnTracker.recordApplied(seqTxn, skipEnd, true);
                                iTransaction += (int) (skipEnd - seqTxn + 1);
                                LOG.info().$("skipped transactions of RESUME WAL FROM TXN [table=").$(writer.getTableToken())
                                        .$(", from=").$(seqTxn)
                                        .$(", to=").$(skipEnd)
                                        .I$();
                                isTerminating = runStatus.isTerminating();
                                continue;
                            }

                            switch (walId) {
                                case METADATA_WALID:
                                    // This is metadata change
                                    // to be taken from Sequencer directly
                                    final long newStructureVersion = transactionLogCursor.getStructureVersion();
                                    if (writer.getColumnStructureVersion() != newStructureVersion - 1) {
                                        throw CairoException.critical(0)
                                                .put("unexpected new WAL structure version [walStructure=").put(newStructureVersion)
                                                .put(", tableStructureVersion=").put(writer.getColumnStructureVersion())
                                                .put(']');
                                    }

                                    boolean hasNext;
                                    if (structuralChangeCursor == null || !(hasNext = structuralChangeCursor.hasNext())) {
                                        Misc.free(structuralChangeCursor);
                                        // Re-read the sequencer files to get the metadata change cursor.
                                        structuralChangeCursor = tableSequencerAPI.getMetadataChangeLogSlow(tableToken, newStructureVersion - 1);
                                        hasNext = structuralChangeCursor.hasNext();
                                        if (!hasNext) {
                                            // In very rare cases, when sequencer files are changed externally, we need to reload them here
                                            // to re-read max structure version.
                                            // We cannot do it in the previous call because we need to have sequencer writer lock to reload it.
                                            Misc.free(structuralChangeCursor);
                                            tableSequencerAPI.reload(tableToken);
                                            structuralChangeCursor = tableSequencerAPI.getMetadataChangeLogSlow(tableToken, newStructureVersion - 1);
                                            hasNext = structuralChangeCursor.hasNext();
                                        }
                                    }

                                    if (hasNext) {
                                        final long start = microClock.getTicks();
                                        walTelemetryFacade.store(WAL_TXN_APPLY_START, tableToken, walId, seqTxn, -1L, -1L, start - commitTimestamp, Numbers.LONG_NULL, Numbers.LONG_NULL);
                                        writer.setSeqTxn(seqTxn);
                                        try {
                                            final TableMetadataChange metadataChangeOp = structuralChangeCursor.next();
                                            final boolean hasRemoteAlter = metadataChangeOp instanceof AlterOperation alterOp
                                                    && alterOp.getRemoteSourceTxn() >= 0;
                                            if (hasRemoteAlter) {
                                                final AlterOperation alterOp = (AlterOperation) metadataChangeOp;
                                                writer.stageRemoteSourceTxnCommitAction(
                                                        seqTxn,
                                                        alterOp.getRemoteSourceEpoch(),
                                                        alterOp.getRemoteSourceTxn(),
                                                        Numbers.LONG_NULL
                                                );
                                            }
                                            // A column change under the name of a zero-argument function can switch a
                                            // dependent mat view's bare name between a column and a call. The guard
                                            // publishes such a view's invalidation before the change applies, so no
                                            // refresh whose base reader sees the change compiles the switched reading.
                                            matViewBareNameGuard.beforeColumnChange(writer.getTableToken(), metadataChangeOp, seqTxn);
                                            try {
                                                metadataChangeOp.apply(writer, true);
                                            } finally {
                                                if (hasRemoteAlter) {
                                                    writer.clearPendingPreTxnCommitAction();
                                                }
                                            }
                                            // A view created, or given a new SQL, while the change applied missed the
                                            // guard's check above, and its refreshes may have read the base without
                                            // the change: the guard checks it now that the change is visible.
                                            matViewBareNameGuard.afterColumnChange(writer.getTableToken(), seqTxn);
                                            // No column change invalidates a mat view here: its next refresh that
                                            // recomputes rows compiles its SQL and decides. Live views keep their
                                            // invalidation on a column they read.
                                            final String liveViewInvalidationReason = metadataChangeOp.liveViewInvalidationReason();
                                            if (liveViewInvalidationReason != null) {
                                                // Narrow live-view invalidation: only views that read a
                                                // column missing from the post-change writer metadata
                                                // need to be invalidated.
                                                engine.invalidateLiveViewsForBaseSchemaChange(
                                                        tableToken,
                                                        writer.getMetadata(),
                                                        liveViewInvalidationReason
                                                );
                                            }
                                            if (metadataChangeOp.shouldCompileDependentViews()) {
                                                engine.enqueueCompileView(tableToken);
                                            }
                                        } catch (Throwable th) {
                                            // Don't mark transaction as applied if exception occurred
                                            writer.setSeqTxn(seqTxn - 1);
                                            throw th;
                                        }
                                        walTelemetryFacade.store(WAL_TXN_STRUCTURE_CHANGE_APPLIED, tableToken, walId, seqTxn, -1L, -1L, microClock.getTicks() - start, Numbers.LONG_NULL, Numbers.LONG_NULL);
                                    } else {
                                        // Something messed up in sequencer.
                                        // There is a transaction in WAL but no structure change record.
                                        throw CairoException.critical(0)
                                                .put("could not apply structure change from WAL to table. WAL metadata change does not exist [structureVersion=")
                                                .put(newStructureVersion)
                                                .put(']');
                                    }
                                    break;

                                case DROP_TABLE_WAL_ID:
                                    engine.notifyDropped(tableToken);
                                    purgeTableFiles(tableToken, writer, engine, tempPath);
                                    return;

                                case SKIP_WAL_ID:
                                    if (writer.hasWalLag()) {
                                        writer.commitWalLag(pressureControl);
                                    }
                                    writer.applyWalSkip(
                                            seqTxn,
                                            WalSkips.getSkipFrom(transactionLogCursor),
                                            WalSkips.getSkipTo(transactionLogCursor)
                                    );
                                    seqTxnTracker.recordApplied(seqTxn, seqTxn, false);
                                    iTransaction++;
                                    break;

                                case 0:
                                    throw CairoException.critical(0)
                                            .put("broken table transaction record in sequencer log, walId cannot be 0 [table=")
                                            .put(tableToken).put(", seqTxn=").put(seqTxn).put(']');

                                default:
                                    // Always set full path when using thread static path
                                    final int timestampType = writer.getTimestampType();
                                    operationExecutor.setNowAndFixClock(
                                            ColumnType.getTimestampDriver(timestampType).fromMicros(commitTimestamp),
                                            timestampType
                                    );
                                    tempPath.of(engine.getConfiguration().getDbRoot()).concat(tableToken).slash().putAscii(WAL_NAME_BASE).put(walId).slash().put(segmentId);
                                    final long start = microClock.getTicks();

                                    long lastLoadedTxnDetails = writer.getWalTnxDetails().getLastSeqTxn();
                                    if (seqTxn > lastLoadedTxnDetails || (lastLoadedTxnDetails < seqTxn + writer.getWalTnxDetails().getLookaheadTxnCount()
                                            && (transactionLogCursor.getMaxTxn() > lastLoadedTxnDetails || transactionLogCursor.extend()))
                                    ) {
                                        // Last few transactions left to process from the list
                                        // of observed transactions built upfront in the beginning of the loop.
                                        // The look-ahead txn count is one block's worth of txns when
                                        // cairo.wal.apply.block.size is positive, the configured count otherwise.
                                        // Read more transactions from the sequencer into readWalTxnDetails to continue
                                        writer.readWalTxnDetails(transactionLogCursor, timeLimit);
                                        transactionLogCursor.setPosition(seqTxn);
                                    }

                                    if (writer.getWalSkipEnd(seqTxn) >= seqTxn) {
                                        // The read above found the SKIP record of this transaction.
                                        transactionLogCursor.setPosition(seqTxn - 1);
                                        continue WHILE_TRANSACTION_CURSOR;
                                    }

                                    assert walId == writer.getWalTnxDetails().getWalId(seqTxn);
                                    assert segmentId == writer.getWalTnxDetails().getSegmentId(seqTxn);

                                    final byte walTxnType = writer.getWalTnxDetails().getWalTxnType(seqTxn);
                                    if ((walTxnType == DATA || walTxnType == MAT_VIEW_DATA || walTxnType == REMOTE_DATA)
                                            && !writer.isDeltaWalApplyReady(seqTxn)) {
                                        isLastApplyStoppedByDeltaPressure = true;
                                        finishedAll = false;
                                        break WHILE_TRANSACTION_CURSOR;
                                    }

                                    final int txnCommitted = processWalCommit(
                                            writer,
                                            walId,
                                            segmentId,
                                            tempPath,
                                            segmentTxn,
                                            operationExecutor,
                                            seqTxn,
                                            commitTimestamp,
                                            pressureControl
                                    );
                                    assert txnCommitted != 0;

                                    if (txnCommitted > 0) {
                                        insertTimespan += microClock.getTicks() - start;
                                        rowsAdded += lastCommittedRows;
                                        iTransaction += txnCommitted;
                                        physicalRowsAdded += writer.getPhysicallyWrittenRowsSinceLastCommit();
                                        if (txnCommitted > 1) {
                                            transactionLogCursor.setPosition(writer.getAppliedSeqTxn());
                                        }
                                        // Live-view dedup-base signal: record the durably-applied range
                                        // [seqTxn, appliedSeqTxn] and whether it diverged from raw WAL.
                                        // These seqTxns are committed at this point, so a later apply
                                        // failure in the batch cannot un-apply them (see design 2A.5).
                                        seqTxnTracker.recordApplied(seqTxn, writer.getAppliedSeqTxn(), lastCommitDiverged);
                                    }

                                    isTerminating = runStatus.isTerminating();
                                    if (isTerminating) {
                                        // transaction cursor goes beyond prepared transactionMeta or termination requested. Re-run the loop.
                                        break WHILE_TRANSACTION_CURSOR;
                                    }
                            }
                        }
                    } finally {
                        writer.closeWalSegmentFiles();
                    }
                    totalTransactionCount += iTransaction;

                    // A run that moved nothing, such as a Delta stop on its first transaction, has nothing to commit.
                    if (isTerminating || (!finishedAll
                            && (writer.getSeqTxn() != initialSeqTxn || writer.getAppliedSeqTxn() != initialAppliedSeqTxn))) {
                        writer.commitSeqTxn();
                    }

                    if (writer.isAdaptiveFormatUpgradeNeeded()) {
                        writer.completeAdaptiveFormatUpgrade();
                    }

                    // Save points follow committed batches while this thread still holds the writer. A run
                    // that applies nothing instead takes the idle save point WalPurgeJob asked for, so an idle
                    // request also reclaims the older save-point generation's retention.
                    final boolean idleEpochRequested = seqTxnTracker.consumeIdleEpochRequest();
                    if (totalTransactionCount > 0 || idleEpochRequested) {
                        maybeAdvanceDurableEpoch(tableToken, writer, rowsAdded);
                    }

                    // The apply loop holds the writer across this batch of transactions and never
                    // ticks the command queue itself. Once the batch is applied and its sequencer
                    // txn finalized, drain async writer commands (e.g. storage policy
                    // drop-local, compaction swaps) published while the writer was busy, so they run here
                    // rather than sitting unprocessed until the writer is returned to the pool.
                    // The drain shares the per-table time quota with the apply loop: it gets at most
                    // half of whatever quota is left, so a backlog of expensive commands (each squash
                    // or parquet conversion can take seconds on a wide table) cannot monopolize an
                    // apply worker shared with other WAL tables. Commands left undrained stay queued
                    // for the next tick.
                    // Draining is a side activity: the WAL transactions are already durably committed
                    // above, so a drain failure must not fail WAL apply or suspend the table. Each
                    // command's own failure is reported on its correlation channel inside
                    // processAsyncWriterCommand; this catch only guards the rare infrastructure error
                    // escaping the queue loop. Such an error leaves the writer in an unknown state, so
                    // mark it distressed to force the pool to recreate it on the next acquisition. Only
                    // Exceptions are swallowed here; Errors (OOM, StackOverflow, LinkageError) propagate
                    // to the apply loop's existing failure handling.
                    final long drainNow = microClock.getTicks();
                    final long drainDeadline = drainNow + Math.max(0, (timeLimit - drainNow) / 2);
                    try {
                        writer.tick(false, drainDeadline);
                    } catch (Exception ex) {
                        LOG.error().$("error draining async command queue after WAL apply [table=")
                                .$(writer.getTableToken()).$(", error=").$(ex).I$();
                        writer.markDistressed();
                    }
                } catch (EjectApplyWalException ex) {
                    finishedAll = false;
                }

                finishedAll = finishedAll || (writer.getAppliedSeqTxn() == transactionLogCursor.getMaxTxn() && !transactionLogCursor.hasNext());
                if (totalTransactionCount > 0) {
                    double amplification = rowsAdded > 0 ? Numbers.roundUp(Numbers.roundUp(100.0 * physicalRowsAdded / rowsAdded, 2) / 100.0, 2) : 0;
                    long throughput = rowsAdded * 1000000L / Math.max(1, insertTimespan);
                    LOG.info().$("job ")
                            .$(finishedAll ? "finished" : "ejected")
                            .$(" [table=").$(writer.getTableToken())
                            .$(", seqTxn=").$(writer.getAppliedSeqTxn())
                            .$(", transactions=").$(totalTransactionCount)
                            .$(", rows=").$(rowsAdded)
                            .$(", time=").$(insertTimespan / 1000)
                            .$("ms, rate=").$(throughput)
                            .$("rows/s, ampl=").$(amplification)
                            .I$();
                    engine.getRecentWriteTracker().recordMergeStats(
                            writer.getTableToken(),
                            amplification,
                            throughput,
                            writer.getMinTimestamp(),
                            writer.getMaxTimestamp()
                    );
                }

                if (initialSeqTxn < writer.getSeqTxn()) {
                    // The batch has committed. The range tasks go out in addition to the incremental
                    // notification, and the refresh job handles them in either order.
                    publishChangedRange(writer.getTableToken());
                    engine.notifyMatViewBaseTableCommit(mvRefreshTask, writer.getSeqTxn());
                }
            } catch (Throwable th) {
                // We could have been applying multiple txns, and we failed somewhere in the middle. The writer will
                // be returned to the pool and dirty writes will be rolled back. We have to update the sequencer
                // on the state of the writer and revert any dirty txns that might have advanced.
                try {
                    engine.getTableSequencerAPI().updateWriterTxns(tableToken, writer.getSeqTxn(), writer.getSeqTxn());
                } finally {
                    publishChangedRange(writer.getTableToken());
                }
                throw th;
            } finally {
                operationExecutor.releaseMemoryTracker(memoryTracker);
                Misc.free(structuralChangeCursor);
            }
        }
    }

    /**
     * Takes a durable epoch for {@code tableToken} under ADAPTIVE once the per-table cadence interval has
     * elapsed or the rows applied since the last epoch reach the row cap, whichever comes first. The apply
     * loop calls it right after a batch commits, while it holds the writer. An Exception is logged and the
     * epoch skipped: the batch is already durable in the WAL, so a missed epoch means more WAL to replay on
     * recovery, not data loss. An Error, such as OOM or writer distress, propagates to the apply loop. A data
     * sync failure stops the engine in either case.
     *
     * @param rowsApplied rows applied in this batch, added to the backlog before the gate is evaluated
     */
    private void maybeAdvanceDurableEpoch(TableToken tableToken, TableWriter writer, long rowsApplied) {
        // The writer's own grade, not the raw global mode: a table that has not yet published its adaptive
        // enrolment baseline runs at SYNC and must not fire an epoch until it has.
        if (writer.getEffectiveCommitMode() != CommitMode.ADAPTIVE) {
            return;
        }
        // A replica takes no durable epoch: it keeps its applied state at NOSYNC grade and keeps no rewind
        // anchor. The OSS default policy is ALWAYS_ON; only a live Enterprise replica installs REPLICA_SKIP.
        if (!engine.getLocalDurabilityPolicy().isLocalDurabilityEnabled()) {
            return;
        }
        final SeqTxnTracker tracker = engine.getTableSequencerAPI().getTxnTracker(tableToken);
        // An epoch owed after a change no WAL replay can redo, or a required completion, is taken whatever the cadence.
        final boolean epochOwed = tracker.isDurableEpochOwed() || tracker.isDurableEpochCompletionRequired();
        final long intervalMs = config.getAdaptiveEpochIntervalMs();
        // A negative interval disables adaptive epochs, except an owed one.
        if (intervalMs < 0 && !epochOwed) {
            return;
        }
        // Count this batch's rows before the gate, so they count toward the cap.
        tracker.addRowsSinceEpoch(rowsApplied);
        final long nowMs = microClock.getTicks() / 1000L;
        final long lastEpochTs = tracker.getLastEpochTs();
        final long maxRows = config.getAdaptiveEpochMaxRows();
        // Fire on the first batch (lastEpochTs == 0), once intervalMs has elapsed, or once the applied-row
        // backlog reaches the cap; a backwards clock step counts as elapsed, so it cannot suppress epochs.
        final boolean timeElapsed = lastEpochTs == 0 || nowMs < lastEpochTs || (nowMs - lastEpochTs) >= intervalMs;
        final boolean backlogHit = maxRows > 0 && tracker.getRowsSinceEpoch() >= maxRows;
        if (!timeElapsed && !backlogHit && !epochOwed) {
            return;
        }
        try {
            if (tracker.isDurableEpochCompletionRequired()) {
                // A required completion that failed, e.g. after a Delta catalog initialization, is retried here
                // rather than at the next writer open, which a pooled writer may not see for long.
                writer.completeDurableEpochAfter("owed save point");
            } else {
                advance(writer, nowMs);
            }
        } catch (CairoException e) {
            engine.handleDataSyncFailure(e);
            LOG.error().$("could not advance adaptive durable epoch [table=").$(tableToken)
                    .$(", error=").$(e.getFlyweightMessage()).I$();
        } catch (Throwable th) {
            // Let Errors (OOM / writer distress CairoError) propagate; swallow only Exceptions.
            engine.handleDataSyncFailure(th);
            if (th instanceof Exception) {
                LOG.error().$("could not advance adaptive durable epoch [table=").$(tableToken)
                        .$(", error=").$(th).I$();
            } else {
                throw th;
            }
        }
    }

    /**
     * Delegates to {@link TableWriter#advanceDurableEpoch(long)}, which records a durable, self-consistent cut
     * of the table's materialized state for recovery to land on. The table writer owns the cut so that
     * partition DDL, such as convertPartitionNativeToParquet, can take an epoch at its own txn.
     */
    private void advance(TableWriter writer, long nowMs) {
        writer.advanceDurableEpoch(nowMs);
    }

    private void clearChangedRange() {
        changedRangeLo = Numbers.LONG_NULL;
        changedRangeHi = Numbers.LONG_NULL;
        changedRangeSeqTxn = Numbers.LONG_NULL;
    }

    // Adds the partitions that the SQL transaction just applied attached or rewrote to the batch's changed range.
    private void collectChangedRange(TableWriter writer, long seqTxn) {
        final long partitionTimestampLo = writer.getCommittedChangedPartitionTimestampLo();
        if (partitionTimestampLo == Numbers.LONG_NULL) {
            return;
        }
        final long partitionTimestampHi = writer.getCommittedChangedPartitionTimestampHi();
        writer.clearCommittedChangedPartitionTimestamps();
        final TimestampDriver.TimestampCeilMethod partitionCeilMethod = ColumnType.getTimestampDriver(writer.getTimestampType())
                .getPartitionCeilMethod(writer.getPartitionBy());
        // A WAL table is always partitioned by time.
        assert partitionCeilMethod != null;
        // The ceiling of the highest partition is exclusive, while the range is inclusive.
        final long rangeHi = partitionCeilMethod.ceil(partitionTimestampHi) - 1;
        if (changedRangeSeqTxn == Numbers.LONG_NULL) {
            changedRangeLo = partitionTimestampLo;
            changedRangeHi = rangeHi;
        } else {
            changedRangeLo = Math.min(changedRangeLo, partitionTimestampLo);
            changedRangeHi = Math.max(changedRangeHi, rangeHi);
        }
        changedRangeSeqTxn = seqTxn;
    }

    private void doStoreTelemetry(short event, short origin) {
        TelemetryTask.store(telemetry, origin, event);
    }

    private void doStoreWalTelemetry(short event, TableToken tableToken, int walId, long seqTxn, long rowCount, long physicalRowCount, long latencyUs, long minTimestamp, long maxTimestamp) {
        TelemetryWalTask.store(walTelemetry, event, tableToken.getTableId(), walId, seqTxn, rowCount, physicalRowCount, latencyUs, minTimestamp, maxTimestamp);
    }

    /**
     * @param isOomCounted true when the apply passed its out-of-memory error to the pressure control while it
     *                     held the table writer
     */
    private void handleWalApplyFailure(TableToken tableToken, Throwable throwable, SeqTxnTracker txnTracker, boolean isOomCounted) {
        // Every apply path ends here: a failed data sync that no handler below has seen stops the engine instead
        // of suspending the table, so a resumed apply cannot build on pages the kernel dropped
        engine.handleDataSyncFailure(throwable);

        ErrorTag errorTag;
        String errorMessage;

        if (engine.isTableDropped(tableToken)) {
            // Sometimes we can have SQL exceptions when re-compiling ALTER or UPDATE statements
            // that the table we work on is already dropped. In this case, we can ignore the exception.
            // WARNING: do not treat "table does not exist" same as "table is dropped"
            // table can be renamed, not dropped and deleting table files is not the right thing to do.
            purgeTableFiles(tableToken, null, engine, Path.PATH.get());
            return;
        }

        final CairoException cairoException = findCairoException(throwable);
        if (cairoException != null) {
            if (cairoException.isOutOfMemory()) {
                if (txnTracker != null) {
                    if (!isOomCounted) {
                        txnTracker.getMemPressureControl().onOutOfMemoryWithoutWriter();
                    }
                    if (txnTracker.getMemPressureControl().isReadyToProcess()) {
                        engine.notifyWalTxnRepublisher(tableToken);
                        return;
                    } else {
                        LOG.info().$("high memory pressure, table is backed off from processing WAL transactions [table=")
                                .$(tableToken).I$();
                    }
                }
                errorTag = OUT_OF_MEMORY;
            } else {
                errorTag = resolveTag(cairoException.getErrno());
            }
            errorMessage = cairoException.getFlyweightMessage().toString();
        } else {
            errorTag = ErrorTag.NONE;
            errorMessage = throwable.getMessage();
        }

        try {
            telemetryFacade.store(TelemetryEvent.WAL_APPLY_SUSPEND, TelemetryOrigin.WAL_APPLY);
            LogRecord logRecord = LOG.critical().$("job failed, table suspended [table=").$(tableToken);
            if (lastAttemptSeqTxn > -1) {
                logRecord.$(", seqTxn=").$(lastAttemptSeqTxn);
            }
            // These errors are important, so we want to always log the stacktrace (if we have it).
            logRecord.$(", error=").$(throwable).I$();
            engine.getTableSequencerAPI().suspendTable(tableToken, errorTag, errorMessage);
            engine.getWalListener().tableSuspendedOnApplyFailure(tableToken, errorTag, errorMessage);
            if (lastSkipScanSeqTxn != Long.MAX_VALUE) {
                engine.getTableSequencerAPI().getTxnTracker(tableToken).setSkipScanSeqTxn(lastSkipScanSeqTxn);
                // A SKIP record of the failed transaction can have arrived since the run looked for one.
                engine.getTableSequencerAPI().resumeTableIfSkipRecorded(tableToken);
            }
        } catch (CairoException e) {
            LOG.critical().$("could not suspend table [table=").$(tableToken)
                    .$(", error=").$safe(e.getFlyweightMessage())
                    .I$();
        }
    }

    private int processWalCommit(
            TableWriter writer,
            int walId,
            int segmentId,
            @Transient Path walPath,
            long segmentTxn,
            OperationExecutor operationExecutor,
            long seqTxn,
            long commitTimestamp,
            TableWriterPressureControl pressureControl
    ) {
        WalTxnDetails txnDetails = writer.getWalTnxDetails();
        final byte walTxnType = txnDetails.getWalTxnType(seqTxn);
        final long start = microClock.getTicks();

        // Reset per iteration: branches that don't internally reset (skip, no-op SQL, mat view
        // invalidate, view def, truncate) would otherwise re-read the prior iter's count.
        writer.resetWalApplyCounters();

        // Dedup-base signal default: a non-DATA op (TRUNCATE / DROP PARTITION / TTL via SQL,
        // view/mat-view maintenance) removes or replaces applied rows the raw WAL append would
        // keep, so it diverges. The DATA branch refines this to the precise skip/dedup outcome.
        lastCommitDiverged = true;

        switch (walTxnType) {
            case DATA:
            case MAT_VIEW_DATA:
            case LIVE_VIEW_DATA:
            case REMOTE_DATA:
                TableToken tableToken = writer.getTableToken();
                final boolean isDuplicateRemoteTxn = walTxnType == REMOTE_DATA
                        && engine.getTableDefinitionExtension().isRemoteSourceTxnAlreadyApplied(
                        tableToken,
                        writer.getCommittedSeqTxn(),
                        txnDetails.getMatViewRefreshTimestamp(seqTxn),
                        txnDetails.getMatViewRefreshTxn(seqTxn)
                );
                walTelemetryFacade.store(WAL_TXN_APPLY_START, tableToken, walId, seqTxn, -1L, -1L, start - commitTimestamp, txnDetails.getMinTimestamp(seqTxn), txnDetails.getMaxTimestamp(seqTxn));
                if (walTxnType == DATA && tableToken.isMatView() && txnDetails.getDedupMode(seqTxn) == WAL_DEDUP_MODE_DEFAULT) {
                    // Durability ordering for the backfill frontier (frozen zone): derive it from the
                    // contiguous run of pending user-backfill txns and persist it to _mv.s BEFORE the data
                    // commit seals them, so the frontier lands on disk no later than the data it protects.
                    // A post-commit-only persist leaves a window where a crash after the data commit but
                    // before the state write loses the frontier -- the txn is already applied, so a restart
                    // never re-runs reconstruct for it, and a later max(base_ts) retreat could then wipe a
                    // (pre-first-refresh) backfill. Persisting first degrades that window to harmless
                    // over-protection (frontier durable ahead of the data it guards).
                    //
                    // Stop at the first txn that is not DATA with WAL_DEDUP_MODE_DEFAULT:
                    // commitWalInsertTransactions never crosses a non-data txn (SQL, MAT_VIEW_DEFINITION,
                    // TRUNCATE, structural NONE) or a non-default dedup txn (MAT_VIEW_DATA, DATA +
                    // REPLACE_RANGE), and scanning past an unapplied SQL SET REFRESH LIMIT shrink would
                    // compute a post-shrink backfill's anchor under the stale pre-ALTER limit and lock that
                    // inflated frontier into _mv.s via monotonic max. Within the contiguous DATA + default
                    // run, every txn shares the active MatViewDefinition and is durable in the WAL, and
                    // advanceBackfillFrontier is a monotonic CAS-max.
                    long toSeqTxn = seqTxn;
                    final long lastSeqTxn = txnDetails.getLastSeqTxn();
                    while (toSeqTxn < lastSeqTxn) {
                        final long next = toSeqTxn + 1;
                        if (txnDetails.getWalTxnType(next) != DATA || txnDetails.getDedupMode(next) != WAL_DEDUP_MODE_DEFAULT) {
                            break;
                        }
                        toSeqTxn = next;
                    }
                    reconstructBackfillFrontier(tableToken, txnDetails, seqTxn, toSeqTxn);
                    persistMatViewBackfillFrontier(tableToken);
                }
                boolean skipped = false;
                if (isDuplicateRemoteTxn) {
                    if (writer.hasWalLag()) {
                        writer.commitWalLag(pressureControl);
                    }
                    skipped = writer.trySkipWalTransactions(seqTxn, 1);
                    assert skipped;
                } else {
                    long skipTxnCount = 0;
                    // A transaction into a Delta-active partition is never skipped, so the O(pending) scan would be wasted.
                    if (!writer.walTxnRangeOverlapsDeltaActivePartition(seqTxn, seqTxn)) {
                        skipTxnCount = calculateSkipTransactionCount(tableToken, seqTxn, txnDetails);
                        if (skipTxnCount > 0 && writer.walTxnRangeOverlapsDeltaActivePartition(seqTxn, seqTxn + skipTxnCount)) {
                            skipTxnCount = 0;
                        }
                    }
                    // Ask TableWriter to skip applying transactions entirely when possible
                    if (skipTxnCount > 0) {
                        skipped = writer.trySkipWalTransactions(seqTxn, skipTxnCount);
                    }
                }

                // Cannot skip, possibly there are rows in LAG that need to be committed
                if (!skipped) {
                    writer.commitWalInsertTransactions(
                            walPath,
                            seqTxn,
                            pressureControl,
                            commitTimestamp
                    );
                }

                final long latency = microClock.getTicks() - start;
                long totalPhysicalRowCount = writer.getPhysicallyWrittenRowsSinceLastCommit();
                long lastCommittedSeqTxn = writer.getAppliedSeqTxn();
                // a writer that dropped its WAL lag applies the lag's transactions again; their rows left the
                // pending WAL row count when they first entered the lag
                final RecentWriteTracker.WriteStats writeStats = engine.getRecentWriteTracker().getWriteStats(tableToken);
                final long pendingFloorSeqTxn = writeStats != null ? writeStats.getFloorSeqTxn() : 0;
                long pendingRowsProcessed = 0;
                lastCommittedRows = 0;
                for (long s = seqTxn; s <= lastCommittedSeqTxn; s++) {
                    long walRowCount = txnDetails.getSegmentRowHi(s) - txnDetails.getSegmentRowLo(s);
                    long commitPhRowCount = s == lastCommittedSeqTxn ? totalPhysicalRowCount : 0;
                    metrics.addApplyRowsWritten(walRowCount, commitPhRowCount, latency);
                    walTelemetryFacade.store(WAL_TXN_DATA_APPLIED, writer.getTableToken(), walId, s, walRowCount, commitPhRowCount, latency, txnDetails.getMinTimestamp(s), txnDetails.getMaxTimestamp(s));
                    if (!isDuplicateRemoteTxn) {
                        lastCommittedRows += walRowCount;
                    }
                    if (s > pendingFloorSeqTxn) {
                        pendingRowsProcessed += walRowCount;
                    }
                }

                // Decrement pending WAL row count and track dedup after successful processing
                final long dedupRowsRemoved = writer.getDedupRowsRemovedSinceLastCommit();
                engine.getRecentWriteTracker().recordWalProcessed(writer.getTableToken(), lastCommittedSeqTxn, pendingRowsProcessed, dedupRowsRemoved);
                // Dedup-base signal: a DATA batch matches its raw WAL stream only if it skipped
                // nothing (a skipped DATA commit's rows never materialise), deduped nothing
                // (a dedup replaced/removed a row the raw append would keep) and expired nothing
                // (the commit's own housekeeping runs enforceTtl, which drops whole partitions
                // the raw stream still carries). Any of the three diverges.
                lastCommitDiverged = skipped || dedupRowsRemoved > 0 || writer.hasTtlEvictedPartitionsSinceLastCommit();

                if (writer.getTableToken().isMatView()) {
                    final TableToken token = writer.getTableToken();
                    // Reconstruct the backfill frontier from any user-backfill txns just applied.
                    // The validator advances the in-memory frontier only on the commit path
                    // (WalWriter.commit0), which never runs during WAL replay after a crash or on a
                    // replica applying replicated backfills. Deriving it here from the applied txns
                    // makes the frontier a deterministic function of the WAL, so it survives both.
                    reconstructBackfillFrontier(token, txnDetails, seqTxn, lastCommittedSeqTxn);
                    boolean refreshStateWritten = false;
                    for (long s = lastCommittedSeqTxn; s >= seqTxn; s--) {
                        byte txnType = txnDetails.getWalTxnType(s);
                        if (txnType == MAT_VIEW_DATA) {
                            try {
                                final Path path = Path.PATH2.get();
                                path.of(engine.getConfiguration().getDbRoot()).concat(token);
                                final MatViewState state = engine.getMatViewStateStore().getViewState(token);
                                // A data commit carries no base table id and no backfill records, so the rewrite
                                // keeps the ones the state file holds, see readMatViewStateFile().
                                readMatViewStateFile(path, token);
                                final long backfillFrontier = carriedBackfillFrontier(state, statelessBackfillFrontier);
                                final long backfillBucketEnd = carriedBackfillBucketEnd(state, statelessBackfillBucketEnd);
                                updateMatViewRefreshState(
                                        path,
                                        txnDetails.getMatViewRefreshTxn(s),
                                        txnDetails.getMatViewRefreshTimestamp(s),
                                        false,
                                        null,
                                        txnDetails.getMatViewPeriodHi(s),
                                        // Mat view data commit means that cached intervals were applied and should be evicted.
                                        null,
                                        -1,
                                        backfillFrontier,
                                        frozenBoundaryFloor(state),
                                        frozenBoundaryLimitHoursOrMonths(state),
                                        backfillBucketEnd,
                                        matViewStateReader.getBaseTableId(),
                                        // A data commit makes the view valid, which drops the backlog-lost marker
                                        // along with the cached intervals.
                                        null
                                );
                                recordBackfillRecordsPersisted(state, backfillFrontier, backfillBucketEnd);
                                refreshStateWritten = true;
                            } catch (CairoException e) {
                                engine.handleDataSyncFailure(e);
                                LOG.error().$("could not update state for materialized view [view=").$(writer.getTableToken())
                                        .$(", msg=").$safe(e.getFlyweightMessage())
                                        .$(", errno=").$(e.getErrno())
                                        .I$();
                            }
                            break; // we've found the latest mat view state, not need to check earlier transactions
                        }
                    }
                    if (!refreshStateWritten) {
                        // No refresh state landed in this batch. If a user backfill (plain DATA txn)
                        // advanced the frozen-zone frontier, persist it so it survives a restart --
                        // the only place a pre-first-refresh backfill becomes durable.
                        try {
                            persistMatViewBackfillFrontier(token);
                        } catch (CairoException e) {
                            LOG.error().$("could not persist backfill frontier for materialized view [view=").$(token)
                                    .$(", msg=").$safe(e.getFlyweightMessage())
                                    .$(", errno=").$(e.getErrno())
                                    .I$();
                        }
                    }
                    // Pass writer.getSeqTxn() (never writer.getAppliedSeqTxn()) so walAppliedSeqTxn never
                    // advances past uncommitted WAL LAG that a later failure in this batch can discard.
                    if (recordMatViewWalApplied(token, writer.getSeqTxn())) {
                        redeliverParkedMatViewWork(token);
                    }
                }
                // The lvConsumedSeqTxn advance for LV tokens lives in LiveViewRefreshJob, which
                // runs the inline apply immediately after applyWalDirect returns and amortises a
                // reusable BlockFileWriter + Path across FLUSH cycles. Under symmetric local refresh
                // every node (primary or replica) runs that refresh-enabled worker and owns its own
                // LV state, so doRun drops LV notifications and this global apply job never advances
                // LV state itself; LV WAL is never replicated either.

                return (int) (lastCommittedSeqTxn - seqTxn + 1);
            case SQL:
                try (WalEventReader eventReader = walEventReader) {
                    final WalEventCursor walEventCursor = eventReader.of(walPath, segmentTxn);
                    final WalEventCursor.SqlInfo sqlInfo = walEventCursor.getSqlInfo();
                    walTelemetryFacade.store(WAL_TXN_APPLY_START, writer.getTableToken(), walId, seqTxn, -1L, -1L, start - commitTimestamp, Numbers.LONG_NULL, Numbers.LONG_NULL);
                    writer.clearCommittedChangedPartitionTimestamps();
                    try {
                        processWalSql(writer, sqlInfo, operationExecutor, seqTxn);
                    } finally {
                        // An ATTACH PARTITION or an UPDATE that published a _txn commit records the partitions it
                        // changed, including a partial ATTACH or a post-commit failure inside TableWriter.
                        collectChangedRange(writer, seqTxn);
                    }
                    if (writer.getTableToken().isMatView()) {
                        // The ALTER applied, was tolerated or was skipped for good, and a SET REFRESH LIMIT replaced
                        // the view's definition already. Record it and wake any refresh waiting on the WAL barrier
                        // before the next transaction, which can change the limit again or fail.
                        if (recordMatViewWalApplied(writer.getTableToken(), seqTxn)) {
                            redeliverParkedMatViewWork(writer.getTableToken());
                        }
                    }
                    walTelemetryFacade.store(WAL_TXN_SQL_APPLIED, writer.getTableToken(), walId, seqTxn, -1L, -1L, microClock.getTicks() - start, Numbers.LONG_NULL, Numbers.LONG_NULL);
                    lastCommittedRows = 0;
                    return 1;
                }
            case TRUNCATE:
                // Freeze-and-continue keeps live views valid across a plain base TRUNCATE: it
                // retires settled data the view already consumed, and a live view is a
                // forward-computed row stream, not a re-derivable aggregate.
                //
                // A mat view is derived, so a TRUNCATE of one is never data retirement - it is the
                // rebuild half of a full refresh. A live view on it would walk past the TRUNCATE and
                // treat the re-materialised rows as fresh appends, emitting them twice while its
                // accumulators still carry pre-rebuild state (a bounded frame keeps the deleted rows
                // in its ring). Invalidate instead; the operator recreates the view.
                //
                // Runs BEFORE the partitions go: invalidation is idempotent, so doing it for a
                // truncate that then fails is harmless, whereas a throw after removeAllPartitions()
                // would commit the seqTxn, never re-enter this arm, and leave the view active over a
                // rebuilt base.
                if (writer.getTableToken().isMatView()) {
                    engine.invalidateLiveViewsForBaseTable(
                            writer.getTableToken(),
                            LiveViewRefreshJob.BASE_MAT_VIEW_REBUILT_REASON
                    );
                }
                // A TRUNCATE invalidates no dependent mat view: the views keep their rows, and their refreshes
                // drop the intervals queued before it (the TRUNCATE cut of the WAL interval scan). The ranges
                // that ATTACH and UPDATE operations queued before it must go too. A range collected earlier in
                // this batch goes here, and the refresh job drops a range of an older batch by comparing its
                // seqTxn with this record. It is written before the truncate commits, so a range task never sees
                // the truncate applied and the record missing; a truncate that then fails is applied again later
                // under the same seqTxn.
                engine.getMatViewStateStore().notifyBaseTableTruncate(writer.getTableToken(), seqTxn);
                clearChangedRange();
                long txn = writer.getTxn();
                writer.setSeqTxn(seqTxn);
                writer.removeAllPartitions();
                if (writer.getTxn() == txn) {
                    // force mark the transaction as applied
                    writer.markSeqTxnCommitted(seqTxn);
                }
                if (writer.getTableToken().isMatView() && recordMatViewWalApplied(writer.getTableToken(), seqTxn)) {
                    redeliverParkedMatViewWork(writer.getTableToken());
                }
                lastCommittedRows = 0;
                return 1;
            case MAT_VIEW_INVALIDATE:
                try (WalEventReader eventReader = walEventReader) {
                    final Path path = Path.PATH2.get();
                    final TableToken token = writer.getTableToken();
                    path.of(engine.getConfiguration().getDbRoot()).concat(token);
                    int tablePathLen = path.size();
                    path.slash().putAscii(WAL_NAME_BASE).put(walId).slash().put(segmentId);
                    final WalEventCursor walEventCursor = eventReader.of(path, segmentTxn);
                    final WalEventCursor.MatViewInvalidationInfo info = walEventCursor.getMatViewInvalidationInfo();
                    final MatViewState state = engine.getMatViewStateStore().getViewState(token);
                    // An invalidation carries no backfill records, so the rewrite keeps the ones the state file holds,
                    // see readMatViewStateFile().
                    readMatViewStateFile(path.trimTo(tablePathLen), token);
                    final long backfillFrontier = carriedBackfillFrontier(state, Long.MIN_VALUE);
                    final long backfillBucketEnd = carriedBackfillBucketEnd(state, Long.MIN_VALUE);
                    updateMatViewRefreshState(
                            path,
                            info.getLastRefreshBaseTableTxn(),
                            info.getLastRefreshTimestampUs(),
                            info.isInvalid(),
                            info.getInvalidationReason(),
                            info.getLastPeriodHi(),
                            info.getRefreshIntervals(),
                            info.getRefreshIntervalsBaseTxn(),
                            backfillFrontier,
                            frozenBoundaryFloor(state),
                            frozenBoundaryLimitHoursOrMonths(state),
                            backfillBucketEnd,
                            info.getBaseTableId(),
                            info.getBacklogLostReason()
                    );
                    recordBackfillRecordsPersisted(state, backfillFrontier, backfillBucketEnd);
                } catch (CairoException e) {
                    engine.handleDataSyncFailure(e);
                    LOG.error().$("could not update state for materialized view [view=").$(writer.getTableToken())
                            .$(", msg=").$safe(e.getFlyweightMessage())
                            .$(", errno=").$(e.getErrno())
                            .I$();
                }
                // WAL-E files can be deleted by the purge job after a commit.
                // Update the materialized view state before committing the transaction.
                writer.markSeqTxnCommitted(seqTxn);
                if (recordMatViewWalApplied(writer.getTableToken(), seqTxn)) {
                    redeliverParkedMatViewWork(writer.getTableToken());
                }
                lastCommittedRows = 0;
                return 1;
            case MAT_VIEW_DEFINITION:
                applyMatViewDefinition(writer, walId, segmentId, segmentTxn, seqTxn);
                // WAL-E files can be deleted by the purge job after a commit.
                // Update the view definition before committing the transaction.
                writer.markSeqTxnCommitted(seqTxn);
                lastCommittedRows = 0;
                return 1;
            case VIEW_DEFINITION:
                final TableToken viewToken = writer.getTableToken();
                try (WalEventReader eventReader = walEventReader) {
                    final Path path = Path.PATH2.get();
                    path.of(engine.getConfiguration().getDbRoot()).concat(viewToken);
                    path.slash().putAscii(WAL_NAME_BASE).put(walId).slash().put(segmentId);
                    final WalEventCursor walEventCursor = eventReader.of(path, segmentTxn);
                    final WalEventCursor.ViewDefinitionInfo info = walEventCursor.getViewDefinitionInfo();
                    // Only a replica replaying a VIEW_DEFINITION event reaches this write; a primary writes
                    // _view through SqlCompilerImpl. As for _mv, the local durability policy resolves the mode.
                    blockFileWriter.setCommitMode(engine.getResolvedCommitMode());
                    engine.updateViewDefinition(viewToken, info.getViewSql(), info.getViewDependencies(), info.getFormatVersion(), seqTxn, blockFileWriter, path);
                } catch (CairoException e) {
                    LOG.error().$("could not update view definition [view=").$(viewToken)
                            .$(", msg=").$safe(e.getFlyweightMessage())
                            .$(", errno=").$(e.getErrno())
                            .I$();
                    throw e;
                }
                // WAL-E files can be deleted by the purge job after a commit.
                // Update the view state before committing the transaction.
                writer.markSeqTxnCommitted(seqTxn);
                lastCommittedRows = 0;
                return 1;
            default:
                try (WalEventReader eventReader = walEventReader) {
                    final WalEventCursor walEventCursor = eventReader.of(walPath, segmentTxn);
                    walTelemetryFacade.store(WAL_TXN_APPLY_START, writer.getTableToken(), walId, seqTxn, -1L, -1L, start - commitTimestamp, Numbers.LONG_NULL, Numbers.LONG_NULL);
                    final WalTxnTypeHandler handler = engine.getWalTxnTypeHandler();
                    if (handler.isTruncate(walTxnType)) {
                        engine.getMatViewStateStore().notifyBaseTableTruncate(writer.getTableToken(), seqTxn);
                        clearChangedRange();
                    }
                    final long txnBeforeApply = writer.getTxn();
                    writer.clearCommittedChangedPartitionTimestamps();
                    final int rows;
                    try {
                        rows = handler.applyUnknownWalTxn(walTxnType, writer, walEventCursor, seqTxn, operationExecutor);
                    } finally {
                        collectChangedRange(writer, seqTxn);
                    }
                    if (writer.getTxn() == txnBeforeApply) {
                        // The handler did not commit (e.g. an idempotent no-op event): force-mark this
                        // seqTxn as applied. A handler that commits must stamp seqTxn itself, so when it
                        // did commit we skip this redundant second _txn write.
                        writer.markSeqTxnCommitted(seqTxn);
                    }
                    lastCommittedRows = 0;
                    return Math.max(rows, 1);
                }
        }
    }

    // Applies ALTER MATERIALIZED VIEW ... AS: the event's base table name and SQL text replace the view's, as stored,
    // with no parse or compile, so every node ends with the same definition. An event without a base change that names
    // a base other than the current definition's is stale: its statement validated against the definition before a
    // base change, and a RESUME on the new base, got into the view's WAL ahead of it. Applying it would move the view
    // back to the old base and keep the new base's refresh position, so every node skips it, judging by the view's own
    // WAL alone. A failure to write the definition suspends the view's WAL, so no node goes on without it. Once the SQL
    // is installed, the bare-name guard checks it against the base column changes that applied after the statement
    // validated it, see MatViewBareNameGuard.afterDefinitionApplied().
    private void applyMatViewDefinition(TableWriter writer, int walId, int segmentId, long segmentTxn, long seqTxn) {
        final TableToken viewToken = writer.getTableToken();
        try (WalEventReader eventReader = walEventReader) {
            final Path path = Path.PATH2.get();
            path.of(engine.getConfiguration().getDbRoot()).concat(viewToken);
            path.slash().putAscii(WAL_NAME_BASE).put(walId).slash().put(segmentId);
            final WalEventCursor walEventCursor = eventReader.of(path, segmentTxn);
            final WalEventCursor.MatViewDefinitionInfo info = walEventCursor.getMatViewDefinitionInfo();
            final MatViewDefinition currentDefinition = engine.getDependentViewGraph().getViewDefinition(viewToken);
            if (currentDefinition == null) {
                throw CairoException.nonCritical().put("could not find definition [view=").put(viewToken.getTableName()).put(']');
            }
            final MatViewState state = engine.getMatViewStateStore().getViewState(viewToken);
            if (!info.isBaseTableChange() && !Chars.equalsIgnoreCase(info.getBaseTableName(), currentDefinition.getBaseTableName())) {
                if (state != null) {
                    state.recordSkippedColumnMappingDefinition(seqTxn);
                }
                LOG.info().$("skipping stale materialized view definition, its base table is no longer the view's [view=").$(viewToken)
                        .$(", seqTxn=").$(seqTxn)
                        .$(", eventBaseTable=").$safe(info.getBaseTableName())
                        .$(", baseTable=").$safe(currentDefinition.getBaseTableName())
                        .I$();
            } else {
                writer.setMatViewSql(currentDefinition, Chars.toString(info.getBaseTableName()), Chars.toString(info.getMatViewSql()), seqTxn);
                if (state != null) {
                    state.recordAppliedColumnMappingDefinition(seqTxn);
                }
                LOG.info().$("applied materialized view definition [view=").$(viewToken)
                        .$(", seqTxn=").$(seqTxn)
                        .$(", baseTable=").$safe(info.getBaseTableName())
                        .$(", baseTableChange=").$(info.isBaseTableChange())
                        .I$();
                // A base column change that applied after the statement validated the SQL can switch a bare name of
                // the SQL, and nothing checked the SQL against it yet. The guard checks it before the refreshes that
                // wait for the definition wake below.
                matViewBareNameGuard.afterDefinitionApplied(
                        viewToken,
                        info.getBaseTableName(),
                        info.getBaseTableId(),
                        info.getBaseStructureVersion()
                );
            }
            // The refreshes that deferred on the event, and a FULL that parked on it, can run now. They are woken here,
            // before the rest of the batch, which can fail, or end without the batch end's redelivery.
            if (state != null) {
                state.recordAppliedDefinitionSeqTxn(seqTxn);
                // ends a boot claim on the event, see CairoEngine.loadMatViewUnappliedWal()
                state.recordWalAppliedSeqTxn(seqTxn);
                redeliverParkedMatViewWork(viewToken);
            }
        } catch (CairoException e) {
            LOG.error().$("could not update materialized view definition [view=").$(viewToken)
                    .$(", msg=").$safe(e.getFlyweightMessage())
                    .$(", errno=").$(e.getErrno())
                    .I$();
            throw e;
        }
    }

    // Queues the batch's changed range, one task per dependent mat view. A view whose task gets lost recomputes the
    // range only when a later change covers it, as after a restart, so a failure to queue it is logged and does not
    // fail the batch, which has committed already.
    private void publishChangedRange(TableToken baseTableToken) {
        if (changedRangeSeqTxn == Numbers.LONG_NULL) {
            return;
        }
        try {
            dependentViewSink.clear();
            engine.getDependentViewGraph().getDependentViews(baseTableToken, dependentViewSink);
            for (int i = 0, n = dependentViewSink.size(); i < n; i++) {
                final TableToken viewToken = dependentViewSink.getQuick(i);
                if (!viewToken.isMatView()) {
                    continue;
                }
                try {
                    engine.getMatViewStateStore().enqueueAddRefreshRange(
                            viewToken,
                            baseTableToken,
                            changedRangeLo,
                            changedRangeHi,
                            changedRangeSeqTxn
                    );
                } catch (Throwable th) {
                    LOG.error().$("could not queue base table range for materialized view refresh [view=").$(viewToken)
                            .$(", baseTable=").$(baseTableToken)
                            .$(", seqTxn=").$(changedRangeSeqTxn)
                            .$(", error=").$(th)
                            .I$();
                }
            }
        } catch (Throwable th) {
            LOG.error().$("could not resolve dependent views to queue base table range [baseTable=").$(baseTableToken)
                    .$(", seqTxn=").$(changedRangeSeqTxn)
                    .$(", error=").$(th)
                    .I$();
        } finally {
            dependentViewSink.clear();
            clearChangedRange();
        }
    }

    private void processWalSql(TableWriter tableWriter, WalEventCursor.SqlInfo sqlInfo, OperationExecutor operationExecutor, long seqTxn) {
        final int cmdType = sqlInfo.getCmdType();
        final CharSequence sql = sqlInfo.getSql();
        operationExecutor.resetRnd(sqlInfo.getRndSeed0(), sqlInfo.getRndSeed1());
        sqlInfo.populateBindVariableService(operationExecutor.getBindVariableService());
        try {
            while (true) {
                try {
                    switch (cmdType) {
                        case CMD_ALTER_TABLE:
                            // No ALTER applied here invalidates a view. Mat views keep their rows across
                            // DROP / DETACH PARTITION, and the refresh's partition clip stops later refreshes
                            // from deleting them; an ATTACH PARTITION queues its range for the mat views (see
                            // collectChangedRange). Live views must NOT be invalidated here either: the
                            // non-structural alters routed through this branch (DROP/DETACH/ATTACH PARTITION,
                            // SET PARAM, ...) never change a live view's column projection, and base data
                            // removal (DROP PARTITION, base TTL) is transparent to live views. A live view is
                            // a forward-computed row stream, not a re-derivable aggregate, so removing old base
                            // data does not retract its already-computed rows; the refresh worker walks past
                            // these non-data commits on its own. Schema changes that DO touch a referenced
                            // column travel the structural path and invalidate live views narrowly via
                            // invalidateLiveViewsForBaseSchemaChange.
                            operationExecutor.executeAlter(tableWriter, sql, seqTxn);
                            return;
                        case CMD_UPDATE_TABLE:
                            final long rowsAffected = operationExecutor.executeUpdate(tableWriter, sql, seqTxn);
                            if (rowsAffected > 0) {
                                // Mat views stay valid: the UPDATE queues the range of the partitions it
                                // rewrote for them (see collectChangedRange), and their refresh recomputes it.
                                // Live views must be invalidated. An UPDATE rewrites base rows in
                                // place, which the data-removal operations routed through the ALTER
                                // branch above never do: those retire whole rows, and the view keeps the
                                // rows it derived from them until a repair replaces their range. An UPDATE
                                // instead mutates the very rows a live view derives from, and it does so
                                // only in the applied partitions - the WAL segments the refresh worker
                                // drains keep the pre-update values.
                                // The two sources the view reads then disagree: the forward drain emits
                                // pre-update rows, while every recovery path (restart, O3 replay, refresh
                                // failure) recomputes the same range from the applied base and emits
                                // post-update rows. The view's contents would come to depend on whether a
                                // recovery happened to run, so invalidate instead and let the operator
                                // recreate it.
                                engine.invalidateLiveViewsForBaseTable(
                                        tableWriter.getTableToken(),
                                        UpdateOperation.LIVE_VIEW_INVALIDATION_REASON
                                );
                            }
                            return;
                        default:
                            throw new UnsupportedOperationException("Unsupported command type: " + cmdType);
                    }
                } catch (SqlException ex) {
                    if (ex.isWalRecoverable()) {
                        LOG.info().$("recoverable error applying SQL to wal table [table=").$(tableWriter.getTableToken())
                                .$(", sql=").$(sql)
                                .$(", position=").$(ex.getPosition())
                                .$(", error=").$safe(ex.getFlyweightMessage())
                                .I$();

                        return;
                    }
                    if (!ex.isTableDoesNotExist()) {
                        throw ex;
                    }
                    // The recovery below refreshes the target's token, so it can only help when the
                    // name that failed to resolve is the one the statement declared as its target.
                    // Any other table the statement names - a sub-query's - stays missing however
                    // often the target token is refreshed, and the retry then re-notifies itself
                    // forever: the table applies nothing further yet is never suspended, so nothing
                    // reports the stall. Rethrow instead, so handleWalApplyFailure suspends the
                    // table; that is visible in wal_tables() and recoverable with RESUME WAL once
                    // the missing table is back. A statement that declared no target answers false
                    // here and takes the same route, for the same reason: with nothing to match, no
                    // token refresh can resolve the name either.
                    final CharSequence missingTableName = ex.getTableName();
                    if (!operationExecutor.isStatementTargetTableName(missingTableName)) {
                        throw ex;
                    }
                } catch (TableReferenceOutOfDateException ex) {
                    // Fall through to refresh table token and retry.
                } catch (CairoException ex) {
                    if (!ex.isTableDoesNotExist()) {
                        throw ex;
                    }
                }

                TableToken tableToken = tableWriter.getTableToken();

                // Getting to here means we got Table Does Not Exist SQL, TableReferenceOutOfDateException or CairoException.
                // Table may be renamed or dropped while processing the WAL transaction.
                // Need to refresh the table token and retry.
                TableToken updatedToken = engine.getUpdatedTableToken(tableToken);
                if (updatedToken == null || tableToken.equals(updatedToken)) {
                    if (engine.isTableDropped(tableToken)) {
                        // This is definitely dropped table.
                        throw CairoException.tableDropped(tableToken);
                    }
                    // No progress, same token or no token, and it's not dropped.
                    // Stop processing WAL transactions for this table, switch to the next table.
                    LOG.info().$("failed to compile SQL, table rename not fully applied, will retry [table=")
                            .$(tableToken).I$();
                    throw EjectApplyWalException.INSTANCE;
                }
                tableWriter.updateTableToken(updatedToken);
            }
        } catch (SqlException ex) {
            throw CairoException.nonCritical().put("error applying SQL to wal table [table=")
                    .put(tableWriter.getTableToken().getTableName()).put(", sql=").put(sql)
                    .put(", position=").put(ex.getPosition())
                    .put(", error=").put(ex.getFlyweightMessage());
        } catch (CairoException e) {
            if (e.isTableDropped()) {
                throw e;
            }
            // UPDATE is acknowledged when sequenced. Even if its underlying error is normally
            // WAL-tolerable, advancing the apply watermark would silently lose acknowledged DML.
            final boolean tolerable = e.isWALTolerable() && cmdType != CMD_UPDATE_TABLE;
            final LogRecord log = tolerable ? LOG.info() : LOG.error();
            log.$("error applying SQL to wal table [table=").$(tableWriter.getTableToken())
                    .$(", sql=").$(sql)
                    .$(", msg=").$safe(e.getFlyweightMessage())
                    .$(", errno=").$(e.getErrno())
                    .I$();

            if (!tolerable) {
                throw e;
            } else {
                // Mark as applied.
                tableWriter.commitSeqTxn(seqTxn);
            }
        }
    }

    // Reads the base table id and the backfill records that the view's _mv.s state file holds into matViewStateReader,
    // the table directory path given, for a rewrite of the file that keeps them: a data commit carries no base table
    // id, and no WAL event carries the backfill records. A node without live state for the view, a replica or a
    // demoted primary, keeps the records in the file alone, and a promote can load a live state while the WAL apply
    // writes records into the file, so the rewrite takes the larger of the file's records and the state's. A missing
    // file gives the defaults, an unknown id and no records, and so does one that cannot be read: an unknown id skips
    // the base identity check, where only a stale id is harmful.
    private void readMatViewStateFile(Path tablePath, TableToken viewToken) {
        final int tablePathLen = tablePath.size();
        try {
            final LPSZ statePath = tablePath.concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$();
            if (!config.getFilesFacade().exists(statePath)) {
                matViewStateReader.clear();
                return;
            }
            try {
                matViewStateBlockReader.of(statePath);
                matViewStateReader.ofFrozenZoneOverlay(matViewStateBlockReader);
            } finally {
                matViewStateBlockReader.close();
            }
        } catch (Throwable th) {
            matViewStateReader.clear();
            LOG.error().$("could not read materialized view state file, keeping no base table id and no backfill records from it [view=").$(viewToken)
                    .$(", ex=").$(th)
                    .I$();
        } finally {
            tablePath.trimTo(tablePathLen);
        }
    }

    // Records that this node's WAL apply of the view passed every transaction up to the seqTxn, see
    // MatViewState.isBackfillOpening(). Returns true when seqTxn reaches a pending refresh WAL barrier so
    // the caller can wake deferred refreshes immediately after committing.
    private boolean recordMatViewWalApplied(TableToken viewToken, long seqTxn) {
        final MatViewState state = engine.getMatViewStateStore().getViewState(viewToken);
        if (state != null) {
            final long pending = state.getPendingRefreshWalSeqTxn();
            state.recordWalAppliedSeqTxn(seqTxn);
            return pending > -1 && seqTxn >= pending;
        }
        return false;
    }

    // A FULL refresh of an invalid view waits until the view's own WAL is applied, so that it rebuilds under the
    // latest definition, and parks its request on the view's pending marker meanwhile. Once this job has applied the
    // view's WAL, the store redelivers it, as RESUME WAL does. The store also wakes the refreshes that deferred on a
    // definition event, which this job does as soon as it applied or skipped one, too. The WAL apply goes on, so a task
    // the store could not enqueue goes to the refresh job's retry scan, which redelivers whatever the view's marker
    // still holds.
    private void redeliverParkedMatViewWork(TableToken viewToken) {
        final MatViewStateStore stateStore = engine.getMatViewStateStore();
        final MatViewState state = stateStore.getViewState(viewToken);
        if (state == null) {
            // the view is being dropped, or the node refreshes no views
            return;
        }
        try {
            stateStore.reenqueuePendingOnResume(viewToken);
        } catch (Throwable th) {
            stateStore.requestPendingInvalidationReenqueue(state);
            stateStore.requestPendingFullRefreshReenqueue(state);
            LOG.error().$("could not redeliver materialized view work after applying its WAL, the retry scan delivers it [view=").$(viewToken)
                    .$(", ex=").$(th)
                    .I$();
        }
    }

    private void storeTelemetryNoOp(short event, short origin) {
    }

    @SuppressWarnings("unused")
    private void storeWalTelemetryNoop(short event, TableToken tableToken, int walId, long seqTxn, long rowCount, long physicalRowCount, long latencyUs, long minTimestamp, long maxTimestamp) {
    }

    private void updateMatViewRefreshState(
            Path tablePath,
            long lastRefreshBaseTxn,
            long lastRefreshTimestamp,
            boolean invalid,
            @Nullable CharSequence invalidationReason,
            long lastPeriodHi,
            @Nullable LongList refreshIntervals,
            long refreshIntervalsBaseTxn,
            long backfillFrontier,
            long frozenBoundaryFloor,
            int frozenBoundaryLimitHoursOrMonths,
            long backfillBucketEnd,
            int baseTableId,
            @Nullable CharSequence backlogLostReason
    ) {
        try (BlockFileWriter stateWriter = blockFileWriter) {
            stateWriter.of(tablePath.concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$());
            stateWriter.setCommitMode(engine.getResolvedCommitMode());
            MatViewState.append(
                    lastRefreshTimestamp,
                    lastRefreshBaseTxn,
                    invalid,
                    invalidationReason,
                    lastPeriodHi,
                    refreshIntervals,
                    refreshIntervalsBaseTxn,
                    backfillFrontier,
                    frozenBoundaryFloor,
                    frozenBoundaryLimitHoursOrMonths,
                    backfillBucketEnd,
                    baseTableId,
                    backlogLostReason,
                    stateWriter
            );
        }
    }

    /**
     * Advances the backfill frontier and the applied backfill bucket end of {@code viewToken} from the user-backfill
     * txns in {@code [fromSeqTxn, toSeqTxn]} just applied. Gated identically to
     * {@link MatViewBackfillValidator#validate} -- only generic {@link WalTxnType#DATA} with the
     * default dedup mode (user INSERT, ILP, QWP and HTTP /imp) is considered; refresh writes (MAT_VIEW_DATA, or
     * DATA + REPLACE_RANGE) are skipped. No-op when the view has no {@code REFRESH LIMIT} or the
     * wall-clock escape-hatch is on. This is the single advance point for the persisted frontier (the
     * commit-time validator raises the in-memory accepted-backfill frontier instead -- see
     * {@link MatViewBackfillValidator#validate}), so it runs uniformly for local commits, crash replay,
     * and replicas. CAS-max, so repeated calls over an overlapping txn range are idempotent.
     * <p>
     * A view without live state, on a replica or a demoted primary, gets the records of the range in
     * {@code statelessBackfillFrontier} and {@code statelessBackfillBucketEnd} instead, under the definition that the
     * view's WAL applied so far, which the view graph holds: the state file is the only record such a node keeps, and
     * the one a promote loads.
     * <p>
     * The bucket sampler lives on the definition, see {@link MatViewDefinition#getWalApplyBucketSampler()}: the first
     * call that meets a user backfill under a definition builds it, and later calls of any apply job reuse it. The
     * caller holds the view's writer, so one thread at a time uses it.
     */
    private void reconstructBackfillFrontier(TableToken viewToken, WalTxnDetails txnDetails, long fromSeqTxn, long toSeqTxn) {
        statelessBackfillFrontier = Long.MIN_VALUE;
        statelessBackfillBucketEnd = Long.MIN_VALUE;
        final MatViewState state = engine.getMatViewStateStore().getViewState(viewToken);
        // DependentViewGraph holds the single authoritative applied definition under the TableWriter lock,
        // even when a promote swap installs a freshly hydrated MatViewState mid-apply between SQL and DATA.
        final MatViewDefinition def = engine.getDependentViewGraph().getViewDefinition(viewToken);
        if (def == null || def.getRefreshLimitHoursOrMonths() == 0) {
            return;
        }
        if (config.isMatViewRefreshLimitWallClockEnabled()) {
            return;
        }
        final int limit = def.getRefreshLimitHoursOrMonths();
        final TimestampDriver driver = def.getBaseTableTimestampDriver();
        TimestampSampler sampler = null; // read on the first user-backfill txn in the batch
        for (long s = fromSeqTxn; s <= toSeqTxn; s++) {
            final byte txnType = txnDetails.getWalTxnType(s);
            assert WalTxnType.isDataType(txnType);
            if (txnType != DATA || txnDetails.getDedupMode(s) != WAL_DEDUP_MODE_DEFAULT) {
                continue;
            }
            final long maxTs = txnDetails.getMaxTimestamp(s);
            if (maxTs < 0) {
                continue; // empty txn
            }
            if (sampler == null) {
                sampler = def.getWalApplyBucketSampler();
                if (sampler == null) {
                    // tz-aware grid (matches the validator + refresh) so the reconstructed bucketEnd
                    // is consistent for ALIGN TO CALENDAR TIME ZONE views.
                    sampler = MatViewBackfillValidator.createBucketSampler(def);
                    // MatViewDefinition refuses the sampler params that createBucketSampler() cannot read; the check
                    // below stays as a fail-safe for builds without assertions
                    assert sampler != null;
                    if (sampler == null) {
                        return; // stored sampler params unreadable (corruption); refresh would skip too
                    }
                    def.setWalApplyBucketSampler(sampler);
                }
            }
            final long bucketEnd = sampler.nextTimestamp(sampler.round(maxTs));
            final long anchor = MatViewBackfillValidator.safeBackfillAnchor(driver, bucketEnd, limit);
            // Always record statelessBackfill* in addition to advancing state so a promote or demote
            // delegate swap between reconstructBackfillFrontier and persistMatViewBackfillFrontier never drops it.
            statelessBackfillFrontier = Math.max(statelessBackfillFrontier, anchor);
            statelessBackfillBucketEnd = Math.max(statelessBackfillBucketEnd, bucketEnd);
            if (state != null) {
                state.advanceBackfillFrontier(anchor);
                // the position next to the anchor, for the period timer's refresh, see MatViewState.advanceBackfillBucketEnd()
                state.advanceBackfillBucketEnd(bucketEnd);
            }
        }
    }

    // The applied backfill bucket end that a rewrite of the view's _mv.s carries: the larger of the file's, which
    // readMatViewStateFile() read, the live state's, and the batch's stateless value.
    private long carriedBackfillBucketEnd(@Nullable MatViewState state, long statelessBucketEnd) {
        if (state != null) {
            if (statelessBucketEnd != Long.MIN_VALUE) {
                state.advanceBackfillBucketEnd(statelessBucketEnd);
            }
            return Math.max(matViewStateReader.getBackfillBucketEnd(), Math.max(state.getBackfillBucketEnd(), statelessBucketEnd));
        }
        return Math.max(matViewStateReader.getBackfillBucketEnd(), statelessBucketEnd);
    }

    // The backfill frontier that a rewrite of the view's _mv.s carries, see carriedBackfillBucketEnd().
    private long carriedBackfillFrontier(@Nullable MatViewState state, long statelessFrontier) {
        if (state != null) {
            if (statelessFrontier != Long.MIN_VALUE) {
                state.advanceBackfillFrontier(statelessFrontier);
            }
            return Math.max(matViewStateReader.getBackfillFrontier(), Math.max(state.getBackfillFrontier(), statelessFrontier));
        }
        return Math.max(matViewStateReader.getBackfillFrontier(), statelessFrontier);
    }

    /**
     * Persists the backfill frontier and applied backfill bucket end (and boundary floor) of a mat view to its
     * {@code _mv.s} state file when a user backfill has advanced either since the last persist. This is the only place
     * a pre-first-refresh backfill becomes durable: a plain user {@code DATA} txn carries no mat-view
     * state, so neither the WAL event nor the refresh-driven state writes capture the frontier.
     * <p>
     * Reads the existing committed state file first (preserving the refresh state + invalidation reason) and
     * rewrites it with the bumped frontier; when no state file exists yet or {@code _mv.s} holds no committed block
     * (0-byte or {@code version == 0} left by a failed first write), treats the file as absent and writes a default
     * record carrying just the frozen-zone fields. Read or write failures on an existing committed or corrupted
     * {@code _mv.s} propagate to the caller so the pre-commit gate aborts and suspends WAL before unprotected backfill
     * rows commit, while the post-commit caller catches {@link CairoException}.
     * No-op when neither has advanced, so refresh-only workloads pay nothing. The rewrite keeps the larger of the
     * file's records and the new ones, see {@link #readMatViewStateFile(Path, TableToken)}. A view without live state
     * persists the records that the last {@link #reconstructBackfillFrontier} call read, and writes no boundary floor:
     * the floor describes a refresh this node committed, and a stale one from an earlier primary tenure would cap
     * backfill until the next refresh.
     */
    private void persistMatViewBackfillFrontier(TableToken viewToken) {
        final MatViewState state = engine.getMatViewStateStore().getViewState(viewToken);
        if (state != null) {
            if (statelessBackfillFrontier != Long.MIN_VALUE) {
                state.advanceBackfillFrontier(statelessBackfillFrontier);
            }
            if (statelessBackfillBucketEnd != Long.MIN_VALUE) {
                state.advanceBackfillBucketEnd(statelessBackfillBucketEnd);
            }
        }
        final long frontier = state != null ? Math.max(state.getBackfillFrontier(), statelessBackfillFrontier) : statelessBackfillFrontier;
        final long bucketEnd = state != null ? Math.max(state.getBackfillBucketEnd(), statelessBackfillBucketEnd) : statelessBackfillBucketEnd;
        // Without live state, the records of a batch that applied a backfill are new to this check: the file read
        // below tells whether the file holds them.
        final long persistedFrontier = state != null ? state.getPersistedBackfillFrontier() : Long.MIN_VALUE;
        final long persistedBucketEnd = state != null ? state.getPersistedBackfillBucketEnd() : Long.MIN_VALUE;
        // The frontier is an anchor under the LIMIT of each apply, so after a limit shrink a backfill can raise the
        // bucket end alone.
        if (frontier <= persistedFrontier && bucketEnd <= persistedBucketEnd) {
            return; // nothing new to persist
        }
        final Path path = Path.PATH2.get();
        path.of(engine.getConfiguration().getDbRoot()).concat(viewToken);
        final int rootLen = path.size();
        final LPSZ statePath = path.concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$();
        boolean haveExisting = false;
        if (config.getFilesFacade().exists(statePath)) {
            try {
                if (matViewStateBlockReader.ofCommitted(statePath)) {
                    matViewStateReader.of(matViewStateBlockReader, viewToken);
                    haveExisting = true;
                }
            } finally {
                matViewStateBlockReader.close();
            }
        }
        final long newFrontier = haveExisting ? Math.max(frontier, matViewStateReader.getBackfillFrontier()) : frontier;
        final long newBucketEnd = haveExisting ? Math.max(bucketEnd, matViewStateReader.getBackfillBucketEnd()) : bucketEnd;
        if (haveExisting && newFrontier == matViewStateReader.getBackfillFrontier() && newBucketEnd == matViewStateReader.getBackfillBucketEnd()) {
            // the file holds the records already
            recordBackfillRecordsPersisted(state, newFrontier, newBucketEnd);
            return;
        }
        final long floor = frozenBoundaryFloor(state);
        final int floorLimit = frozenBoundaryLimitHoursOrMonths(state);
        path.trimTo(rootLen);
        try (BlockFileWriter stateWriter = blockFileWriter) {
            stateWriter.of(path.concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$());
            if (haveExisting) {
                MatViewState.append(
                        matViewStateReader.getLastRefreshTimestampUs(),
                        matViewStateReader.getLastRefreshBaseTxn(),
                        matViewStateReader.isInvalid(),
                        matViewStateReader.getInvalidationReason(),
                        matViewStateReader.getLastPeriodHi(),
                        matViewStateReader.getRefreshIntervals(),
                        matViewStateReader.getRefreshIntervalsBaseTxn(),
                        newFrontier,
                        floor,
                        floorLimit,
                        newBucketEnd,
                        matViewStateReader.getBaseTableId(),
                        matViewStateReader.getBacklogLostReason(),
                        stateWriter
                );
            } else {
                // No prior state file: the view was never refreshed and never invalidated (invalidation
                // always writes the state file), so default refresh fields + null reason are correct.
                MatViewState.append(
                        Numbers.LONG_NULL,
                        -1,
                        false,
                        null,
                        Numbers.LONG_NULL,
                        null,
                        -1,
                        newFrontier,
                        floor,
                        floorLimit,
                        newBucketEnd,
                        MatViewState.BASE_TABLE_ID_UNKNOWN,
                        null,
                        stateWriter
                );
            }
        }
        recordBackfillRecordsPersisted(state, newFrontier, newBucketEnd);
    }

    /**
     * Convenience entry for direct (non-queue-driven) callers — runs the apply loop
     * for the given token using the job's own {@code engine} and
     * {@code operationExecutor}. Used by {@code LiveViewRefreshJob} to apply an
     * LV's own WAL inline after a {@code LIVE_VIEW_DATA} block has been committed.
     * The notification-driven
     * {@link #doRun(long, WorkerContext)} path skips live-view tokens so a global
     * pool worker never races the LV's own refresh worker.
     */
    public void applyWalDirect(@NotNull TableToken tableToken, WorkerContext runStatus) {
        // WAL apply must never fiber-suspend, or an applied UPDATE that waits on WAL progress
        // would park the apply it depends on; generateUpdate rejects such statements at compile
        // time, and no caller reaches applyWal from a mounted fiber.
        applyWal(tableToken, engine, operationExecutor, runStatus, false);
    }

    /**
     * Drives the apply loop for {@code tableToken} to best effort. Does NOT report
     * whether (or how far) it applied: it silently returns without applying when the
     * table backs off under memory pressure ({@code !isReadyToProcess()}) or the writer
     * is busy ({@code EntryUnavailableException}), and on any other error it suspends the
     * table via {@code handleWalApplyFailure} and returns. Callers that must know whether
     * their committed transaction actually landed read the table's applied seqTxn from
     * {@code engine.getTableSequencerAPI().getTxnTracker(token).getWriterTxn()} before and
     * after the call and compare (see {@code LiveViewRefreshJob.flushLead}); a committed
     * block that did not apply stays durable in the table's own WAL and is re-driven later
     * (runtime: {@code retryPendingLiveViewApply}; restart: {@code reconcileAppliedFloorAfterRestart}).
     * <p>
     * Public so that {@code LiveViewRefreshJob} can drive the same apply machinery
     * inline after writing a {@code LIVE_VIEW_DATA} block. The notification-driven
     * {@link #doRun(long, WorkerContext)} path skips live-view tokens so a global
     * pool worker never races the LV's own refresh worker.
     */
    public void applyWal(
            @NotNull TableToken tableToken,
            CairoEngine engine,
            OperationExecutor operationExecutor,
            WorkerContext runStatus
    ) {
        applyWal(tableToken, engine, operationExecutor, runStatus, false);
    }

    /**
     * @param queueDriven true when a WAL notification off the queue drove this apply, so a busy
     *                    writer has to re-publish the notification rather than drop it. A direct
     *                    caller ({@link #applyWalDirect}) passes false: it owns the retry itself,
     *                    and re-publishing would reset the SeqTxnTracker the caller reads back to
     *                    find out whether its block landed.
     */
    public void applyWal(
            @NotNull TableToken tableToken,
            CairoEngine engine,
            OperationExecutor operationExecutor,
            WorkerContext runStatus,
            boolean queueDriven
    ) {
        final Path tempPath = Path.PATH.get();
        SeqTxnTracker txnTracker = null;
        boolean isOomCounted = false;
        this.isLastApplyStoppedByDeltaPressure = false;
        this.lastAttemptSeqTxn = -1;
        this.lastSkipScanSeqTxn = Long.MAX_VALUE;
        try {
            // security context is checked on writing to the WAL and can be ignored here
            final TableToken updatedToken = engine.getUpdatedTableToken(tableToken);
            if (engine.isTableDropped(tableToken) || updatedToken == null) {
                if (engine.isTableDropped(tableToken)) {
                    purgeTableFiles(tableToken, null, engine, tempPath);
                }
                // else: table is dropped and fully cleaned, this is late notification.
            } else {
                long writerTxn, dirtyWriterTxn;
                txnTracker = engine.getTableSequencerAPI().getTxnTracker(tableToken);
                if (queueDriven && txnTracker.isSuspended() && txnTracker.consumeIdleEpochRequest()) {
                    // The idle save point request raced a suspension: a suspended table gets no run, so its
                    // failed transaction is not retried; RESUME WAL notifies the table again. A direct caller
                    // (the live view refresh worker, TableConverter's boot replay) applies what it committed,
                    // and the run consumes the request it finds after applying.
                    return;
                }
                // A run for the idle save point alone has nothing to apply, so any holder of the writer is a
                // normal one: the request is asked again at a later purge pass.
                final boolean idleRunOnly = txnTracker.isIdleEpochRequested() && txnTracker.getSeqTxn() <= txnTracker.getWriterTxn();
                TableWriterPressureControlImpl pressureControl = txnTracker.getMemPressureControl();
                TableWriter writer = null;
                try {
                    writer = engine.getWriterUnsafe(updatedToken, WAL_2_TABLE_WRITE_REASON);
                    assert writer.getMetadata().getTableId() == tableToken.getTableId();
                    if (!pressureControl.isReadyToProcess()) {
                        // rely on CheckWalTransactionsJob to notify us when to apply transactions
                        return;
                    }
                    pressureControl.onApplyStart();
                    applyOutstandingWalTransactions(tableToken, writer, engine, operationExecutor, tempPath, runStatus, pressureControl);
                    // A role switch during the batch is reconciled before the writer goes back to the pool: the
                    // table may get no next batch, and a notification dropped while the writer was busy is not
                    // republished.
                    writer.reconcileDurableEpochAnchor();
                    // A Delta stop says nothing about memory.
                    if (!isLastApplyStoppedByDeltaPressure && pressureControl.onEnoughMemory()) {
                        LOG.info().$("table writing memory pressure is easing up [table=").$(tableToken)
                                .$(", parallelMemoryLimit=").$(pressureControl.getMemoryPressureRegulationValue())
                                .I$();
                    }
                    writerTxn = writer.getSeqTxn();
                    dirtyWriterTxn = writer.getAppliedSeqTxn();
                } catch (EntryUnavailableException tableBusy) {
                    // Nothing applied this notification, and the queue slot it came on is already consumed.
                    // SeqTxnTracker.notifyOnCommit publishes only while the table is exactly caught up, so
                    // this was the last wakeup the table gets until something sends a new one. Who owes it
                    // depends on what holds the writer.
                    //
                    // A direct caller drives its own retry and is excluded throughout: LiveViewRefreshJob
                    // reads the tracker back to see whether its block landed.
                    if (isUnsolicitedTableLock(tableBusy.getReason())) {
                        // A lock the WAL machinery did not arrange can be held for as long as its holder
                        // likes, so re-queueing here would spin a worker on it. Reset the tracker instead and
                        // let CheckWalTransactionsJob pace the retry.
                        //
                        // A run for the idle save point alone has nothing to apply, so the holder is a normal
                        // one: neither log nor republish, the purge job asks again after its interval. It
                        // must not fall through to the re-queue arm below either, or the apply would spin on
                        // the held writer.
                        if (!idleRunOnly) {
                            LOG.critical().$("unsolicited table lock [table=").$(tableToken)
                                    .$(", lockReason=").$(tableBusy.getReason())
                                    .I$();
                            if (queueDriven) {
                                engine.notifyWalTxnRepublisher(tableToken);
                            }
                        }
                    } else if (queueDriven && !WAL_2_TABLE_WRITE_REASON.equals(tableBusy.getReason())) {
                        // A partition swap or a storage policy command: it lands one writer operation and
                        // gives the writer straight back, so put the notification back on the queue rather
                        // than marking the table for CheckWalTransactionsJob, which walks every table off disk
                        // and paces itself - the table would sit un-applied for a whole scan interval.
                        //
                        // Another WAL apply needs neither: it re-notifies on its own way out, below, also for a
                        // save point request made after its check for one.
                        engine.notifyWalTxnCommitted(tableToken);
                    }
                    // Do not suspend table. Perhaps writer will be unlocked with no transaction applied.
                    // We do not suspend table because of having initial value on writerTxn. It will either be
                    // "ignore" or last txn we applied.
                    return;
                } catch (Throwable th) {
                    // There is some unexpected error and table will likely to be suspended.
                    // It is safer to create new TableWriter after exceptions.
                    if (writer != null) {
                        if (writer.getWalSkipScannedTxn() > -1) {
                            lastSkipScanSeqTxn = writer.getWalSkipScannedTxn();
                        }
                        writer.markDistressed();
                        final CairoException cairoException = findCairoException(th);
                        if (cairoException != null && cairoException.isOutOfMemory()) {
                            // Once the writer is back in the pool, another apply of the table can take it and
                            // reset the in-flight counts, so this apply counts its error first
                            pressureControl.onOutOfMemory();
                            isOomCounted = true;
                        }
                    }
                    throw th;
                } finally {
                    Misc.free(writer);
                }
                if (engine.getTableSequencerAPI().updateWriterTxns(tableToken, writerTxn, dirtyWriterTxn)) {
                    if (isLastApplyStoppedByDeltaPressure) {
                        if (queueDriven) {
                            // The paced scan will re-notify the table while its writer still lags.
                            engine.notifyWalTxnRepublisher();
                        }
                    } else {
                        engine.notifyWalTxnCommitted(tableToken);
                    }
                } else if (queueDriven && txnTracker.isIdleEpochRequested()) {
                    // A save point request made after this run checked for one came with a notification that
                    // another apply worker may have taken and dropped on the busy writer. The writer is free now,
                    // so a caught-up table gets its run for the request. A direct caller is a live view, whose
                    // refresh worker takes the save point itself.
                    engine.notifyWalTxnCommitted(tableToken);
                }
                if (updatedToken.isMatView()) {
                    // Passes the transactions that no per-transaction record covers, such as a boot claim on a record
                    // that the boot load could not read, and a SQL transaction that a failure committed without
                    // applying it, which the run that RESUME WAL starts passes without committing anything.
                    recordMatViewWalApplied(updatedToken, writerTxn);
                    redeliverParkedMatViewWork(updatedToken);
                }
            }
        } catch (Throwable ex) {
            handleWalApplyFailure(tableToken, ex, txnTracker, isOomCounted);
        }
    }

    @Override
    protected boolean doRun(long cursor, WorkerContext workerContext) {
        final TableToken tableToken;
        try {
            final WalTxnNotificationTask task = queue.get(cursor);
            tableToken = task.getTableToken();
        } finally {
            // Do not hold the queue while transactions are applied to the table
            subSeq.done(cursor);
        }

        // On a primary the LV refresh worker applies the view's own WAL inline (it owns the
        // TableWriter), so a global apply task on this token would race that acquire -- drop
        // the notification (WalWriter emits them unconditionally on commit). On a read-only
        // replica the refresh worker is quiesced (the live-view state store is NoOp, so
        // isRefreshEnabled() is false) and never applies anything, so the global apply job
        // owns the LV's on-disk tier and its _lv.s advance instead -- fall through to applyWal.
        //
        // A DROP is the exception: dropLiveView removes the instance from the registry, marks it
        // dropped and fences the refresh latch BEFORE the sequencer mints the drop, so no worker
        // is left to race. applyWal's head is the only path to purgeTableFiles, so swallowing the
        // drop here left the view's whole directory and its tables.d entry on disk forever, with
        // WalPurgeJob re-pinging the apply job every sweep.
        if (tableToken.isLiveView()
                && engine.getLiveViewStateStore().isRefreshEnabled()
                && !engine.isTableDropped(tableToken)) {
            return true;
        }

        // Hard-suspended tables (config list or ALTER TABLE ... SUSPEND WAL) are excluded from apply.
        if (engine.isWalApplySuspended(tableToken)) {
            return true;
        }

        applyWal(tableToken, engine, operationExecutor, workerContext, true);
        return true;
    }

    @FunctionalInterface
    private interface TelemetryFacade {
        void store(short event, short origin);
    }

    @FunctionalInterface
    private interface WalTelemetryFacade {
        void store(short event, TableToken tableToken, int walId, long seqTxn, long rowCount, long physicalRowCount, long latencyUs, long minTimestamp, long maxTimestamp);
    }

    private static class EjectApplyWalException extends RuntimeException {
        public static final EjectApplyWalException INSTANCE = new EjectApplyWalException();
    }
}
