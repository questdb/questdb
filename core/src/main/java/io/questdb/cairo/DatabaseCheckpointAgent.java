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
import io.questdb.cairo.file.BlockFileReader;
import io.questdb.cairo.file.BlockFileWriter;
import io.questdb.cairo.lv.LiveViewDefinition;
import io.questdb.cairo.lv.LiveViewEvent;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewState;
import io.questdb.cairo.mv.DependentViewGraph;
import io.questdb.cairo.mv.MatViewBacklog;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.mv.MatViewStateReader;
import io.questdb.cairo.mv.WalTxnRangeLoader;
import io.questdb.cairo.pool.ex.EntryLockedException;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCMARW;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriterMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.model.IntervalUtils;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.log.LogRecord;
import io.questdb.preferences.SettingsStore;
import io.questdb.std.CharSequenceLongHashMap;
import io.questdb.std.CharSequenceObjHashMap;
import io.questdb.std.Chars;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.QuietCloseable;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

import static io.questdb.cairo.TableUtils.TXN_FILE_NAME;

public class DatabaseCheckpointAgent implements DatabaseCheckpointStatus, QuietCloseable {

    private final static Log LOG = LogFactory.getLog(DatabaseCheckpointAgent.class);
    private static volatile Runnable onBeforeMatViewIntervalMergeForTesting;
    private static volatile Runnable onMatViewDefinitionCheckpointedForTesting;
    private static volatile Consumer<TableToken> onTableCheckpointedForTesting;
    private final CharSequenceLongHashMap checkpointSeqTxns = new CharSequenceLongHashMap(); // protected with #lock
    private final CairoConfiguration configuration;
    private final DeltaCheckpoint deltaCheckpoint;
    private final CairoEngine engine;
    private final FilesFacade ff;
    private final ReentrantLock lock = new ReentrantLock();
    private final MessageBus messageBus;
    private final WalWriterMetadata metadata; // protected with #lock
    private final MicrosecondClock microClock;
    private final StringSink nameSink = new StringSink(); // protected with #lock
    private final Path path = new Path(); // protected with #lock
    private final LongList scoreboardTxns = new LongList();
    private final ObjList<TxnScoreboard> scoreboards = new ObjList<>();
    private final AtomicLong startedAtTimestamp = new AtomicLong(Numbers.LONG_NULL); // Numbers.LONG_NULL means no ongoing checkpoint
    private final GrowOnlyTableNameRegistryStore tableNameRegistryStore; // protected with #lock
    private boolean hasRecoveredCheckpoint;
    private boolean hasRecoveredCheckpointTrigger;
    private boolean isBackupCheckpoint; // protected with #lock
    private String recoveredCheckpointDir;
    private volatile boolean ownsWalPurgeJobRunLock = false;

    DatabaseCheckpointAgent(CairoEngine engine) {
        this.engine = engine;
        this.configuration = engine.getConfiguration();
        this.messageBus = engine.getMessageBus();
        this.microClock = configuration.getMicrosecondClock();
        this.ff = configuration.getFilesFacade();
        this.deltaCheckpoint = configuration.newDeltaCheckpoint();
        this.metadata = WalWriterMetadata.newSequencerMetadataSink(ff);
        this.tableNameRegistryStore = new GrowOnlyTableNameRegistryStore(ff);
    }

    /**
     * Test seam: runs once, in an incremental CHECKPOINT CREATE, after it copied every table and before it merges the
     * base tables' gap intervals into the checkpointed materialized view states.
     */
    @TestOnly
    public static void setOnBeforeMatViewIntervalMergeForTesting(@Nullable Runnable seam) {
        onBeforeMatViewIntervalMergeForTesting = seam;
    }

    /**
     * Test seam: runs once, in CHECKPOINT CREATE, after it wrote a materialized view's definition and state and before
     * it pins the view's reader to copy its table.
     */
    @TestOnly
    public static void setOnMatViewDefinitionCheckpointedForTesting(@Nullable Runnable seam) {
        onMatViewDefinitionCheckpointedForTesting = seam;
    }

    /**
     * Test seam: runs in CHECKPOINT CREATE Phase 1 right after each table is included in the checkpoint.
     */
    @TestOnly
    public static void setOnTableCheckpointedForTesting(@Nullable Consumer<TableToken> seam) {
        onTableCheckpointedForTesting = seam;
    }

    @TestOnly
    public void clear() {
        lock.lock();
        try {
            metadata.clear();
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void close() {
        lock.lock();
        try {
            deltaCheckpoint.close();
            Misc.free(path);
            Misc.free(metadata);
            Misc.free(tableNameRegistryStore);
            Misc.freeObjList(scoreboards);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public long startedAtTimestamp() {
        return startedAtTimestamp.get();
    }

    /*
     * Remove all the table directories that do not exist in the checkpoint.
     * This will remove any tables that were created after the checkpoint was taken
     */
    private static void removeNonCheckpointedTableDirs(FilesFacade ff, Path dstPath, int rootLen, Path srcPath, int snapshotDbLen) {
        dstPath.trimTo(rootLen).$();
        LOG.info().$("searching ").$(dstPath).$(" for orphaned table dirs").$();
        ff.iterateDir(
                dstPath.$(), (pUtf8NameZ, type) -> {
                    if (ff.isDirOrSoftLinkDirNoDots(dstPath, rootLen, pUtf8NameZ, type)) {
                        srcPath.trimTo(snapshotDbLen);

                        // Check if the checkpoint dir is configured to be inside the db dir,
                        // so we do not delete checkpoint directory itself
                        if (!Utf8s.startsWith(srcPath, dstPath)) {
                            srcPath.concat(pUtf8NameZ);

                            // Check that the table exists in the checkpoint
                            // so that we do not restore tables that were created after the checkpoint was taken
                            // that may be in an inconsistent state.
                            if (!ff.exists(srcPath.$())) {
                                LOG.advisory().$("removing orphan table directory [dir=").$(dstPath).I$();

                                if (!ff.rmdir(dstPath)) {
                                    LOG.critical().$("failed to remove orphan table directory [dir=").$(dstPath)
                                            .$(", errno=").$(ff.errno()).I$();
                                    throw CairoException.critical(ff.errno())
                                            .put("Checkpoint recovery failed. Aborting QuestDB startup; " +
                                                    "could not remove orphan table directory, " +
                                                    "remove it manually to continue [dir=").put(dstPath).put(']');
                                }
                            }
                        }
                    }
                }
        );
        dstPath.trimTo(rootLen);
        srcPath.trimTo(snapshotDbLen);
    }

    /**
     * Restore _preferences~store from checkpoint to db_root if it exists in the checkpoint.
     * This will overwrite any existing file at the destination.
     */
    private static void restorePreferencesStore(FilesFacade ff, Path dstPath, int rootLen, Path srcPath, int snapshotDbLen) {
        srcPath.trimTo(snapshotDbLen).concat(SettingsStore.PREFERENCES_FILE_NAME).$();
        if (ff.exists(srcPath.$())) {
            dstPath.trimTo(rootLen).concat(SettingsStore.PREFERENCES_FILE_NAME).$();
            if (ff.copy(srcPath.$(), dstPath.$()) < 0) {
                LOG.error().$("could not restore _preferences~store [errno=").$(ff.errno()).I$();
            } else {
                LOG.info().$("_preferences~store restored from checkpoint").$();
            }
        }
    }

    private static void runSeamForTesting(boolean isIntervalMerge) {
        final Runnable seam;
        if (isIntervalMerge) {
            seam = onBeforeMatViewIntervalMergeForTesting;
            onBeforeMatViewIntervalMergeForTesting = null;
        } else {
            seam = onMatViewDefinitionCheckpointedForTesting;
            onMatViewDefinitionCheckpointedForTesting = null;
        }
        if (seam != null) {
            seam.run();
        }
    }

    /**
     * Runs syncfs(2) on the filesystem holding {@code dir}. Only meaningful where
     * {@link FilesFacade#isSyncfsFileSystemWide()}: there it flushes the whole filesystem and reports its
     * writeback errors.
     */
    private static void syncFileSystemOf(FilesFacade ff, LPSZ dir) {
        final long fd = TableUtils.openRO(ff, dir, LOG);
        try {
            ff.syncfs(fd);
        } finally {
            ff.close(fd);
        }
    }

    /**
     * Makes durable what a checkpoint restore step changed under {@code dir}: the restored files, or the
     * removal of the trigger or of the checkpoint directory. A restore writes through many code paths, so
     * this flushes whole filesystems rather than a tracked set of files. {@link RecoveryCoordinator} also
     * calls it on a start outside adaptive, where syncfs(2) is filesystem-wide, to make the live files of the
     * tables that leave adaptive durable before it removes their save points.
     * <ul>
     *     <li>Linux: syncfs(2) on the filesystem holding {@code dir} and, with {@code includeVolumes}, on
     *     every volume a table directory under {@code dir} links to. Unlike sync(2), syncfs(2) reports
     *     writeback errors, so a restore that did not reach the device fails recovery.</li>
     *     <li>Windows has no sync(2): {@code Files.sync()} is a stub that always returns -1, and flushing a
     *     whole volume needs administrator rights. The OS writes the restored files back in its own
     *     time.</li>
     *     <li>Elsewhere: sync(2), which flushes every filesystem.</li>
     * </ul>
     */
    public static void syncRestoredState(FilesFacade ff, Path dir, boolean includeVolumes) {
        if (ff.isSyncfsFileSystemWide()) {
            final int dirLen = dir.size();
            syncFileSystemOf(ff, dir.$());
            if (includeVolumes) {
                syncVolumes(ff, dir, dirLen);
            }
            return;
        }
        if (ff.isRestrictedFileSystem()) {
            LOG.info().$("no filesystem-wide sync on this platform, leaving restored state to OS write-back [dir=")
                    .$(dir).I$();
            return;
        }
        if (ff.sync() != 0) {
            final int errno = ff.errno();
            // dir is the restored root: it names the engine that owns the failure
            throw CairoException.dataSyncFailure(ff, dir.toString(), errno, "sync", "sync() failed during checkpoint recovery [errno=" + errno + ']');
        }
    }

    /**
     * Runs syncfs(2) once per volume that a table directory under {@code dir} links to. A table created
     * IN VOLUME is a soft link to a directory on that volume, so the link target's parent names the
     * volume, and every table on it shares one flush.
     */
    private static void syncVolumes(FilesFacade ff, Path dir, int dirLen) {
        final ObjHashSet<String> volumes = new ObjHashSet<>();
        try (Path target = new Path()) {
            ff.iterateDir(dir.trimTo(dirLen).$(), (pUtf8NameZ, type) -> {
                // A file system that reports no entry type (DT_UNKNOWN) is asked whether the entry is a link.
                final boolean isLink = type == Files.DT_LNK
                        || (type == Files.DT_UNKNOWN && Files.notDots(pUtf8NameZ) && ff.isSoftLink(dir.trimTo(dirLen).concat(pUtf8NameZ).$()));
                if (isLink && ff.isDirOrSoftLinkDirNoDots(dir, dirLen, pUtf8NameZ, Files.DT_LNK)) {
                    target.trimTo(0);
                    // A link that cannot be read still leads to its volume, since open() follows it.
                    volumes.add(ff.readLink(dir, target) ? target.parent().toString() : dir.toString());
                }
            });
            for (int i = 0, n = volumes.size(); i < n; i++) {
                syncFileSystemOf(ff, target.of(volumes.get(i)).$());
            }
        } finally {
            dir.trimTo(dirLen);
        }
    }

    /**
     * Refuses a Delta table when the Delta adapter cannot capture it.
     */
    private void checkDeltaTableSupported(TableToken tableToken, boolean isDeltaReader) {
        if (deltaCheckpoint.supportsDeltaTables()) {
            return;
        }
        if (isDeltaReader || engine.getTableModeState(tableToken).isDeltaOrSwitchPending()) {
            throw CairoException.nonCritical().put("checkpoint and backup are not supported for Delta tables [table=").put(tableToken).put(']');
        }
    }

    private void checkpointCreate(SqlExecutionCircuitBreaker circuitBreaker, CharSequence checkpointRoot, boolean isIncrementalBackup) throws SqlException {
        try {
            final long startedAt = microClock.getTicks();
            final Lock ddlGate = engine.getDeltaTableCoordinator().getDdlGateLock();
            ddlGate.lock();
            try {
                TableModeGate.checkNoSwitchPendingForCheckpoint(engine);
                if (!startedAtTimestamp.compareAndSet(Numbers.LONG_NULL, startedAt)) {
                    throw SqlException.position(0).put("Waiting for CHECKPOINT RELEASE to be called");
                }
            } finally {
                ddlGate.unlock();
            }

            try {
                isBackupCheckpoint = isIncrementalBackup;

                // Clear checkpoint seqTxns map at the start of each checkpoint
                checkpointSeqTxns.clear();

                path.of(checkpointRoot).concat(configuration.getDbDirectory());
                final int checkpointDbLen = path.size();
                recreateCheckpointDbDir(checkpointRoot, checkpointDbLen);

                // Suspend the WalPurgeJob to prevent WAL _event files from being deleted.
                // This is needed for both incremental and non-incremental backups because
                // mat view refresh intervals are loaded from _event files during checkpoint creation.
                final long timeout = configuration.getCircuitBreakerConfiguration().getQueryTimeout();
                while (!engine.tryLockWalPurgeJob(timeout, TimeUnit.MILLISECONDS)) {
                    circuitBreaker.statefulThrowExceptionIfTrippedNoThrottle();
                }
                ownsWalPurgeJobRunLock = true;

                TableToken tableToken = null;

                try {
                    final ObjHashSet<TableToken> tables = new ObjHashSet<>();
                    final ObjList<TableToken> ordered = new ObjList<>();
                    final ObjHashSet<TableToken> remainingTables = new ObjHashSet<>();

                    try (
                            MemoryCMARW mem = Vm.getCMARWInstance();
                            BlockFileReader matViewFileReader = new BlockFileReader(configuration);
                            BlockFileWriter matViewFileWriter = new BlockFileWriter(ff, configuration.getCommitMode());
                            WalTxnRangeLoader walTxnRangeLoader = new WalTxnRangeLoader(configuration)
                    ) {
                        MatViewStateReader matViewStateReader = null;
                        // Map to track base table seqTxns for mat view interval updates
                        // Key: base table name, Value: seqTxn included in checkpoint
                        final CharSequenceObjHashMap<Long> baseTableSeqTxns = new CharSequenceObjHashMap<>();
                        // List of mat views that need their refresh intervals updated, and the base table name of the
                        // definition each one's checkpoint holds
                        final ObjList<TableToken> matViewsToUpdate = new ObjList<>();
                        final ObjList<String> matViewBaseTableNames = new ObjList<>();

                        for (; ; ) {
                            // Prepare table name registry for copying.
                            path.of(checkpointRoot).concat(configuration.getDbDirectory()).$();
                            tableNameRegistryStore.of(path, 0);
                            path.trimTo(checkpointDbLen).$();

                            engine.getTableTokens(tables, false);
                            engine.getDependentViewGraph().orderByDependentViews(tables, ordered);
                            remainingTables.clear();
                            for (int t = 0, n = ordered.size(); t < n; t++) {
                                remainingTables.add(ordered.getQuick(t));
                            }

                            boolean needsPhase1Retry = false;
                            // Phase 1: Copy metadata files for all tables and record base table seqTxns
                            for (int t = 0, n = ordered.size(); t < n; t++) {
                                tableToken = ordered.get(t);
                                remainingTables.remove(tableToken);
                                if (engine.isTableDropped(tableToken)) {
                                    LOG.info().$("skipping, table is dropped [table=").$(tableToken).I$();
                                    continue;
                                }
                                TableModeGate.checkNotSwitchPending(engine, tableToken, "create checkpoint");
                                checkDeltaTableSupported(tableToken, false);

                                boolean isWalTable = engine.isWalTable(tableToken);
                                path.of(checkpointRoot).concat(configuration.getDbDirectory());
                                LOG.info().$("creating table checkpoint [table=").$(tableToken).I$();

                                path.trimTo(checkpointDbLen).concat(tableToken);
                                final int rootLen = path.size();
                                if (isWalTable) {
                                    path.concat(WalUtils.SEQ_DIR);
                                }
                                if (ff.mkdirs(path.slash(), configuration.getMkDirMode()) != 0) {
                                    throw CairoException.critical(ff.errno()).put("could not create [dir=").put(path).put(']');
                                }

                                // Holds the LV instance for the current outer-loop iteration when
                                // tableToken.isLiveView(); null otherwise. Freeze is set inside the
                                // LV branch of the inner for(;;) and cleared in the finally below,
                                // so _lv.s + _txn + partition data all capture a single consistent
                                // refresh-worker state. Refresh worker observes
                                // isFreezeArmed() at the top of refreshInstance and skips
                                // the cycle.
                                LiveViewInstance freezeLvInstance = null;
                                try {
                                    int deltaMetadataRetries = 0;
                                    for (; ; ) {
                                        if (engine.isTableDropped(tableToken)) {
                                            LOG.info().$("skipping, table is concurrently dropped [table=").$(tableToken).I$();
                                            break;
                                        }
                                        // A retried pass may follow one that left the path on the view's live state file.
                                        path.of(checkpointRoot).concat(configuration.getDbDirectory()).concat(tableToken);

                                        // For mat views, copy view definition and state before copying the underlying table.
                                        // This way, the state copy will never hold a txn number that is newer than what's
                                        // in the table copy (otherwise, such a situation may lead to lost view refresh data).
                                        long mvBaseTableTxn = -1;
                                        // The definition the checkpoint holds, and whether it holds the view's state too.
                                        MatViewDefinition matViewDefinition = null;
                                        boolean isMatViewStateCheckpointed = false;
                                        if (tableToken.isMatView()) {
                                            final DependentViewGraph dependentViewGraph = engine.getDependentViewGraph();
                                            matViewDefinition = dependentViewGraph.getViewDefinition(tableToken);
                                            if (matViewDefinition != null) {
                                                matViewFileWriter.of(path.trimTo(rootLen).concat(MatViewDefinition.MAT_VIEW_DEFINITION_FILE_NAME).$());
                                                MatViewDefinition.append(matViewDefinition, matViewFileWriter);
                                                LOG.info().$("materialized view definition included in the checkpoint [view=").$(tableToken).I$();
                                                // the following call overwrites the path
                                                final boolean matViewStateExists = TableUtils.isMatViewStateFileExists(configuration, path, tableToken.getDirName());
                                                if (matViewStateExists) {
                                                    boolean matViewStateValid = false;
                                                    try {
                                                        matViewFileReader.of(path.of(configuration.getDbRoot()).concat(tableToken.getDirName()).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$());
                                                        matViewStateValid = true;
                                                    } catch (CairoException e) {
                                                        // ApplyWal2TableJob might be creating the mat view state file concurrently, to avoid any
                                                        // concurrency issues we skip copying the mat view state file in this case.
                                                        LOG.info().$("skipping, materialized view state file is not accessible [view=").$(tableToken).I$();
                                                    }

                                                    if (matViewStateValid) {
                                                        if (matViewStateReader == null) {
                                                            matViewStateReader = new MatViewStateReader();
                                                        }
                                                        matViewStateReader.of(matViewFileReader, tableToken);
                                                        mvBaseTableTxn = matViewStateReader.getLastRefreshBaseTxn();
                                                        // restore the path
                                                        path.of(checkpointRoot).concat(configuration.getDbDirectory()).concat(tableToken);

                                                        matViewFileWriter.of(path.concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$());
                                                        MatViewState.append(matViewStateReader, matViewFileWriter);
                                                        isMatViewStateCheckpointed = true;

                                                        LOG.info().$("materialized view state included in the checkpoint [view=").$(tableToken).I$();
                                                    }
                                                } else {
                                                    LOG.info().$("materialized view state not found [view=").$(tableToken).I$();
                                                }
                                            } else {
                                                LOG.info().$("skipping, materialized view is concurrently dropped [view=").$(tableToken).I$();
                                                break;
                                            }
                                            runSeamForTesting(false);
                                        }

                                        if (tableToken.isView()) {
                                            final ViewDefinition viewDefinition = engine.getViewGraph().getViewDefinition(tableToken);
                                            if (viewDefinition != null) {
                                                final long lastTxn = viewDefinition.getSeqTxn();
                                                matViewFileWriter.of(path.trimTo(rootLen).concat(ViewDefinition.VIEW_DEFINITION_FILE_NAME).$());
                                                ViewDefinition.append(viewDefinition, matViewFileWriter);

                                                // A regular view has no stored rows: its captured definition is its entire state.
                                                // ALTER publishes that definition before WAL apply updates the live _txn, and
                                                // another ALTER can move WAL apply past it. Build an empty _txn at the captured
                                                // seqTxn instead of requiring the live file to match. The physical txn starts at
                                                // zero; incremental backups identify view changes by seqTxn.
                                                mem.smallFile(ff, path.trimTo(rootLen).concat(TXN_FILE_NAME).$(), MemoryTag.MMAP_DEFAULT);
                                                TableUtils.createTxn(mem, 0, 0L, lastTxn, 0L, 0L, 0L, 0L, 0L);
                                                mem.close(false);

                                                tableNameRegistryStore.logAddTable(tableToken);
                                                path.trimTo(rootLen).concat(WalUtils.SEQ_DIR);
                                                if (ff.mkdirs(path.slash(), configuration.getMkDirMode()) != 0) {
                                                    throw CairoException.critical(ff.errno()).put("could not create [dir=").put(path).put(']');
                                                }

                                                // Generate _name file from table token (not copied from db_root).
                                                path.trimTo(rootLen).concat(TableUtils.TABLE_NAME_FILE);
                                                mem.smallFile(ff, path.$(), MemoryTag.MMAP_DEFAULT);
                                                TableUtils.createTableNameFile(mem, tableToken.getTableName());

                                                // Copy view _meta file to checkpoint
                                                final Path auxPath = Path.PATH2.get();
                                                auxPath.of(configuration.getDbRoot()).concat(tableToken).concat(TableUtils.META_FILE_NAME).$();
                                                path.of(checkpointRoot).concat(configuration.getDbDirectory()).concat(tableToken).concat(TableUtils.META_FILE_NAME).$();
                                                if (ff.copy(auxPath.$(), path.$()) < 0) {
                                                    throw CairoException.critical(ff.errno()).put("could not copy view metadata file [table=").put(tableToken).put(']');
                                                }

                                                // Copy txn_seq/_meta file to checkpoint
                                                auxPath.of(configuration.getDbRoot()).concat(tableToken).concat(WalUtils.SEQ_DIR).concat(TableUtils.META_FILE_NAME).$();
                                                path.of(checkpointRoot).concat(configuration.getDbDirectory()).concat(tableToken).concat(WalUtils.SEQ_DIR).concat(TableUtils.META_FILE_NAME).$();
                                                if (ff.copy(auxPath.$(), path.$()) < 0) {
                                                    throw CairoException.critical(ff.errno()).put("could not copy view sequencer metadata file [table=").put(tableToken).put(']');
                                                }

                                                // Write txn_seq/_txn to checkpoint
                                                path.of(checkpointRoot).concat(configuration.getDbDirectory()).concat(tableToken).concat(WalUtils.SEQ_DIR);
                                                mem.smallFile(ff, path.concat(TableUtils.CHECKPOINT_SEQ_TXN_FILE_NAME).$(), MemoryTag.MMAP_DEFAULT);
                                                mem.putLong(lastTxn);
                                                mem.close(true, Vm.TRUNCATE_TO_POINTER);

                                                // Record view seqTxn for checkpoint listener
                                                checkpointSeqTxns.put(tableToken.getDirName(), lastTxn);

                                                LOG.info().$("view included in the checkpoint [view=").$(tableToken).I$();
                                            } else {
                                                LOG.info().$("skipping, view is concurrently dropped [view=").$(tableToken).I$();
                                                // Recovery must not see an empty checkpoint table.
                                                path.of(checkpointRoot).concat(configuration.getDbDirectory()).concat(tableToken).$();
                                                if (!ff.rmdir(path)) {
                                                    throw CairoException.critical(ff.errno()).put("could not remove skipped checkpoint view [path=").put(path).put(']');
                                                }
                                            }
                                            break;
                                        }

                                        if (tableToken.isLiveView()) {
                                            // Live views are WAL-backed tables with two authoritative
                                            // sidecars: _lv (immutable definition) and _lv.s (mutable
                                            // state). The derived _checkpoints timeline is deliberately
                                            // excluded and rebuilt locally after restore.
                                            //
                                            // Freeze the view's refresh worker first so _lv.s + the
                                            // standard path's _txn / partition data all capture a
                                            // consistent state. The flag is cleared in the outer
                                            // try/finally below once the inner for(;;) exits for this
                                            // table - covering both the LV-specific copy and the
                                            // fall-through TableReader path.
                                            //
                                            // Freeze exactly once per table. The inner for(;;) can
                                            // re-enter this branch after a reader retry (continue), and
                                            // by then a concurrent DROP may have removed the view from
                                            // the registry so getViewInstance returns null. Reassigning
                                            // freezeLvInstance there would drop the reference to the
                                            // already-frozen instance, the finally below would skip its
                                            // endCheckpoint(), and the view would stay frozen forever
                                            // (a later base-table invalidation would then park in
                                            // waitForUnfrozen() and hang). Keep the first frozen
                                            // reference across retries; startCheckpoint is idempotent.
                                            if (freezeLvInstance == null) {
                                                final LiveViewInstance lvInstance = engine.getLiveViewRegistry().getViewInstance(tableToken.getTableName());
                                                // The registry is keyed by NAME, so a DROP + CREATE in
                                                // this window hands back a different view that merely
                                                // shares the name. Freezing that one while this loop
                                                // copies the old token's directory fences the wrong
                                                // instance and captures a directory nothing is holding
                                                // still. Match on the directory name, which carries the
                                                // table id and so is exact.
                                                if (lvInstance != null
                                                        && Chars.equals(lvInstance.getLiveViewToken().getDirName(), tableToken.getDirName())) {
                                                    if (lvInstance.startCheckpoint(circuitBreaker)) {
                                                        freezeLvInstance = lvInstance;
                                                    } else {
                                                        // Checkpoint/drop handshake, agent side: a concurrent
                                                        // DROP LIVE VIEW has marked this instance dropped and is
                                                        // waiting to tear its files down. Skip the view rather
                                                        // than copy a directory that is about to vanish, mirroring
                                                        // the mat-view concurrently-dropped arm above. Leave
                                                        // freezeLvInstance null so the finally owes no endCheckpoint.
                                                        LiveViewEvent.DATABASE_CHECKPOINT_SKIPPED_CONCURRENT_DROP.info(LOG).$("skipping, live view is concurrently dropped [view=").$(tableToken).I$();
                                                        break;
                                                    }
                                                }
                                            }

                                            // No freeze fences this view (getViewInstance returned null: a
                                            // concurrent DROP LIVE VIEW already unregistered it). If its table
                                            // teardown is under way, skip before touching any file - DROP may be
                                            // deleting _lv / _lv.s right now, and an ff.copy racing that delete
                                            // hard-throws and aborts the whole checkpoint. Narrows the pre-existing
                                            // null-instance window; the standard reader path below applies the same
                                            // isTableDropped guard around the reader open.
                                            if (freezeLvInstance == null && engine.isTableDropped(tableToken)) {
                                                LiveViewEvent.DATABASE_CHECKPOINT_SKIPPED_CONCURRENT_DROP.info(LOG).$("skipping, live view is concurrently dropped [view=").$(tableToken).I$();
                                                break;
                                            }

                                            // The LV-specific copy follows. Standard TableReader path
                                            // copies _meta / _txn / _cv / _name / partitions / wal<n>/
                                            // after fall-through.
                                            final Path auxPath = Path.PATH2.get();

                                            // Copy _lv definition + _lv.s state file. Both are
                                            // skipped when absent, mirroring the mat-view arm above:
                                            // a view the catalogue could not load registers as a
                                            // droppable state_unreadable stub, and one shape of that
                                            // is an _lv.s that vanished alongside a committed _lv
                                            // (CairoEngine's load path raises exactly that). This
                                            // loop has no per-table catch, so hard-throwing on the
                                            // absent file would abort CHECKPOINT CREATE for the whole
                                            // database - one broken view would block every checkpoint
                                            // until an operator dropped it. Skipping reproduces the
                                            // view in the snapshot exactly as broken as it is here:
                                            // the restored database re-derives the same stub from the
                                            // same missing file. A copy that fails for a file that IS
                                            // present still throws - that is a real I/O error and the
                                            // snapshot would be silently incomplete.
                                            auxPath.of(configuration.getDbRoot()).concat(tableToken).concat(LiveViewDefinition.LIVE_VIEW_DEFINITION_FILE_NAME).$();
                                            if (ff.exists(auxPath.$())) {
                                                path.of(checkpointRoot).concat(configuration.getDbDirectory()).concat(tableToken).concat(LiveViewDefinition.LIVE_VIEW_DEFINITION_FILE_NAME).$();
                                                if (ff.copy(auxPath.$(), path.$()) < 0) {
                                                    throw CairoException.critical(ff.errno()).put("could not copy live view definition file [view=").put(tableToken).put(']');
                                                }
                                            } else {
                                                LiveViewEvent.DATABASE_CHECKPOINT_DEFINITION_MISSING.info(LOG).$("live view definition file not found, skipping [view=").$(tableToken).I$();
                                            }

                                            auxPath.of(configuration.getDbRoot()).concat(tableToken).concat(LiveViewState.LIVE_VIEW_STATE_FILE_NAME).$();
                                            if (ff.exists(auxPath.$())) {
                                                path.of(checkpointRoot).concat(configuration.getDbDirectory()).concat(tableToken).concat(LiveViewState.LIVE_VIEW_STATE_FILE_NAME).$();
                                                if (ff.copy(auxPath.$(), path.$()) < 0) {
                                                    throw CairoException.critical(ff.errno()).put("could not copy live view state file [view=").put(tableToken).put(']');
                                                }
                                            } else {
                                                LiveViewEvent.DATABASE_CHECKPOINT_STATE_MISSING.info(LOG).$("live view state file not found, skipping [view=").$(tableToken).I$();
                                            }

                                            LiveViewEvent.DATABASE_CHECKPOINT_INCLUDED.info(LOG).$("live view definition + state included in the checkpoint [view=").$(tableToken).I$();
                                            // Fall through (no break) to the standard WAL-backed-table
                                            // copy below: _meta, _txn, _cv, _name, partition data, and
                                            // wal<n>/ segments come from the TableReader path.
                                        }

                                        TableReader reader = null;
                                        try {
                                            try {
                                                reader = engine.getReaderWithRepair(tableToken);
                                            } catch (EntryLockedException e) {
                                                LOG.info().$("waiting for locked table [table=").$(tableToken).I$();
                                                circuitBreaker.statefulThrowExceptionIfTrippedNoThrottle();
                                                continue;
                                            } catch (CairoException e) {
                                                if (engine.isTableDropped(tableToken)) {
                                                    LOG.info().$("skipping, table is concurrently dropped [table=").$(tableToken).I$();
                                                    break;
                                                }
                                                throw e;
                                            } catch (TableReferenceOutOfDateException e) {
                                                LOG.info().$("retrying, table reference is out of date [table=").$(tableToken).I$();
                                                circuitBreaker.statefulThrowExceptionIfTrippedNoThrottle();
                                                continue;
                                            }

                                            if (matViewDefinition != null && engine.getDependentViewGraph().getViewDefinition(tableToken) != matViewDefinition) {
                                                // A definition event of ALTER MATERIALIZED VIEW ... AS, or SET REFRESH, applied after the
                                                // checkpoint wrote the view's definition, and the reader may hold the transaction past it:
                                                // a restore would never apply it again. Write the view again, in the same order.
                                                LOG.info().$("retrying, materialized view definition changed [view=").$(tableToken).I$();
                                                circuitBreaker.statefulThrowExceptionIfTrippedNoThrottle();
                                                continue;
                                            }

                                            if (matViewDefinition != null && isMatViewBaseOutOfOrder(matViewDefinition, remainingTables)) {
                                                // A concurrent ALTER MATERIALIZED VIEW ... WITH BASE (or base creation/rename) moved
                                                // this view onto a base table that Phase 1 already checkpointed or has not scheduled.
                                                // Restart Phase 1 so dependents are checkpointed before their base tables.
                                                LOG.info().$("restarting checkpoint phase 1, materialized view base table is out of order [view=").$(tableToken)
                                                        .$(", baseTable=").$safe(matViewDefinition.getBaseTableName())
                                                        .I$();
                                                needsPhase1Retry = true;
                                                break;
                                            }

                                            final boolean isDeltaTable = reader.getMetadata().getWriteMode() == TableWriteMode.DELTA_RUNS;
                                            checkDeltaTableSupported(tableToken, isDeltaTable);
                                            long lastTxn = -1;
                                            if (isWalTable) {
                                                // Fetch the sequencer metadata and its last txn before any checkpoint side
                                                // effect, so a table that changed after this reader is captured again.
                                                metadata.clear();
                                                lastTxn = engine.getTableSequencerAPI().getTableMetadata(tableToken, metadata);
                                                if (isDeltaTable) {
                                                    // A Delta capture also needs the sequencer at the reader's structure version.
                                                    if (metadata.getMetadataVersion() != reader.getTxFile().getColumnStructureVersion()) {
                                                        if (engine.getTableSequencerAPI().isSuspended(tableToken) || engine.isWalApplySuspended(tableToken)) {
                                                            throw CairoException.nonCritical()
                                                                    .put("cannot create checkpoint, delta table is suspended with pending schema changes [table=")
                                                                    .put(tableToken)
                                                                    .put(", sequencerMetadataVersion=").put(metadata.getMetadataVersion())
                                                                    .put(", readerStructureVersion=").put(reader.getTxFile().getColumnStructureVersion())
                                                                    .put(']');
                                                        }
                                                        if (deltaMetadataRetries == 0 || (deltaMetadataRetries % 100) == 0) {
                                                            LOG.info().$("retrying, table changed during capture [table=").$(tableToken)
                                                                    .$(", attempt=").$(deltaMetadataRetries + 1)
                                                                    .I$();
                                                        }
                                                        deltaMetadataRetries++;
                                                        circuitBreaker.statefulThrowExceptionIfTrippedNoThrottle();
                                                        reader = Misc.free(reader);
                                                        Os.sleep(10);
                                                        continue;
                                                    }
                                                    // The captured catalogs hold no Runs for transactions accepted after this reader.
                                                    lastTxn = reader.getSeqTxn();
                                                } else {
                                                    if (engine.isTableDropped(tableToken)) {
                                                        LOG.info().$("skipping, table is concurrently dropped [table=").$(tableToken).I$();
                                                        path.of(checkpointRoot).concat(configuration.getDbDirectory()).concat(tableToken).$();
                                                        if (!ff.rmdir(path)) {
                                                            throw CairoException.critical(ff.errno())
                                                                    .put("could not remove skipped checkpoint table [path=").put(path).put(']');
                                                        }
                                                        break;
                                                    }
                                                    TableModeState modeState = engine.getTableModeState(tableToken);
                                                    if (modeState.isDelta()) {
                                                        LOG.info().$("retrying, table switched to Delta during capture [table=").$(tableToken).I$();
                                                        circuitBreaker.statefulThrowExceptionIfTrippedNoThrottle();
                                                        continue;
                                                    }
                                                    if (modeState.isSwitchPending() || engine.getTableSequencerAPI().getPackStartTxn(tableToken) > 0) {
                                                        // Re-read mode in case the switch completed between the two reads.
                                                        if (engine.getTableModeState(tableToken).isDelta()) {
                                                            LOG.info().$("retrying, table switched to Delta during capture [table=").$(tableToken).I$();
                                                            circuitBreaker.statefulThrowExceptionIfTrippedNoThrottle();
                                                            continue;
                                                        }
                                                        throw CairoException.tableModeTransition()
                                                                .put("cannot create checkpoint while Delta table switch is pending [table=")
                                                                .put(tableToken).put(']');
                                                    }
                                                }
                                            }
                                            // restore the path
                                            path.of(checkpointRoot).concat(configuration.getDbDirectory()).concat(tableToken);

                                            // Copy _meta file.
                                            path.trimTo(rootLen).concat(TableUtils.META_FILE_NAME);
                                            mem.smallFile(ff, path.$(), MemoryTag.MMAP_DEFAULT);
                                            reader.getMetadata().dumpTo(mem);
                                            // The checkpoint image is a second producer of a (_meta, _txn) pair, so it owns the
                                            // invariant COMPOSITE_PARTITIONS.md relies on: _meta stamps the composite storage
                                            // version whenever _txn carries composite partition references, the Delta storage
                                            // version whenever it carries Delta state, and the downgrade lock whenever the _cv
                                            // it ships carries a checksum trailer (below). Derive the
                                            // stamp from the files this image ships rather than trusting the bytes dumpTo()
                                            // copied - a pooled reader copy keeps a private _meta snapshot that TableWriter's
                                            // in-place storage version write never reaches, so those bytes can lag their own
                                            // _txn. A Delta-mode table always carries its own marker.
                                            final boolean withChecksums = !configuration.isCommitModeAdaptiveDowngrade();
                                            mem.putInt(
                                                    TableUtils.META_OFFSET_VERSION,
                                                    isDeltaTable
                                                            ? TableUtils.META_FORMAT_VERSION_DELTA
                                                            : ColumnType.storageVersion(
                                                            reader.getTxFile().hasCompositePartitions(),
                                                            reader.getTxFile().hasDeltaState(),
                                                            withChecksums
                                                    )
                                            );
                                            mem.close(false);
                                            // Copy _txn file.
                                            path.trimTo(rootLen).concat(TXN_FILE_NAME);
                                            mem.smallFile(ff, path.$(), MemoryTag.MMAP_DEFAULT);
                                            reader.getTxFile().dumpTo(mem);
                                            mem.close(false);
                                            // Copy _cv file.
                                            path.trimTo(rootLen).concat(TableUtils.COLUMN_VERSION_FILE_NAME);
                                            mem.smallFile(ff, path.$(), MemoryTag.MMAP_DEFAULT);
                                            reader.getColumnVersionReader().dumpTo(mem, withChecksums);
                                            mem.close(false);

                                            // Generate _name file from table token (not copied from db_root).
                                            path.trimTo(rootLen).concat(TableUtils.TABLE_NAME_FILE);
                                            mem.smallFile(ff, path.$(), MemoryTag.MMAP_DEFAULT);
                                            TableUtils.createTableNameFile(mem, tableToken.getTableName());

                                            long txn = reader.getTxn();
                                            long seqTxn = reader.getSeqTxn();
                                            TxnScoreboard scoreboard = engine.getTxnScoreboard(tableToken);
                                            // checkpointCreate() entered checkpoint mode before it opened this reader.
                                            // Checkpoint mode blocks reclamation after this source reader closes.
                                            if (!scoreboard.incrementTxn(TxnScoreboard.CHECKPOINT_ID, txn, seqTxn)) {
                                                throw CairoException.nonCritical().put("cannot lock table for checkpoint [table=").put(tableToken).put(']');
                                            }
                                            scoreboardTxns.add(txn);
                                            scoreboardTxns.add(
                                                    Numbers.encodeLowHighInts(
                                                            reader.getMetadata().getPartitionBy(),
                                                            reader.getMetadata().getTimestampType()
                                                    )
                                            );
                                            scoreboards.add(scoreboard);

                                            deltaCheckpoint.capture(reader, path.trimTo(rootLen), circuitBreaker);

                                            if (isWalTable) {
                                                // Add entry to table name registry copy.
                                                tableNameRegistryStore.logAddTable(tableToken, isDeltaTable);

                                                // Record the seqTxn for this table (may be a base table for mat views)
                                                baseTableSeqTxns.put(tableToken.getTableName(), seqTxn);

                                                if (isIncrementalBackup) {
                                                    BackupSeqPartLock seqPartLock = engine.getBackupSeqPartLock();
                                                    seqPartLock.lock(tableToken, seqTxn);
                                                }

                                                // Dump the sequencer metadata fetched above. lastTxn is stored separately:
                                                // restore lowers the sequencer to it.
                                                path.trimTo(rootLen).concat(WalUtils.SEQ_DIR);
                                                metadata.switchTo(path, path.size(), true); // dump sequencer metadata to checkpoint's  "db/tableName/txn_seq/_meta"
                                                metadata.close(true, Vm.TRUNCATE_TO_POINTER);

                                                mem.smallFile(ff, path.concat(TableUtils.CHECKPOINT_SEQ_TXN_FILE_NAME).$(), MemoryTag.MMAP_DEFAULT);
                                                // write lastTxn to the end of checkpoint's "db/tableName/txn_seq/_txn"
                                                // This is not main table _txn file but an additional one 8 bytes file that stores
                                                // the sequencer txn of the snapshot sequencer metadata
                                                mem.putLong(lastTxn);
                                                mem.close(true, Vm.TRUNCATE_TO_POINTER);

                                                if (tableToken.isLiveView()) {
                                                    // Carry the SEQUENCER-dir _lv marker. It is a distinct file
                                                    // from the table-dir _lv the live-view branch above copies,
                                                    // and it is the one that classifies a live view from on-disk
                                                    // state alone: enterprise replication stats
                                                    // <table>/txn_seq/_lv both to answer a table's replication
                                                    // status while its token is unresolved and to classify a
                                                    // downloaded table on a fresh replica, and the primary's
                                                    // sequencer-meta upload ships that copy as the view's
                                                    // replication-visible definition. Omitting it makes every
                                                    // restored live view read back as a plain WAL table, so its
                                                    // node-local WAL replicates as ordinary data and no node runs
                                                    // a local refresh. Copied here rather than in the live-view
                                                    // branch because the checkpoint's txn_seq dir only exists once
                                                    // the sequencer metadata dump above has created it.
                                                    //
                                                    // Exists-guarded like the table-dir sidecars: a view the
                                                    // catalogue could not load must not abort CHECKPOINT CREATE
                                                    // for the whole database.
                                                    final Path seqAuxPath = Path.PATH2.get();
                                                    seqAuxPath.of(configuration.getDbRoot()).concat(tableToken).concat(WalUtils.SEQ_DIR)
                                                            .concat(LiveViewDefinition.LIVE_VIEW_DEFINITION_FILE_NAME).$();
                                                    if (ff.exists(seqAuxPath.$())) {
                                                        path.trimTo(rootLen).concat(WalUtils.SEQ_DIR)
                                                                .concat(LiveViewDefinition.LIVE_VIEW_DEFINITION_FILE_NAME).$();
                                                        if (ff.copy(seqAuxPath.$(), path.$()) < 0) {
                                                            throw CairoException.critical(ff.errno())
                                                                    .put("could not copy live view sequencer definition file [view=")
                                                                    .put(tableToken).put(']');
                                                        }
                                                    } else {
                                                        LiveViewEvent.DATABASE_CHECKPOINT_SEQUENCER_DEFINITION_MISSING.info(LOG).$("live view sequencer definition file not found, skipping [view=")
                                                                .$(tableToken).I$();
                                                    }
                                                    // Deliberately NO checkpointSeqTxns entry. That map's only
                                                    // consumer is onCheckpointReleased, which enterprise
                                                    // replication turns into an object-store cleanup cutoff
                                                    // ("clean every object up to this txn"). A live view holds
                                                    // node-local data: its WAL is never uploaded, so the store has
                                                    // no per-txn objects to clean up TO, while this lastTxn is the
                                                    // local seqTxn its own refresh keeps advancing. The cleaner
                                                    // reads a cutoff above the last object txn as inconsistent
                                                    // records and skips the table, so recording one buys nothing.
                                                    // A dropped live view is still reclaimed -- the cleaner's
                                                    // dropped-table arm needs no cutoff.
                                                } else {
                                                    // Record WAL table seqTxn for checkpoint listener
                                                    checkpointSeqTxns.put(tableToken.getDirName(), lastTxn);
                                                }
                                            }

                                            LogRecord logRecord = LOG.info().$("table included in the checkpoint [table=").$(tableToken)
                                                    .$(", txn=").$(txn)
                                                    .$(", seqTxn=").$(seqTxn);
                                            if (tableToken.isMatView()) {
                                                logRecord.$(", mvBaseTableTxn=").$(mvBaseTableTxn);
                                            }
                                            logRecord.I$();
                                            if (isMatViewStateCheckpointed) {
                                                // Mark this mat view for potential interval update in phase 2
                                                matViewsToUpdate.add(tableToken);
                                                matViewBaseTableNames.add(matViewDefinition.getBaseTableName());
                                            }
                                            final Consumer<TableToken> tableSeam = onTableCheckpointedForTesting;
                                            if (tableSeam != null) {
                                                tableSeam.accept(tableToken);
                                            }
                                            break;
                                        } finally {
                                            Misc.free(reader);
                                        }
                                    }
                                } finally {
                                    if (freezeLvInstance != null) {
                                        freezeLvInstance.endCheckpoint();
                                    }
                                }
                                if (needsPhase1Retry) {
                                    break;
                                }
                            }

                            if (!needsPhase1Retry) {
                                break;
                            }

                            // Reset Phase 1 artifacts and locks before retrying with updated dependency order.
                            circuitBreaker.statefulThrowExceptionIfTrippedNoThrottle();
                            tableToken = null;
                            mem.close(false);
                            matViewFileReader.close();
                            matViewFileWriter.close();
                            tableNameRegistryStore.close();
                            deltaCheckpoint.close();
                            releaseScoreboardTxns(false);
                            if (isIncrementalBackup) {
                                engine.getBackupSeqPartLock().clear();
                                engine.getBackupSeqPartLock().onLocked();
                            }
                            checkpointSeqTxns.clear();
                            baseTableSeqTxns.clear();
                            matViewsToUpdate.clear();
                            matViewBaseTableNames.clear();
                            recreateCheckpointDbDir(checkpointRoot, checkpointDbLen);
                        }

                        // Update mat view states with missing refresh intervals
                        // This is only needed for incremental backups when WAL base table _event files are
                        // not copied to with the checkpoint.
                        if (isIncrementalBackup) {
                            runSeamForTesting(true);
                            updateMatViewRefreshIntervals(
                                    checkpointRoot,
                                    matViewsToUpdate,
                                    matViewBaseTableNames,
                                    baseTableSeqTxns,
                                    matViewFileReader,
                                    matViewFileWriter,
                                    walTxnRangeLoader
                            );
                        }

                        circuitBreaker.statefulThrowExceptionIfTrippedNoThrottle();

                        path.of(checkpointRoot).concat(configuration.getDbDirectory()).concat(TableUtils.CHECKPOINT_META_FILE_NAME);
                        mem.smallFile(ff, path.$(), MemoryTag.MMAP_DEFAULT);
                        mem.putStr(configuration.getSnapshotInstanceId());
                        mem.close();

                        // Copy _preferences~store if it exists (contains WebConsole instance name, etc.)
                        SettingsStore settingsStore = engine.getSettingsStore();
                        if (settingsStore.getVersion() > 0) {
                            path.of(checkpointRoot).concat(configuration.getDbDirectory()).concat(SettingsStore.PREFERENCES_FILE_NAME).$();
                            settingsStore.persistTo(path.$(), ff, configuration.getCommitMode());
                            LOG.info().$("_preferences~store included in the checkpoint").$();
                        }

                        // Flush dirty pages and filesystem metadata to disk
                        if (!isIncrementalBackup && ff.sync() != 0) {
                            throw CairoException.critical(ff.errno()).put("Could not sync");
                        }
                        LOG.info().$("checkpoint created").$();
                    }
                } catch (Throwable e) {
                    engine.getBackupSeqPartLock().clear();
                    // Resume the WalPurgeJob
                    if (ownsWalPurgeJobRunLock) {
                        engine.unlockWalPurgeJob();
                        ownsWalPurgeJobRunLock = false;
                    }
                    var log = LOG.error().$("cannot create checkpoint [e=").$(e);
                    if (tableToken != null) {
                        log.$(", table=").$(tableToken);
                    }
                    log.I$();
                    if (e instanceof CairoException ex && tableToken != null) {
                        // Copy exception message in case the exception instance is re-used
                        StringSink ss = Misc.getThreadLocalSink();
                        ss.put(ex.getFlyweightMessage());

                        throw CairoException.critical(ex.errno).put("error creating checkpoint [table=")
                                .put(tableToken).put(", error=").put(ss)
                                .put(']');
                    }
                    throw e;
                } finally {
                    tableNameRegistryStore.close();
                }
            } catch (Throwable e) {
                startedAtTimestamp.set(Numbers.LONG_NULL);
                deltaCheckpoint.close();
                releaseScoreboardTxns(false);
                // Remove partial checkpoint contents (including any _checkpoint_meta) so a
                // failed or cancelled checkpoint cannot trigger recovery rollback on restart.
                try {
                    removeCheckpointDbDir(checkpointRoot);
                } catch (Throwable suppressed) {
                    e.addSuppressed(suppressed);
                }
                throw e;
            }
        } finally {
            if (isIncrementalBackup && ownsWalPurgeJobRunLock) {
                engine.unlockWalPurgeJob();
                ownsWalPurgeJobRunLock = false;
            }
            lock.unlock();
        }
    }

    private boolean isMatViewBaseOutOfOrder(MatViewDefinition matViewDefinition, ObjHashSet<TableToken> remainingTables) {
        final TableToken baseTableToken = engine.getTableTokenIfExists(matViewDefinition.getBaseTableName());
        if (baseTableToken == null || engine.isTableDropped(baseTableToken) || !baseTableToken.isWal() || engine.getTableModeState(baseTableToken).isDeltaOrSwitchPending() || baseTableToken.isView()) {
            return false;
        }
        if (remainingTables.contains(baseTableToken)) {
            return false;
        }
        return !engine.getDependentViewGraph().isOnDependencyLoop(matViewDefinition);
    }

    // Rewrites the checkpointed state of an invalid view with its backlog marked lost, keeping the rest of the state.
    private void markCheckpointedBacklogLost(
            CharSequence checkpointRoot,
            TableToken matViewToken,
            MatViewStateReader matViewStateReader,
            BlockFileWriter matViewFileWriter,
            String cause
    ) {
        matViewStateReader.setBacklogLostReason(cause);
        path.of(checkpointRoot).concat(configuration.getDbDirectory()).concat(matViewToken).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$();
        matViewFileWriter.of(path.$());
        MatViewState.append(matViewStateReader, matViewFileWriter);
        LOG.info().$("marked materialized view backlog lost in the checkpoint [view=").$(matViewToken)
                .$(", reason=").$(cause)
                .I$();
    }

    private void recreateCheckpointDbDir(CharSequence checkpointRoot, int checkpointDbLen) {
        removeCheckpointDbDir(checkpointRoot);
        // recreate the checkpoint's "db" dir.
        path.of(checkpointRoot).concat(configuration.getDbDirectory()).slash$();
        if (ff.mkdirs(path, configuration.getMkDirMode()) != 0) {
            throw CairoException.critical(ff.errno()).put("Could not create [dir=").put(path).put(']');
        }
    }

    private void removeCheckpointDbDir(CharSequence checkpointRoot) {
        path.of(checkpointRoot).concat(configuration.getDbDirectory());
        final int checkpointDbLen = path.size();
        if (ff.exists(path.slash$())) {
            path.trimTo(checkpointDbLen).$();
            if (!ff.rmdir(path)) {
                throw CairoException.critical(ff.errno()).put("Could not remove checkpoint dir [dir=").put(path).put(']');
            }
        }
    }

    private void releaseScoreboardTxns(boolean schedulePartitionPurge) {
        for (int i = 0, n = scoreboards.size(); i < n; i++) {
            long txn = scoreboardTxns.get(2 * i);
            TxnScoreboard scoreboard = scoreboards.getQuick(i);
            scoreboard.releaseTxn(TxnScoreboard.CHECKPOINT_ID, txn);

            if (schedulePartitionPurge && scoreboard.isOutdated(txn)) {
                long raw = scoreboardTxns.getQuick(2 * i + 1);
                int partitionBy = Numbers.decodeLowInt(raw);
                int timestampType = Numbers.decodeHighInt(raw);
                TableUtils.schedulePurgeO3Partitions(messageBus, scoreboard.getTableToken(), timestampType, partitionBy);
            }
        }
        scoreboardTxns.clear();
        Misc.freeObjList(scoreboards);
        scoreboards.clear();
    }

    /**
     * Updates mat view states in the checkpoint with missing refresh intervals.
     * This ensures the checkpoint mat view state includes intervals up to the checkpoint base table txn,
     * so that after restore the mat view can do an incremental refresh instead of a full refresh.
     */
    private void updateMatViewRefreshIntervals(
            CharSequence checkpointRoot,
            ObjList<TableToken> matViewsToUpdate,
            ObjList<String> matViewBaseTableNames,
            CharSequenceObjHashMap<Long> baseTableSeqTxns,
            BlockFileReader matViewFileReader,
            BlockFileWriter matViewFileWriter,
            WalTxnRangeLoader walTxnRangeLoader
    ) {
        final LongList intervals = new LongList();
        MatViewStateReader matViewStateReader = null;

        for (int m = 0, n = matViewsToUpdate.size(); m < n; m++) {
            TableToken matViewToken = matViewsToUpdate.get(m);
            final DependentViewGraph dependentViewGraph = engine.getDependentViewGraph();
            if (dependentViewGraph.getViewDefinition(matViewToken) == null) {
                continue;
            }

            // The base table of the definition the checkpoint holds: the checkpointed state is positioned on it. A base
            // change of ALTER MATERIALIZED VIEW ... WITH BASE that applied since would otherwise merge another table's
            // intervals and transaction number into that state.
            final String baseTableName = matViewBaseTableNames.getQuick(m);
            final Long checkpointBaseSeqTxn = baseTableSeqTxns.get(baseTableName);
            if (checkpointBaseSeqTxn == null) {
                // Base table not in checkpoint (might be non-WAL or dropped)
                continue;
            }

            // Re-read the mat view state from checkpoint
            path.of(checkpointRoot).concat(configuration.getDbDirectory()).concat(matViewToken).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$();
            if (!ff.exists(path.$())) {
                continue;
            }

            matViewFileReader.of(path.$());
            if (matViewStateReader == null) {
                matViewStateReader = new MatViewStateReader();
            }
            matViewStateReader.of(matViewFileReader, matViewToken);

            // An invalid view keeps a backlog while it is tracked, see MatViewBacklog: the gap's intervals join it as
            // they join a valid view's cache. A lost backlog, or a state without a base table id, tracks nothing.
            final boolean isBacklog = matViewStateReader.isInvalid();
            if (isBacklog && (matViewStateReader.getBacklogLostReason() != null
                    || matViewStateReader.getBaseTableId() == MatViewState.BASE_TABLE_ID_UNKNOWN)) {
                continue;
            }

            // Check if we need to update intervals
            final long mvLastRefreshTxn = Math.max(
                    matViewStateReader.getLastRefreshBaseTxn(),
                    matViewStateReader.getRefreshIntervalsBaseTxn()
            );

            if (mvLastRefreshTxn < 0) {
                // Mat view never refreshed: it tracks no backlog, and its first refresh after the restore builds it
                continue;
            }

            if (isBacklog && !MatViewBacklog.isSameBaseTable(engine, matViewStateReader.getBaseTableId(), engine.getTableTokenIfExists(baseTableName))) {
                // The backlog belongs to one base table. A table under the base's name with another id replaced it, and
                // the backlog's transaction numbers are not that table's: the backlog is lost, also when the view's
                // position is not behind the replacing table's last transaction.
                LOG.info().$("base table was replaced, materialized view backlog is lost in the checkpoint [view=").$(matViewToken)
                        .$(", baseTable=").$safe(baseTableName)
                        .$(", stateBaseTableId=").$(matViewStateReader.getBaseTableId())
                        .I$();
                markCheckpointedBacklogLost(checkpointRoot, matViewToken, matViewStateReader, matViewFileWriter, MatViewBacklog.LOST_BASE_TABLE_REPLACED);
                continue;
            }

            if (mvLastRefreshTxn >= checkpointBaseSeqTxn) {
                // Mat view is up to date with checkpoint base table txn
                continue;
            }
            // Load missing intervals from WAL transactions
            try {
                TableToken baseTableToken = engine.verifyTableName(baseTableName);
                final int baseTableId = matViewStateReader.getBaseTableId();
                if (baseTableId != MatViewState.BASE_TABLE_ID_UNKNOWN && baseTableId != baseTableToken.getTableId()) {
                    // The view's refresh position belongs to a base table that another table replaced. Its
                    // transactions are not the view's to merge; the restored view's first refresh finds the
                    // replaced base and invalidates the view.
                    LOG.info().$("base table was replaced, not merging its refresh intervals into materialized view state [view=").$(matViewToken)
                            .$(", baseTable=").$(baseTableToken)
                            .$(", stateBaseTableId=").$(baseTableId)
                            .I$();
                    continue;
                }
                intervals.clear();
                try {
                    walTxnRangeLoader.load(engine, Path.PATH.get(), baseTableToken, intervals, mvLastRefreshTxn, checkpointBaseSeqTxn);
                } catch (CairoException e) {
                    if (!isBacklog) {
                        throw e;
                    }
                    // The restored view could not catch up on the gap, so its backlog is lost in the checkpoint.
                    LOG.error().$("could not load missing refresh intervals for materialized view backlog [view=").$(matViewToken)
                            .$(", baseTable=").$safe(baseTableName)
                            .$(", error=").$safe(e.getFlyweightMessage())
                            .I$();
                    markCheckpointedBacklogLost(checkpointRoot, matViewToken, matViewStateReader, matViewFileWriter, MatViewBacklog.LOST_BASE_TABLE_WAL_MISSING);
                    continue;
                }
                // The TRUNCATE cut, as in the refresh: when the gap holds a base TRUNCATE, the loader keeps only
                // the intervals after it, and the view's cached intervals, which all predate it, go too. Otherwise
                // the restored view would recompute pre-truncate intervals against a base that no longer holds
                // their rows, and delete the view's rows there.
                final boolean hasTruncate = walTxnRangeLoader.hasTruncate();

                if (intervals.size() > 0) {
                    if (!hasTruncate) {
                        // Merge with existing intervals
                        final int dividerIndex = intervals.size();
                        intervals.addAll(matViewStateReader.getRefreshIntervals());
                        IntervalUtils.unionInPlace(intervals, dividerIndex);
                    }

                    // Cap the number of intervals
                    final int cacheCapacity = configuration.getMatViewMaxRefreshIntervals() << 1;
                    if (intervals.size() > cacheCapacity) {
                        intervals.setQuick(cacheCapacity - 1, intervals.getQuick(intervals.size() - 1));
                        intervals.setPos(cacheCapacity);
                    }
                }

                // Rewrite the mat view state with updated intervals
                path.of(checkpointRoot).concat(configuration.getDbDirectory()).concat(matViewToken).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$();
                matViewFileWriter.of(path.$());
                MatViewState.append(
                        matViewStateReader.getLastRefreshTimestampUs(),
                        matViewStateReader.getLastRefreshBaseTxn(),
                        matViewStateReader.isInvalid(),
                        matViewStateReader.getInvalidationReason(),
                        matViewStateReader.getLastPeriodHi(),
                        intervals.size() > 0 || hasTruncate ? intervals : matViewStateReader.getRefreshIntervals(),
                        checkpointBaseSeqTxn,
                        matViewStateReader.getBackfillFrontier(),
                        matViewStateReader.getFrozenBoundaryFloor(),
                        matViewStateReader.getFrozenBoundaryLimitHoursOrMonths(),
                        matViewStateReader.getBackfillBucketEnd(),
                        baseTableId,
                        matViewStateReader.getBacklogLostReason(),
                        matViewFileWriter
                );

                LOG.info().$("updated materialized view state with missing refresh intervals [view=").$(matViewToken)
                        .$(", fromTxn=").$(mvLastRefreshTxn)
                        .$(", toTxn=").$(checkpointBaseSeqTxn)
                        .$(", intervalCount=").$(intervals.size() / 2)
                        .I$();
            } catch (CairoException e) {
                // Log warning but don't fail the checkpoint - the mat view will do a full refresh on restore
                LOG.error().$("could not load missing refresh intervals for mat view [view=").$(matViewToken)
                        .$(", baseTable=").$(baseTableName)
                        .$(", error=").$(e.getFlyweightMessage())
                        .I$();
            }
        }
    }

    void checkpointCreate(SqlExecutionCircuitBreaker circuitBreaker, boolean isLegacy, boolean incrementalBackup) throws SqlException {
        // Windows doesn't support sync() system call.
        if (!incrementalBackup && Os.isWindows()) {
            if (isLegacy) {
                throw SqlException.position(0).put("Snapshot is not supported on Windows");
            }
            throw SqlException.position(0).put("Checkpoint is not supported on Windows");
        }

        // Refuse before replacing either an existing checkpoint or a legacy snapshot.
        TableModeGate.checkNoSwitchPendingForCheckpoint(engine);
        final ObjHashSet<TableToken> tables = new ObjHashSet<>();
        engine.getTableTokens(tables, false);
        for (int i = 0, n = tables.size(); i < n; i++) {
            checkDeltaTableSupported(tables.get(i), false);
        }

        if (!lock.tryLock()) {
            if (isLegacy) {
                throw SqlException.position(0).put("Another snapshot command is in progress");
            }
            throw SqlException.position(0).put("Another checkpoint command is in progress");
        }
        CharSequence checkpointRoot = isLegacy ? configuration.getLegacyCheckpointRoot() : configuration.getCheckpointRoot();

        if (isLegacy) {
            path.of(configuration.getCheckpointRoot());
            if (ff.exists(path.$())) {
                LOG.info().$("removing checkpoint directory to create legacy snapshot [path=").$(path).I$();
                ff.rmdir(path);
            }
        }
        checkpointCreate(circuitBreaker, checkpointRoot, incrementalBackup);
    }

    void checkpointRelease() throws SqlException {
        if (!lock.tryLock()) {
            throw SqlException.position(0).put("Another checkpoint command is in progress");
        }
        try {
            deltaCheckpoint.close();
            releaseScoreboardTxns(true);

            // Notify checkpoint listener with checkpoint timestamp and collected seqTxns
            // Skip for backup checkpoints - backups use manifest-based cleanup, not checkpoint history
            if (!isBackupCheckpoint) {
                try {
                    engine.getCheckpointListener().onCheckpointReleased(startedAtTimestamp.get(), checkpointSeqTxns);
                } catch (Throwable th) {
                    LOG.error().$("checkpoint listener failed on release [error=").$(th).I$();
                }
            }

            // Delete checkpoint's "db" directory.
            path.of(configuration.getCheckpointRoot()).concat(configuration.getDbDirectory()).$();
            ff.rmdir(path); // it's fine to ignore errors here

            // Delete snapshot's "db" directory.
            path.of(configuration.getLegacyCheckpointRoot()).concat(configuration.getDbDirectory()).$();
            ff.rmdir(path); // it's fine to ignore errors here

            // Clear backup seq part locks before resuming WalPurgeJob,
            // so the purge job never sees stale lock entries.
            engine.getBackupSeqPartLock().clear();

            // Resume the WalPurgeJob
            if (ownsWalPurgeJobRunLock) {
                try {
                    engine.unlockWalPurgeJob();
                    ownsWalPurgeJobRunLock = false;
                } catch (IllegalStateException ignore) {
                    // not an error here
                    // checkpointRelease() can be called several time in a row.
                }
            }

            // reset checkpoint-in-flight flag.
            startedAtTimestamp.set(Numbers.LONG_NULL);
        } finally {
            lock.unlock();
        }
    }

    void completeRecovery() {
        if (!hasRecoveredCheckpoint || recoveredCheckpointDir == null) {
            return;
        }
        final FilesFacade ff = configuration.getFilesFacade();
        try (Path path = new Path()) {
            // Remove the trigger and make its removal durable first. A crash after this point can leave an inert
            // checkpoint directory, but never a trigger that points at a deleted checkpoint.
            path.of(configuration.getInstallRoot()).concat(TableUtils.RESTORE_FROM_CHECKPOINT_TRIGGER_FILE_NAME);
            if (hasRecoveredCheckpointTrigger
                    && ff.exists(path.$())
                    && !ff.removeQuiet(path.$())
                    && ff.exists(path.$())) {
                throw CairoException.critical(ff.errno())
                        .put("could not remove restore trigger file. file permission issues? [file=").put(path).put(']');
            }
            syncRestoredState(ff, path.of(configuration.getInstallRoot()), false);

            path.of(recoveredCheckpointDir);
            if (ff.exists(path.$()) && !ff.rmdir(path)) {
                throw CairoException.critical(ff.errno())
                        .put("could not remove checkpoint dir [dir=").put(path)
                        .put(", errno=").put(ff.errno()).put(']');
            }
            syncRestoredState(ff, path.of(recoveredCheckpointDir).parent(), false);
            recoveredCheckpointDir = null;
            hasRecoveredCheckpointTrigger = false;
        }
    }

    void recover() {
        hasRecoveredCheckpoint = false;
        recoveredCheckpointDir = null;
        hasRecoveredCheckpointTrigger = false;
        if (!configuration.isCheckpointRecoveryEnabled()) {
            return;
        }

        final FilesFacade ff = configuration.getFilesFacade();
        final CharSequence installRoot = configuration.getInstallRoot();
        final CharSequence dbRoot = configuration.getDbRoot();
        final CharSequence checkpointRoot = configuration.getCheckpointRoot();
        final CharSequence legacyCheckpointRoot = configuration.getLegacyCheckpointRoot();

        try (
                Path srcPath = new Path();
                Path dstPath = new Path();
                MemoryCMARW memFile = Vm.getCMARWInstance();
                TableSnapshotRestore recoveryAgent = new TableSnapshotRestore(configuration)
        ) {
            // use current checkpoint root if it exists and don't
            // bother checking that legacy path is there or not

            srcPath.of(checkpointRoot);
            if (!ff.exists(srcPath.$())) {
                srcPath.of(legacyCheckpointRoot);

                // check if a legacy path exists, in case it doesn't,
                // we should report errors against the current checkpoint root
                if (!ff.exists(srcPath.$())) {
                    srcPath.of(checkpointRoot);
                }
            }

            srcPath.concat(configuration.getDbDirectory());
            final int checkpointRootLen = srcPath.size();

            dstPath.of(installRoot).concat(TableUtils.RESTORE_FROM_CHECKPOINT_TRIGGER_FILE_NAME);
            boolean triggerExists = ff.exists(dstPath.$());

            // Check if the checkpoint dir exists.
            if (!ff.exists(srcPath.slash$())) {
                if (triggerExists) {
                    throw CairoException.nonCritical().put("checkpoint trigger file found, but the checkpoint directory does not exist [dir=").put(srcPath).put(", trigger=").put(dstPath).put(']');
                }
                return;
            }

            // Check if the checkpoint metadata file exists.
            // legacy file first:
            srcPath.trimTo(checkpointRootLen).concat(TableUtils.CHECKPOINT_LEGACY_META_FILE_NAME);

            if (!ff.exists(srcPath.$())) {
                // now the current metadata file
                srcPath.trimTo(checkpointRootLen).concat(TableUtils.CHECKPOINT_META_FILE_NAME);
            }

            if (!ff.exists(srcPath.$())) {
                if (triggerExists) {
                    throw CairoException.nonCritical().put("checkpoint trigger file found, but the checkpoint metadata file does not exist [file=").put(srcPath).put(", trigger=").put(dstPath).put(']');
                }
                return;
            }

            // Check if the snapshot instance id is different from what's in the snapshot.
            memFile.smallFile(ff, srcPath.$(), MemoryTag.MMAP_DEFAULT);

            final CharSequence currentInstanceId = configuration.getSnapshotInstanceId();
            CharSequence snapshotInstanceId = memFile.getStrA(0);
            if (Chars.empty(snapshotInstanceId)) {
                // Check _snapshot.txt file too reading it as a text file.
                srcPath.trimTo(checkpointRootLen).concat(TableUtils.CHECKPOINT_LEGACY_META_FILE_NAME_TXT);
                String snapshotInstanceIdRaw = TableUtils.readText(ff, srcPath.$());
                if (snapshotInstanceIdRaw != null) {
                    snapshotInstanceId = snapshotInstanceIdRaw.trim();
                }
            }

            if (!triggerExists
                    && (
                    Chars.empty(currentInstanceId)
                            || Chars.empty(snapshotInstanceId)
                            || Chars.equals(currentInstanceId, snapshotInstanceId)
            )
            ) {
                LOG.info()
                        .$("skipping recovery from checkpoint [currentId=").$(currentInstanceId)
                        .$(", previousId=").$(snapshotInstanceId)
                        .I$();
                return;
            }

            // OK, we need to recover from the snapshot.
            if (triggerExists) {
                LOG.info().$("starting checkpoint recovery [trigger=file]").$();
            } else {
                LOG.info()
                        .$("starting checkpoint recovery [trigger=snapshot id")
                        .$(", currentId=").$(currentInstanceId)
                        .$(", previousId=").$(snapshotInstanceId)
                        .I$();
            }

            dstPath.of(dbRoot);
            final int rootLen = dstPath.size();

            // First delete all table name registry files in dst.
            srcPath.trimTo(checkpointRootLen).$();
            final int snapshotDbLen = srcPath.size();

            deltaCheckpoint.startRestore();
            recoveryAgent.restoreTableRegistry(srcPath, dstPath, snapshotDbLen, rootLen, nameSink);

            AtomicInteger recoveredMetaFiles = new AtomicInteger();
            AtomicInteger recoveredWalFiles = new AtomicInteger();
            AtomicInteger symbolFilesCount = new AtomicInteger();
            srcPath.trimTo(checkpointRootLen);

            try {
                ff.iterateDir(
                        srcPath.$(), (pUtf8NameZ, type) -> {
                            if (ff.isDirOrSoftLinkDirNoDots(srcPath, snapshotDbLen, pUtf8NameZ, type)) {
                                dstPath.trimTo(rootLen).concat(pUtf8NameZ);

                                deltaCheckpoint.restore(ff, srcPath, dstPath);
                                recoveryAgent.restoreTableFiles(
                                        srcPath,
                                        dstPath,
                                        recoveredMetaFiles,
                                        recoveredWalFiles,
                                        symbolFilesCount,
                                        configuration.getCheckpointRecoveryRebuildColumnIndexes()
                                );
                            }
                        }
                );

                restorePreferencesStore(ff, dstPath, rootLen, srcPath, snapshotDbLen);
                removeNonCheckpointedTableDirs(ff, dstPath, rootLen, srcPath, snapshotDbLen);
            } catch (Throwable e) {
                LOG.error().$("error during checkpoint recovery, aborting async tasks [error=").$(e).I$();
                recoveryAgent.abortParallelTasks();
                try {
                    recoveryAgent.finalizeParallelTasks();
                } catch (Throwable drainError) {
                    // surface the original recovery failure; finalizeParallelTasks
                    // has already logged every task error
                    LOG.error().$("error finalizing parallel tasks during recovery abort [error=").$(drainError).I$();
                }
                throw e;
            } finally {
                // Every table has passed through the Delta adapter; free its restore scratch.
                deltaCheckpoint.close();
            }

            recoveryAgent.finalizeParallelTasks();
            hasRecoveredCheckpoint = true;
            LOG.info()
                    .$("checkpoint recovered [metaFilesCount=").$(recoveredMetaFiles.get())
                    .$(", walFilesCount=").$(recoveredWalFiles.get())
                    .$(", symbolFilesCount=").$(symbolFilesCount.get())
                    .I$();

            // Notify the checkpoint listener that restore is complete
            try {
                engine.getCheckpointListener().onCheckpointRestoreComplete();
            } catch (RuntimeException ex) {
                LOG.critical().$("checkpoint listener failed on restore complete [error=").$(ex).I$();
            }

            // Make the restored cut durable, but keep the checkpoint and the trigger until RecoveryCoordinator
            // has run (completeRecovery() removes them), so a crash in between repeats the restore.
            srcPath.trimTo(checkpointRootLen).$();
            memFile.close();
            syncRestoredState(ff, dstPath.trimTo(rootLen), true);
            recoveredCheckpointDir = srcPath.toString();
            hasRecoveredCheckpointTrigger = triggerExists;
        }
    }
}
