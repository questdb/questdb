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

import io.questdb.cairo.idx.BitmapIndexUtils;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.cairo.sql.PartitionFrameState;
import io.questdb.griffin.PurgingOperator;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Chars;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Rows;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.tasks.ColumnPurgeTask;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.Closeable;
import java.util.function.ObjIntConsumer;

import static io.questdb.cairo.TableUtils.TXN_FILE_NAME;

public class ColumnPurgeOperator implements Closeable {
    /**
     * {@link #readGeometryGenerationFirstWriterTxn} read the record at offset 0 of {@code _geometry.<generation>}
     * and it does not verify: wrong magic, wrong piece count, or a checksum that does not match. A reader names a
     * record by {@code (generation, offset)} out of a {@code _txn} that committed it, and a generation's first
     * record goes to offset 0, so a record that does not verify at offset 0 is one no reader can resolve - the file
     * is safe to remove.
     */
    private static final long GEOMETRY_GENERATION_DOES_NOT_VERIFY = Long.MIN_VALUE;
    /**
     * {@link #readGeometryGenerationFirstWriterTxn} could not read the record at offset 0 of
     * {@code _geometry.<generation>} at all: the open or the read failed at the OS level. The purge may conclude
     * NOTHING about the file from this - neither which incarnation of the generation is on disk nor who resolves it -
     * so it leaves the file alone and retries the note later.
     */
    private static final long GEOMETRY_GENERATION_UNREADABLE = Long.MAX_VALUE;
    private static final int INVALID_TABLE_ID = Integer.MIN_VALUE;
    private static final Log LOG = LogFactory.getLog(ColumnPurgeOperator.class);
    // openScoreboardAndTxn() results
    private static final int TABLE_STATE_LIVE = 0;
    private static final int TABLE_STATE_REFUSED = 1;
    private static final int TABLE_STATE_RETRY = 2;
    // DROP PARTITION, ATTACH, DETACH or TRUNCATE changed the truncate version after the purge was queued
    private static final int TABLE_STATE_TRUNCATE_REFUSED = 3;
    private final LongList completedRowIds = new LongList();
    private final CairoEngine engine;
    private final FilesFacade ff;
    private final MicrosecondClock microClock;
    private final Path path;
    private final int pathRootLen;
    private final ScoreboardUseMode scoreboardUseMode;
    private final SealedPostingFileScanProbe sealedPostingFileScanProbe = new SealedPostingFileScanProbe();
    private final String updateCompleteColumnName;
    private boolean isLastPurgeHeldByEpoch;
    private long longBytes;
    private int pathTableLen;
    private long purgeLogPartitionFd = -1;
    private long purgeLogPartitionTimestamp = Long.MAX_VALUE;
    // the writer of the purge log that completion marks go through, or null while the job is without it
    private TableWriter purgeLogWriter;
    private TxReader txReader;
    private TxnScoreboard txnScoreboard;
    private int updateCompleteColumnWriterIndex;

    public ColumnPurgeOperator(CairoEngine engine, TableWriter purgeLogWriter, String updateCompleteColumnName, ScoreboardUseMode scoreboardUseMode) {
        try {
            this.engine = engine;
            final CairoConfiguration configuration = engine.getConfiguration();
            this.ff = configuration.getFilesFacade();
            this.path = new Path(255, MemoryTag.NATIVE_SQL_COMPILER);
            path.of(configuration.getDbRoot());
            pathRootLen = path.size();
            this.purgeLogWriter = purgeLogWriter;
            this.updateCompleteColumnName = updateCompleteColumnName;
            this.updateCompleteColumnWriterIndex = purgeLogWriter.getMetadata().getColumnIndex(updateCompleteColumnName);
            txReader = new TxReader(ff);
            microClock = configuration.getMicrosecondClock();
            longBytes = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_SQL_COMPILER);
            this.scoreboardUseMode = scoreboardUseMode;
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    public ColumnPurgeOperator(CairoEngine engine) {
        try {
            this.engine = engine;
            final CairoConfiguration configuration = engine.getConfiguration();
            this.ff = configuration.getFilesFacade();
            this.path = new Path(255, MemoryTag.NATIVE_SQL_COMPILER);
            path.of(configuration.getDbRoot());
            pathRootLen = path.size();
            this.purgeLogWriter = null;
            this.updateCompleteColumnName = null;
            this.updateCompleteColumnWriterIndex = -1;
            txnScoreboard = null;
            txReader = null;
            microClock = configuration.getMicrosecondClock();
            longBytes = 0;
            scoreboardUseMode = ScoreboardUseMode.VACUUM_TABLE;
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    @Override
    public void close() {
        if (longBytes != 0L) {
            Unsafe.free(longBytes, Long.BYTES, MemoryTag.NATIVE_SQL_COMPILER);
            longBytes = 0;
        }
        closePurgeLogCompleteFile();
        Misc.free(path);
        txnScoreboard = Misc.free(txnScoreboard);
    }

    /**
     * True when the last purge left a version or a geometry generation because a save point still names it
     * ({@link #isVersionHeldByEpoch}, {@link #isGeometryGenerationHeldByEpoch}).
     */
    public boolean isLastPurgeHeldByEpoch() {
        return isLastPurgeHeldByEpoch;
    }

    public boolean purge(@NotNull ColumnPurgeTask task) {
        assert task.getTableToken() != null;
        assert scoreboardUseMode != ScoreboardUseMode.VACUUM_TABLE;
        boolean done = purge0(task);
        if (done && scoreboardUseMode == ScoreboardUseMode.BAU_QUEUE_PROCESSING && purgeLogWriter != null) {
            setCompletionTimestamp(completedRowIds, microClock.getTicks());
        }
        return done;
    }

    public boolean purge(@NotNull ColumnPurgeTask task, @NotNull TableReader tableReader) {
        assert task.getTableToken() != null;
        assert scoreboardUseMode == ScoreboardUseMode.VACUUM_TABLE;
        txReader = tableReader.getTxFile();
        txnScoreboard = tableReader.getTxnScoreboard();
        return purge0(task);
    }

    // Only a catalog-bound snapshot can rule out historical keys once the table has dedup history.
    // Names alone are not identities: a dropped column can be re-added with the same name and a different file version.
    static boolean isHistoricalKeyFile(TableReader reader, long partitionTimestamp, long partitionNameTxn, CharSequence columnName, long columnVersion) {
        final int partitionIndex = reader.getPartitionIndexByTimestamp(partitionTimestamp);
        if (partitionIndex < 0
                || reader.getPartitionTimestampByIndex(partitionIndex) != partitionTimestamp
                || reader.getTxFile().getPartitionNameTxn(partitionIndex) != partitionNameTxn) {
            return true;
        }
        final TableReaderMetadata metadata = reader.getMetadata();
        if (metadata.getDedupVersion() == 0 && !TableUtils.hasDedupKeys(metadata)) {
            return false;
        }
        final long state = reader.getOrOpenPartitionFrameState(partitionIndex);
        if (state == 0) {
            return true;
        }
        for (int key = 0, n = PartitionFrameState.getDedupKeyCount(state); key < n; key++) {
            final int writerIndex = metadata.getHistoricalWriterIndex(
                    PartitionFrameState.getDedupKeyColumnId(state, key),
                    PartitionFrameState.getDedupKeyType(state, key)
            );
            if (Chars.equals(metadata.getWriterColumnName(writerIndex), columnName)
                    && reader.getColumnVersionReader().getColumnNameTxn(partitionTimestamp, writerIndex) == columnVersion) {
                return true;
            }
        }
        return false;
    }

    /**
     * Sets the writer of the purge log that {@link #purge(ColumnPurgeTask)} marks completed purges through, or none:
     * without a writer a purge marks nothing. The row ids of the tasks that the operator purges from then on must be
     * rows of that writer. Throws when the log lacks the completion column, before it changes anything.
     */
    public void setPurgeLogWriter(@Nullable TableWriter purgeLogWriter) {
        assert scoreboardUseMode == ScoreboardUseMode.BAU_QUEUE_PROCESSING;
        final int updateCompleteColumnWriterIndex = purgeLogWriter != null
                ? purgeLogWriter.getMetadata().getColumnIndex(updateCompleteColumnName)
                : -1;
        closePurgeLogCompleteFile();
        purgeLogPartitionTimestamp = Long.MAX_VALUE;
        this.purgeLogWriter = purgeLogWriter;
        this.updateCompleteColumnWriterIndex = updateCompleteColumnWriterIndex;
    }

    private static boolean couldNotRemove(FilesFacade ff, LPSZ path) {
        if (ff.removeQuiet(path)) {
            return false;
        }

        final int errno = ff.errno();
        if (ff.exists(path)) {
            LOG.info().$("cannot delete file, will retry [path=").$(path).$(", errno=").$(errno).I$();
            return true;
        }

        // the file did not exist, we don't care of the error
        return false;
    }

    /**
     * True when the table's save point still lies inside the superseded range, so recovery would restore a
     * {@code _txn}/{@code _cv} that names these column files. Separate from the reader check because it holds
     * when no reader does, notably at startup, where there are no readers but the save point is what the
     * next recovery restores.
     */
    private boolean isVersionHeldByEpoch(long columnVersion, ColumnPurgeTask task) {
        return task.getTableToken().isWal()
                && !engine.getTableSequencerAPI().getTxnTracker(task.getTableToken())
                .isRangeAvailableToEpoch(columnVersion + 1, task.getUpdateTxn());
    }

    private boolean checkScoreboardHasReadersBeforeUpdate(long columnVersion, ColumnPurgeTask task) {
        long updateTxn = task.getUpdateTxn();
        try {
            return !txnScoreboard.isRangeAvailable(columnVersion + 1, updateTxn)
                    || isVersionHeldByEpoch(columnVersion, task);
        } catch (CairoException ex) {
            // Scoreboard can be over allocated, don't stall purge because of that, re-schedule another run instead
            LOG.error().$("cannot lock last txn in scoreboard, column purge will re-run [table=")
                    .$(task.getTableToken())
                    .$(", txn=").$(updateTxn)
                    .$(", msg=").$safe(ex.getFlyweightMessage())
                    .$(", errno=").$(ex.getErrno())
                    .I$();
            return true;
        }
    }

    /**
     * The writer txn stamped on the record at offset 0 of {@code _geometry.<generation>} at {@code partitionDirLen} -
     * the txn the generation became current at - or {@link #GEOMETRY_GENERATION_DOES_NOT_VERIFY} /
     * {@link #GEOMETRY_GENERATION_UNREADABLE}.
     * <p>
     * The two failures are NOT the same thing and the caller must not treat them alike: "the record does not verify"
     * is a statement about the file's contents that rules every reader out, while "could not read it" is the absence
     * of any statement at all. {@link PartitionGeometryFile#read} separates them by errno: it raises a failed open or
     * a failed read with the OS errno, and a magic, piece-count or checksum mismatch - or a file too short for the
     * record, which holds no record for a reader to name either - with errno 0. An errno the purge cannot classify
     * therefore lands on the side that keeps the file.
     */
    private long readGeometryGenerationFirstWriterTxn(int partitionDirLen, int generation) {
        path.trimTo(partitionDirLen);
        try (PartitionGeometryFile geometryFile = new PartitionGeometryFile(MemoryTag.NATIVE_TABLE_READER)) {
            geometryFile.read(ff, path, generation, 0);
            return geometryFile.getWriterTxn();
        } catch (CairoException ex) {
            if (ex.getErrno() != 0) {
                LOG.error().$("could not read geometry generation, purge will re-run [path=").$(path.trimTo(partitionDirLen))
                        .$(", generation=").$(generation)
                        .$(", msg=").$safe(ex.getFlyweightMessage())
                        .$(", errno=").$(ex.getErrno())
                        .I$();
                return GEOMETRY_GENERATION_UNREADABLE;
            }
            // No reader can resolve a record that does not verify, so nothing is holding this file.
            LOG.info().$("geometry generation does not verify, purging [path=").$(path.trimTo(partitionDirLen))
                    .$(", generation=").$(generation)
                    .$(", msg=").$safe(ex.getFlyweightMessage())
                    .I$();
            return GEOMETRY_GENERATION_DOES_NOT_VERIFY;
        }
    }

    /**
     * Whether a reader can still resolve the retired generation whose record at offset 0 carries
     * {@code firstWriterTxn} - the txn the generation became current at. The generation is live for readers in
     * {@code [firstWriterTxn, updateTxn)}: below that a reader resolves an earlier generation; at {@code updateTxn}
     * and above it resolves a later one.
     */
    private boolean hasReadersOnGeometryGeneration(long firstWriterTxn, long updateTxn) {
        try {
            return !txnScoreboard.isRangeAvailable(firstWriterTxn, updateTxn);
        } catch (CairoException ex) {
            // Same as checkScoreboardHasReadersBeforeUpdate: an over-allocated scoreboard must re-run the purge,
            // not stall it.
            LOG.error().$("cannot lock last txn in scoreboard, geometry purge will re-run [txn=").$(updateTxn)
                    .$(", msg=").$safe(ex.getFlyweightMessage())
                    .$(", errno=").$(ex.getErrno())
                    .I$();
            return true;
        }
    }

    private void closePurgeLogCompleteFile() {
        if (ff.close(purgeLogPartitionFd)) {
            LOG.info().$("closed purge log complete file [fd=").$(purgeLogPartitionFd).I$();
            purgeLogPartitionFd = -1;
        }
    }

    private boolean couldNotRemoveIndexFiles(CharSequence columnName, long columnVersion, int pathTrimToPartition) {
        // VACUUM and replayed purge tasks see the current metadata, not necessarily the retired index type.
        // Remove both index families, but only for the column version that passed the reader/epoch checks.
        final boolean hasSidecarRemovalFailure = PostingIndexUtils.removeAllSealedFiles(ff, path, pathTrimToPartition, columnName, columnVersion);
        path.trimTo(pathTrimToPartition);
        if (couldNotRemove(ff, PostingIndexUtils.keyFileName(path, columnName, columnVersion)) || hasSidecarRemovalFailure) {
            return true;
        }
        path.trimTo(pathTrimToPartition);
        if (couldNotRemove(ff, BitmapIndexUtils.keyFileName(path, columnName, columnVersion))) {
            return true;
        }
        path.trimTo(pathTrimToPartition);
        return couldNotRemove(ff, BitmapIndexUtils.valueFileName(path, columnName, columnVersion));
    }

    private boolean existsIndexFile(CharSequence columnName, long columnVersion, int pathTrimToPartition) {
        path.trimTo(pathTrimToPartition);
        if (ff.exists(PostingIndexUtils.keyFileName(path, columnName, columnVersion))) {
            return true;
        }
        // removeAllSealedFiles() and its callers go on after the .pci fails to go, so the .pci
        // can outlive the .pk and every sealed file of its instance
        path.trimTo(pathTrimToPartition);
        if (ff.exists(PostingIndexUtils.coverInfoFileName(path, columnName, columnVersion))) {
            return true;
        }
        // A partial purge can leave value or cover files without a key file. Their seal txn is independent
        // of the column name txn, so probe directory entries rather than guessing a sealed file name.
        // With the .pci and .pk probes above, this covers every file removeAllSealedFiles() and the .pk
        // removal take.
        sealedPostingFileScanProbe.clear();
        PostingIndexUtils.scanSealedFiles(ff, path, pathTrimToPartition, columnName, columnVersion, sealedPostingFileScanProbe);
        if (sealedPostingFileScanProbe.hasMatch()) {
            return true;
        }
        path.trimTo(pathTrimToPartition);
        if (ff.exists(BitmapIndexUtils.keyFileName(path, columnName, columnVersion))) {
            return true;
        }
        path.trimTo(pathTrimToPartition);
        return ff.exists(BitmapIndexUtils.valueFileName(path, columnName, columnVersion));
    }

    /**
     * True when a save point's _txn names the retired geometry generation: a tracker pin lies in
     * [firstWriterTxn, updateTxn), the txns whose _txn points at it. Like {@link #isVersionHeldByEpoch}, checked in
     * every mode: a recovery that falls back to that save point reads this file.
     */
    private boolean isGeometryGenerationHeldByEpoch(long firstWriterTxn, ColumnPurgeTask task) {
        return task.getTableToken().isWal()
                && !engine.getTableSequencerAPI().getTxnTracker(task.getTableToken())
                .isRangeAvailableToEpoch(firstWriterTxn, task.getUpdateTxn());
    }

    private int openScoreboardAndTxn(ColumnPurgeTask task) {
        switch (scoreboardUseMode) {
            case BAU_QUEUE_PROCESSING:
                txnScoreboard = Misc.free(txnScoreboard);
                txnScoreboard = engine.getTxnScoreboard(task.getTableToken());
                // fall through
            case STARTUP_ONLY:
                TableToken updatedTableToken = engine.getTableTokenIfExists(task.getTableToken().getTableName());
                boolean tableChanged = updatedTableToken == null || updatedTableToken.getTableId() != task.getTableId();
                if (!tableChanged) {
                    int tableId = readTableId(path);
                    if (tableId == INVALID_TABLE_ID) {
                        // The registry still lists the table under the id of the task, so _meta is missing
                        // only for now: TableWriter renames _meta to _meta.prev before it renames _meta.swp
                        // to _meta, and non-WAL DROP and RENAME remove the directory before the registry
                        // forgets the table. The next run reads the id again.
                        LOG.info().$("cannot read table id, will retry [path=").$(path.trimTo(pathTableLen)).I$();
                        return TABLE_STATE_RETRY;
                    }
                    tableChanged = tableId != task.getTableId();
                }
                if (tableChanged) {
                    LOG.info().$("cannot purge orphan table [path=").$(path.trimTo(pathTableLen)).I$();
                    return TABLE_STATE_REFUSED;
                }

                path.trimTo(pathTableLen).concat(TXN_FILE_NAME);
                txReader.ofRO(path.$(), task.getTimestampType(), task.getPartitionBy());
                if (!txReader.unsafeLoadAll()) {
                    return TABLE_STATE_RETRY;
                }
                if (txReader.getTruncateVersion() != task.getTruncateVersion()) {
                    LOG.info().$("cannot purge, purge request overlaps with truncate [path=").$(path.trimTo(pathTableLen)).I$();
                    return TABLE_STATE_TRUNCATE_REFUSED;
                }
                // A logged update past the committed txn did not survive the stop: a power loss outside adaptive,
                // or a recovery rewind to a save point before it, dropped it. The version the row names is the
                // one the table uses now. A WAL replay of the update, if any, queues its own purge; without one,
                // as on a non-WAL table, the version stays live.
                if (scoreboardUseMode == ScoreboardUseMode.STARTUP_ONLY && task.getUpdateTxn() > txReader.getTxn()) {
                    LOG.info().$("cannot purge, update is past the committed txn [path=").$(path.trimTo(pathTableLen))
                            .$(", updateTxn=").$(task.getUpdateTxn())
                            .$(", txn=").$(txReader.getTxn())
                            .I$();
                    return TABLE_STATE_REFUSED;
                }
                return TABLE_STATE_LIVE;
            default:
                // VACUUM_TABLE takes the scoreboard and the txn of its reader, and purge0() does not call here
                assert false : "scoreboard use mode " + scoreboardUseMode;
                return TABLE_STATE_REFUSED;
        }
    }

    private boolean purge0(ColumnPurgeTask task) {
        isLastPurgeHeldByEpoch = false;
        try {
            setTablePath(task.getTableToken());
            final LongList updatedColumnInfo = task.getUpdatedColumnInfo();
            long minUnlockedTxnRangeStarts = Long.MAX_VALUE;
            boolean allDone = true;
            boolean setupScoreboard = scoreboardUseMode != ScoreboardUseMode.VACUUM_TABLE;
            TableReader deltaReader = null;

            try {
                completedRowIds.clear();
                for (int i = 0, n = updatedColumnInfo.size(); i < n; i += ColumnPurgeTask.BLOCK_SIZE) {
                    final long columnVersion = updatedColumnInfo.getQuick(i + ColumnPurgeTask.OFFSET_COLUMN_VERSION);
                    final long partitionTimestamp = updatedColumnInfo.getQuick(i + ColumnPurgeTask.OFFSET_PARTITION_TIMESTAMP);
                    final long partitionTxnName = updatedColumnInfo.getQuick(i + ColumnPurgeTask.OFFSET_PARTITION_NAME_TXN);
                    final long updateRowId = updatedColumnInfo.getQuick(i + ColumnPurgeTask.OFFSET_UPDATE_ROW_ID);
                    if (task.getColumnType() == ColumnType.NULL) {
                        // Not a column at all: a retired _geometry generation, whose file-name suffix rides in the
                        // column-version slot. See COMPOSITE_PARTITIONS.md.
                        setUpPartitionPath(task.getTimestampType(), task.getPartitionBy(), partitionTimestamp, partitionTxnName);
                        int geometryDirLen = path.size();
                        final boolean exists = ff.exists(PartitionGeometryFile.geometryFileName(path, (int) columnVersion));
                        path.trimTo(geometryDirLen);
                        if (!exists) {
                            completedRowIds.add(updateRowId);
                            continue;
                        }
                        if (setupScoreboard) {
                            final int tableState = openScoreboardAndTxn(task);
                            if (tableState == TABLE_STATE_RETRY) {
                                // setupScoreboard stays true, so the next entry checks the table again
                                allDone = false;
                                continue;
                            }
                            if (tableState != TABLE_STATE_LIVE) {
                                // the table changed or a truncate overlaps the purge: leave the file alone
                                completedRowIds.add(updateRowId);
                                continue;
                            }
                            setupScoreboard = false;
                            // openScoreboardAndTxn mutated the path to read _txn.
                            setUpPartitionPath(task.getTimestampType(), task.getPartitionBy(), partitionTimestamp, partitionTxnName);
                            geometryDirLen = path.size();
                        }
                        // A generation number is reused: after MAKE-PLAIN retires a partition's geometry and the
                        // purge below removes the file, a later composite commit restarts the chain at generation 0
                        // - the first generation with no file - and re-creates this very file in the same directory,
                        // under the same nameTxn (see PartitionGeometry.publish and
                        // GEOMETRY_PURGE.md). The note carries the retiring commit's txn as updateTxn; the record at
                        // offset 0 of the file now on disk carries the txn the on-disk generation became current at.
                        // A generation whose first writer txn is at or past updateTxn is a NEWER incarnation than the
                        // one this note retired - deleting it would destroy a live file and lose the partition's piece
                        // layout. Read that txn and compare on EVERY mode, including STARTUP_ONLY, whose reader check
                        // the scoreboard branch below skips.
                        final long firstWriterTxn = readGeometryGenerationFirstWriterTxn(geometryDirLen, (int) columnVersion);
                        if (firstWriterTxn == GEOMETRY_GENERATION_UNREADABLE) {
                            // Neither check below can be answered, and both of them stand between this note and an
                            // unlink. readGeometryGenerationFirstWriterTxn has logged why; come back to the note.
                            allDone = false;
                            continue;
                        }
                        if (firstWriterTxn != GEOMETRY_GENERATION_DOES_NOT_VERIFY && firstWriterTxn >= task.getUpdateTxn()) {
                            LOG.info().$("retired geometry generation was re-created by a later commit, dropping stale purge note [path=")
                                    .$(path.trimTo(geometryDirLen))
                                    .$(", generation=").$(columnVersion)
                                    .$(", firstWriterTxn=").$(firstWriterTxn)
                                    .$(", updateTxn=").$(task.getUpdateTxn())
                                    .I$();
                            completedRowIds.add(updateRowId);
                            continue;
                        }
                        // When a backup checkpoint is in progress its copied _txn may still name this generation.
                        // The save point is checked in every mode, STARTUP_ONLY included, as in the column branch:
                        // it is not a reader, and a recovery that falls back to it restores a _txn naming this file.
                        final boolean isCheckpointInProgress = engine.getCheckpointStatus().isInProgress();
                        final boolean isFirstRecordVerified = firstWriterTxn != GEOMETRY_GENERATION_DOES_NOT_VERIFY;
                        final boolean isHeldByEpoch = !isCheckpointInProgress && isFirstRecordVerified
                                && isGeometryGenerationHeldByEpoch(firstWriterTxn, task);
                        if (isCheckpointInProgress
                                || isHeldByEpoch
                                || (scoreboardUseMode != ScoreboardUseMode.STARTUP_ONLY
                                && isFirstRecordVerified
                                && hasReadersOnGeometryGeneration(firstWriterTxn, task.getUpdateTxn()))) {
                            allDone = false;
                            isLastPurgeHeldByEpoch |= isHeldByEpoch;
                            LOG.debug().$("cannot purge, geometry generation is in use [path=").$(path).I$();
                            continue;
                        }
                        path.trimTo(geometryDirLen);
                        LOG.info().$("purging retired geometry generation [path=").$(path)
                                .$(", generation=").$(columnVersion).I$();
                        if (couldNotRemove(ff, PartitionGeometryFile.geometryFileName(path, (int) columnVersion))) {
                            allDone = false;
                            continue;
                        }
                        completedRowIds.add(updateRowId);
                        continue;
                    }

                    int columnTypeRaw = task.getColumnType();
                    int columnType = Math.abs(columnTypeRaw);
                    // We don't know the type of the column, the files are found on the disk, but column
                    // does not exist in the table metadata (e.g., column was dropped)
                    boolean columnTypeRogue = columnTypeRaw == ColumnType.UNDEFINED;
                    boolean isSymbolRootFiles = (ColumnType.isSymbol(columnType) || columnTypeRogue)
                            && partitionTimestamp == PurgingOperator.TABLE_ROOT_PARTITION;

                    int pathTrimToPartition;
                    CharSequence columnName = task.getColumnName();
                    if (!isSymbolRootFiles) {
                        setUpPartitionPath(task.getTimestampType(), task.getPartitionBy(), partitionTimestamp, partitionTxnName);
                        pathTrimToPartition = path.size();
                        TableUtils.dFile(path, columnName, columnVersion);
                    } else {
                        path.trimTo(pathTableLen);
                        pathTrimToPartition = path.size();
                        TableUtils.charFileName(path, columnName, columnVersion);
                    }

                    // perform existence check ahead of trying to remove files
                    if (!ff.exists(path.$()) && !columnTypeRogue) {
                        if (ColumnType.isVarSize(columnType)) {
                            path.trimTo(pathTrimToPartition);
                            if (!ff.exists(TableUtils.iFile(path, columnName, columnVersion))) {
                                completedRowIds.add(updateRowId);
                                continue;
                            }
                        } else if (ColumnType.isSymbol(columnType)) {
                            // In the case of symbol root files, we need to check if .k and .v files exist in table root.
                            // In the case of symbol files in partition, we need to check if .k and .v files exist in partition
                            // that can be index files after index drop SQL.
                            if (!ff.exists(TableUtils.offsetFileName(path.trimTo(pathTrimToPartition), columnName, columnVersion))) {
                                if (!existsIndexFile(columnName, columnVersion, pathTrimToPartition)) {
                                    completedRowIds.add(updateRowId);
                                    continue;
                                }
                            }
                        } else {
                            // Files already deleted, move to the next partition
                            completedRowIds.add(updateRowId);
                            continue;
                        }
                    }

                    if (setupScoreboard) {
                        // Setup scoreboard lazily because columns we're purging
                        // may not exist, including the entire table. Setting up
                        // scoreboard ahead of checking file existence would fail in those
                        // cases.
                        final int tableState = openScoreboardAndTxn(task);
                        if (tableState == TABLE_STATE_RETRY) {
                            // setupScoreboard stays true, so the next entry checks the table again
                            allDone = false;
                            continue;
                        }
                        if (tableState == TABLE_STATE_REFUSED || tableState == TABLE_STATE_TRUNCATE_REFUSED) {
                            // the current table state precludes us from purging its columns
                            // nothing to do here
                            if (tableState == TABLE_STATE_TRUNCATE_REFUSED) {
                                final ObjIntConsumer<ColumnPurgeTask> listener = engine.getConfiguration().getColumnPurgeTruncateRefusalListener();
                                if (listener != null) {
                                    listener.accept(task, i);
                                }
                            }
                            completedRowIds.add(updateRowId);
                            continue;
                        }
                        // we would have mutated the path by checking the state of the table
                        // we will have to re-set up that
                        if (!isSymbolRootFiles) {
                            setUpPartitionPath(
                                    task.getTimestampType(),
                                    task.getPartitionBy(),
                                    partitionTimestamp,
                                    partitionTxnName
                            );
                        } else {
                            path.trimTo(pathTableLen);
                        }
                        pathTrimToPartition = path.size();
                        setupScoreboard = false;
                    }

                    // The existence probe, its index directory scans and openScoreboardAndTxn() move path off
                    // the column file. Restore the data file before attempting its removal; otherwise a
                    // sidecar-only purge can try to unlink the partition directory.
                    path.trimTo(pathTrimToPartition);
                    if (isSymbolRootFiles) {
                        TableUtils.charFileName(path, columnName, columnVersion);
                    } else {
                        TableUtils.dFile(path, columnName, columnVersion);
                    }

                    if (txReader.isPartitionReadOnlyByPartitionTimestamp(partitionTimestamp)) {
                        // txReader is either open because scoreboardMode == ScoreboardUseMode.EXTERNAL,
                        // or it was open by openScoreboardAndTxn
                        LOG.info().$("skipping purge of read-only partition [path=").$(path.$())
                                .$(", column=").$safe(columnName)
                                .I$();
                        completedRowIds.add(updateRowId);
                        continue;
                    }

                    // Only a partition with a Delta catalog can hold Runs referencing historical keys.
                    // Prove key reachability from a coherent reader at this exact transaction.
                    if (txReader.getPartitionHasDeltaByPartitionTimestamp(partitionTimestamp)) {
                        if (deltaReader == null) {
                            deltaReader = engine.getReader(task.getTableToken());
                        }
                        if (deltaReader.getTxn() != txReader.getTxn()) {
                            allDone = false;
                            continue;
                        }
                        if (isHistoricalKeyFile(deltaReader, partitionTimestamp, partitionTxnName, columnName, columnVersion)) {
                            completedRowIds.add(updateRowId);
                            continue;
                        }
                    }

                    if (columnVersion < minUnlockedTxnRangeStarts) {
                        // When a backup checkpoint is in progress, defer column purge — the
                        // checkpoint may reference these column versions via snapshotted metadata.
                        //
                        // The save point is checked in every mode, STARTUP_ONLY included. That mode skips the
                        // reader check because no readers exist at startup, but the save point is not a reader:
                        // it is what the next recovery restores. Purging a version it names would leave
                        // recovery restoring a _txn/_cv whose column files are gone, and the writer reopen would
                        // fail ("SymbolMap does not exist") and suspend the table.
                        final boolean checkpointInProgress = engine.getCheckpointStatus().isInProgress();
                        final boolean heldByEpoch = !checkpointInProgress && isVersionHeldByEpoch(columnVersion, task);
                        if (checkpointInProgress
                                || heldByEpoch
                                || (scoreboardUseMode != ScoreboardUseMode.STARTUP_ONLY && checkScoreboardHasReadersBeforeUpdate(columnVersion, task))) {
                            // Reader lock still exists
                            allDone = false;
                            isLastPurgeHeldByEpoch |= heldByEpoch;
                            LOG.debug().$("cannot purge, version is in use [path=").$(path).I$();
                            continue;
                        } else {
                            minUnlockedTxnRangeStarts = columnVersion;
                        }
                    }

                    LOG.info().$("purging [path=").$(path).I$();

                    // No readers looking at the column version, files can be deleted
                    if (couldNotRemove(ff, path.$())) {
                        allDone = false;
                        continue;
                    }

                    if (ColumnType.isVarSize(columnType) || columnTypeRogue) {
                        path.trimTo(pathTrimToPartition);
                        TableUtils.iFile(path, columnName, columnVersion);

                        if (couldNotRemove(ff, path.$())) {
                            allDone = false;
                            continue;
                        }
                    }

                    // Check if it's a symbol, try to remove index files in the partition
                    if (ColumnType.isSymbol(columnType) || columnTypeRogue) {
                        if (isSymbolRootFiles) {
                            path.trimTo(pathTrimToPartition);
                            if (couldNotRemove(ff, TableUtils.charFileName(path, columnName, columnVersion))) {
                                allDone = false;
                                continue;
                            }

                            path.trimTo(pathTrimToPartition);
                            if (couldNotRemove(ff, TableUtils.offsetFileName(path, columnName, columnVersion))) {
                                allDone = false;
                                continue;
                            }

                            // Symbol map files (.k/.v) always exist in the table root directory
                            // regardless of whether the column is indexed
                            path.trimTo(pathTrimToPartition);
                            if (couldNotRemove(ff, BitmapIndexUtils.keyFileName(path, columnName, columnVersion))) {
                                allDone = false;
                                continue;
                            }

                            path.trimTo(pathTrimToPartition);
                            if (couldNotRemove(ff, BitmapIndexUtils.valueFileName(path, columnName, columnVersion))) {
                                allDone = false;
                                continue;
                            }
                        } else {
                            if (couldNotRemoveIndexFiles(columnName, columnVersion, pathTrimToPartition)) {
                                allDone = false;
                                continue;
                            }
                        }
                    }
                    completedRowIds.add(updateRowId);
                }
            } finally {
                Misc.free(deltaReader);
                if (scoreboardUseMode != ScoreboardUseMode.VACUUM_TABLE) {
                    txnScoreboard = Misc.free(txnScoreboard);
                    // txReader is a reusable object, do not NULL it
                    Misc.free(txReader);
                } else {
                    // even though we take these things from the reader, we must not re-use them on the next run
                    txnScoreboard = null;
                    txReader = null;
                }
            }

            return allDone;
        } catch (Throwable e) {
            // Can be some IO exception
            LOG.error().$("could not purge [ex=`").$(e).$("`]").$();
            return false;
        }
    }

    private int readTableId(Path path) {
        long fd = ff.openRO(path.trimTo(pathTableLen).concat(TableUtils.META_FILE_NAME).$());
        if (fd < 0) {
            return INVALID_TABLE_ID;
        }
        try {
            if (ff.read(fd, longBytes, Integer.BYTES, TableUtils.META_OFFSET_TABLE_ID) != Integer.BYTES) {
                return INVALID_TABLE_ID;
            }
            return Unsafe.getInt(longBytes);
        } finally {
            ff.close(fd);
        }
    }

    private void reopenPurgeLogPartition(int partitionIndex, long partitionTimestamp) {
        path.trimTo(pathRootLen);
        path.concat(purgeLogWriter.getTableToken());
        long partitionNameTxn = purgeLogWriter.getPartitionNameTxn(partitionIndex);
        TableUtils.setPathForNativePartition(
                path,
                purgeLogWriter.getMetadata().getTimestampType(),
                purgeLogWriter.getPartitionBy(),
                partitionTimestamp,
                partitionNameTxn
        );
        TableUtils.dFile(
                path,
                updateCompleteColumnName,
                purgeLogWriter.getColumnNameTxn(partitionTimestamp, updateCompleteColumnWriterIndex)
        );
        closePurgeLogCompleteFile();
        purgeLogPartitionFd = TableUtils.openRW(ff, path.$(), LOG, purgeLogWriter.getConfiguration().getWriterFileOpenOpts());
        purgeLogPartitionTimestamp = partitionTimestamp;
        LOG.info().$("reopened purge log complete file [path=").$(path).$(", fd=").$(purgeLogPartitionFd).I$();
    }

    private void setCompletionTimestamp(LongList completedRecordIds, long timeMicro) {
        // This is an in-place update for known record ids of completed column in column version cleanup log table
        try {
            Unsafe.putLong(longBytes, timeMicro);
            for (int rec = 0, n = completedRecordIds.size(); rec < n; rec++) {
                long recordId = completedRecordIds.getQuick(rec);
                int partitionIndex = Rows.toPartitionIndex(recordId);
                if (rec == 0) {
                    // The assumption is that all records belong to the same partition
                    // this is how the records are added to the table in ColumnPurgeJob,
                    // e.g., all records about the same column updated have identical timestamp
                    final long partitionTimestamp = purgeLogWriter.getPartitionTimestamp(partitionIndex);
                    if (purgeLogPartitionTimestamp != partitionTimestamp) {
                        reopenPurgeLogPartition(partitionIndex, partitionTimestamp);
                    }
                }
                long rowId = Rows.toLocalRowID(recordId);
                long offset = rowId * Long.BYTES;

                if (ff.write(purgeLogPartitionFd, longBytes, Long.BYTES, rowId * Long.BYTES) != Long.BYTES) {
                    int errno = ff.errno();
                    long length = ff.length(purgeLogPartitionFd);
                    LOG.error().$("could not mark record as purged [errno=").$(errno)
                            .$(", writeOffset=").$(offset)
                            .$(", fd=").$(purgeLogPartitionFd)
                            .$(", fileSize=").$(length)
                            .I$();
                    // Re-open of the file next run in case something went wrong.
                    purgeLogPartitionTimestamp = -1;
                }
            }
        } catch (CairoException ex) {
            LOG.error().$("could not update completion timestamp").$((Throwable) ex).$();
        }
    }

    private void setTablePath(TableToken tableName) {
        path.trimTo(pathRootLen).concat(tableName);
        pathTableLen = path.size();
    }

    private void setUpPartitionPath(int timestampType, int partitionBy, long partitionTimestamp, long partitionTxnName) {
        path.trimTo(pathTableLen);
        TableUtils.setPathForNativePartition(path, timestampType, partitionBy, partitionTimestamp, partitionTxnName);
    }

    /**
     * Reusable {@link PostingIndexUtils.SealedFileVisitor} that flags
     * whether any sealed POSTING file (.pv or .pc&lt;N&gt;) of the column
     * version {@link PostingIndexUtils#scanSealedFiles} scans exists in the
     * scanned partition. Stateful but non-allocating: callers call
     * {@link #clear()} to reset state for a new probe, run
     * {@link PostingIndexUtils#scanSealedFiles}, then read {@link #hasMatch()}.
     */
    private static final class SealedPostingFileScanProbe implements PostingIndexUtils.SealedFileVisitor {
        private boolean hasMatch;

        public void clear() {
            hasMatch = false;
        }

        public boolean hasMatch() {
            return hasMatch;
        }

        @Override
        public void onCoverDataFile(int includeIdx, long coveredColumnNameTxn, long sealTxn) {
            hasMatch = true;
        }

        @Override
        public void onValueFile(long sealTxn) {
            hasMatch = true;
        }
    }

    public enum ScoreboardUseMode {
        BAU_QUEUE_PROCESSING,
        VACUUM_TABLE,
        STARTUP_ONLY
    }
}
