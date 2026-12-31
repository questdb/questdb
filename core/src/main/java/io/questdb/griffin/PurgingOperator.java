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

package io.questdb.griffin;

import io.questdb.MessageBus;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.idx.BitmapIndexUtils;
import io.questdb.cairo.idx.IndexFactory;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.log.Log;
import io.questdb.mp.Sequence;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Transient;
import io.questdb.std.str.Path;
import io.questdb.tasks.ColumnPurgeTask;
import org.jetbrains.annotations.TestOnly;

public final class PurgingOperator {
    public static final long TABLE_ROOT_PARTITION = Long.MIN_VALUE + 1;
    private final LongList cleanupColumnVersions = new LongList();
    private final ObjList<String> columnNames = new ObjList<>();
    private final FilesFacade ff;
    private final Log log;
    private final MessageBus messageBus;
    private final PostingIndexUtils.SealedFileRemover sealedFileRemover = new PostingIndexUtils.SealedFileRemover();
    private final IntList updateColumnIndexes = new IntList();

    public PurgingOperator(
            Log log,
            CairoConfiguration configuration,
            MessageBus messageBus
    ) {
        this.log = log;
        this.messageBus = messageBus;
        this.ff = configuration.getFilesFacade();
    }

    /**
     * Queues {@code columnVersions} for the column purge job. Static because a caller with nothing else to purge -
     * {@code TableWriter} handing over the {@code _geometry} generations a rotation retired, see COMPOSITE_PARTITIONS.md -
     * needs the queue without needing this operator's per-column bookkeeping.
     */
    public static void purgeColumnVersionAsync(
            Log log,
            MessageBus messageBus,
            TableToken tableToken,
            String columnName,
            int tableId,
            int tableTruncateVersion,
            int columnType,
            byte indexType,
            int timestampType,
            int partitionBy,
            long updateTxn,
            @Transient LongList columnVersions,
            int columnVersionsLo,
            int columnVersionsHi
    ) {
        Sequence pubSeq = messageBus.getColumnPurgePubSeq();
        while (true) {
            long cursor = pubSeq.next();
            if (cursor > -1L) {
                ColumnPurgeTask task = messageBus.getColumnPurgeQueue().get(cursor);
                task.of(
                        tableToken,
                        columnName,
                        tableId,
                        tableTruncateVersion,
                        columnType,
                        indexType,
                        timestampType,
                        partitionBy,
                        updateTxn,
                        columnVersions,
                        columnVersionsLo,
                        columnVersionsHi
                );
                pubSeq.done(cursor);
                return;
            } else if (cursor == -1L) {
                // Queue overflow
                log.error().$("cannot schedule column purge, purge queue is full. Please run 'VACUUM TABLE \"").$safe(tableToken.getTableName())
                        .$("\"' [columnName=").$safe(columnName)
                        .$(", updateTxn=").$(updateTxn)
                        .I$();
                return;
            }
            Os.pause();
        }
    }

    public void add(
            int columnIndex,
            String columnName,
            int columnType,
            byte indexType,
            long columnVersion,
            long partitionTimestamp,
            long partitionNameTxn
    ) {
        updateColumnIndexes.add(columnIndex);
        updateColumnIndexes.add(columnType);
        updateColumnIndexes.add(indexType);
        updateColumnIndexes.add(columnNames.size());
        columnNames.add(columnName);
        cleanupColumnVersions.add(columnIndex, columnVersion, partitionTimestamp, partitionNameTxn);
    }

    public void clear() {
        updateColumnIndexes.clear();
        cleanupColumnVersions.clear();
        columnNames.clear();
    }

    @TestOnly
    public int getColumnNameCount() {
        return columnNames.size();
    }

    public void purge(
            Path path,
            TableToken tableToken,
            int timestampType,
            int partitionBy,
            boolean asyncOnly,
            long truncateVersion,
            long txn
    ) {
        int rootLen = path.size();

        try {
            // Process updated column by column, one at the time
            int cleanupVersionSize = cleanupColumnVersions.size();
            int lastColumnIndex = -1;
            final int intsPerEntry = 4;
            updateColumnIndexes.sortGroups(intsPerEntry);
            for (int updatedCol = 0, nn = updateColumnIndexes.size(); updatedCol < nn; updatedCol += intsPerEntry) {
                int processColumnIndex = updateColumnIndexes.getQuick(updatedCol);
                if (processColumnIndex == lastColumnIndex) {
                    // Skip duplicate column index
                    continue;
                }

                lastColumnIndex = processColumnIndex;
                int columnType = updateColumnIndexes.getQuick(updatedCol + 1);
                byte indexType = (byte) updateColumnIndexes.getQuick(updatedCol + 2);
                int colNameIndex = updateColumnIndexes.getQuick(updatedCol + 3);
                String columnName = columnNames.getQuick(colNameIndex);

                for (int i = 0; i < cleanupVersionSize; i += 4) {
                    int columnIndex = (int) cleanupColumnVersions.getQuick(i);
                    long columnVersion = cleanupColumnVersions.getQuick(i + 1);
                    long partitionTimestamp = cleanupColumnVersions.getQuick(i + 2);
                    long partitionNameTxn = cleanupColumnVersions.getQuick(i + 3);

                    // Process updated column by column, one at a time
                    if (columnIndex == processColumnIndex) {
                        boolean columnPurged = !asyncOnly;
                        if (!asyncOnly) {
                            if (partitionTimestamp != TABLE_ROOT_PARTITION) {
                                path.trimTo(rootLen);
                                TableUtils.setPathForNativePartition(path, timestampType, partitionBy, partitionTimestamp, partitionNameTxn);
                                int pathPartitionLen = path.size();
                                TableUtils.dFile(path, columnName, columnVersion);
                                columnPurged = ff.removeQuiet(path.$());

                                if (ColumnType.isVarSize(columnType)) {
                                    TableUtils.iFile(path.trimTo(pathPartitionLen), columnName, columnVersion);
                                    columnPurged &= ff.removeQuiet(path.$());
                                }

                                if (indexType != IndexType.NONE) {
                                    if (IndexType.isPosting(indexType)) {
                                        // Enumerate every sealed .pv / .pc<N> for this column
                                        // instance across all on-disk sealTxn generations.
                                        // sealedFileRemover tolerates missing files, so
                                        // successive purge passes are idempotent. Returns true
                                        // if at least one removal failed and the file is still
                                        // on disk — fold that into columnPurged so the column
                                        // version is rescheduled for async purge.
                                        boolean sidecarRemovalFailed = sealedFileRemover.remove(ff, path, pathPartitionLen, columnName, columnVersion);
                                        IndexFactory.keyFileName(indexType, path.trimTo(pathPartitionLen), columnName, columnVersion);
                                        columnPurged &= ff.removeQuiet(path.$());
                                        columnPurged &= !sidecarRemovalFailed;
                                    } else {
                                        // BITMAP keeps a single .v at columnVersion (no sealTxn axis).
                                        IndexFactory.valueFileName(indexType, path.trimTo(pathPartitionLen), columnName, columnVersion, columnVersion);
                                        columnPurged &= ff.removeQuiet(path.$());
                                        IndexFactory.keyFileName(indexType, path.trimTo(pathPartitionLen), columnName, columnVersion);
                                        columnPurged &= ff.removeQuiet(path.$());
                                    }
                                }
                            } else {
                                // This is removal of symbol files from the table root directory
                                // Symbol map files always use SYMBOL format (.k/.v)
                                TableUtils.charFileName(path.trimTo(rootLen), columnName, columnVersion);
                                columnPurged = ff.removeQuiet(path.$());
                                TableUtils.offsetFileName(path.trimTo(rootLen), columnName, columnVersion);
                                columnPurged &= ff.removeQuiet(path.$());
                                BitmapIndexUtils.keyFileName(path.trimTo(rootLen), columnName, columnVersion);
                                columnPurged &= ff.removeQuiet(path.$());
                                BitmapIndexUtils.valueFileName(path.trimTo(rootLen), columnName, columnVersion);
                                columnPurged &= ff.removeQuiet(path.$());
                            }
                        }

                        if (!columnPurged) {
                            // Schedule for async purge
                            cleanupColumnVersions.add(columnVersion, partitionTimestamp, partitionNameTxn, 0);
                        }
                    }
                }

                // if anything not purged, schedule async purge
                if (cleanupColumnVersions.size() > cleanupVersionSize) {
                    purgeColumnVersionAsync(
                            tableToken,
                            columnName,
                            tableToken.getTableId(),
                            (int) truncateVersion,
                            columnType,
                            indexType,
                            timestampType,
                            partitionBy,
                            txn,
                            cleanupColumnVersions,
                            cleanupVersionSize,
                            cleanupColumnVersions.size()
                    );
                    cleanupColumnVersions.setPos(cleanupVersionSize);

                    log.info().$("column purge scheduled [table=").$(tableToken)
                            .$(", column=").$safe(columnName)
                            .$(", updateTxn=").$(txn)
                            .I$();
                } else {
                    log.info().$("column purge complete [table=").$(tableToken)
                            .$(", column=").$safe(columnName)
                            .$(", newColumnVersion=").$(txn - 1)
                            .I$();
                }
            }
        } finally {
            path.trimTo(rootLen);
        }
    }

    /**
     * Unlinks all tracked files synchronously without scheduling async purge. Intended for
     * uncommitted files created by a rolled-back operation that no reader has ever seen.
     */
    public void removeFiles(Path path, int timestampType, int partitionBy) {
        final int cleanupVersionSize = cleanupColumnVersions.size();
        if (cleanupVersionSize == 0) {
            return;
        }
        final int rootLen = path.size();
        try {
            final int intsPerEntry = 4;
            for (int entry = 0, i = 0; i < cleanupVersionSize; entry += intsPerEntry, i += 4) {
                final int columnType = updateColumnIndexes.getQuick(entry + 1);
                final byte indexType = (byte) updateColumnIndexes.getQuick(entry + 2);
                final String columnName = columnNames.getQuick(updateColumnIndexes.getQuick(entry + 3));
                final long columnVersion = cleanupColumnVersions.getQuick(i + 1);
                final long partitionTimestamp = cleanupColumnVersions.getQuick(i + 2);
                final long partitionNameTxn = cleanupColumnVersions.getQuick(i + 3);

                path.trimTo(rootLen);
                TableUtils.setPathForNativePartition(path, timestampType, partitionBy, partitionTimestamp, partitionNameTxn);
                final int pathPartitionLen = path.size();
                TableUtils.dFile(path, columnName, columnVersion);
                ff.removeQuiet(path.$());

                if (ColumnType.isVarSize(columnType)) {
                    TableUtils.iFile(path.trimTo(pathPartitionLen), columnName, columnVersion);
                    ff.removeQuiet(path.$());
                }

                if (indexType != IndexType.NONE) {
                    if (IndexType.isPosting(indexType)) {
                        sealedFileRemover.remove(ff, path, pathPartitionLen, columnName, columnVersion);
                        IndexFactory.keyFileName(indexType, path.trimTo(pathPartitionLen), columnName, columnVersion);
                        ff.removeQuiet(path.$());
                    } else {
                        IndexFactory.valueFileName(indexType, path.trimTo(pathPartitionLen), columnName, columnVersion, columnVersion);
                        ff.removeQuiet(path.$());
                        IndexFactory.keyFileName(indexType, path.trimTo(pathPartitionLen), columnName, columnVersion);
                        ff.removeQuiet(path.$());
                    }
                }
            }
        } finally {
            path.trimTo(rootLen);
            clear();
        }
    }

    private void purgeColumnVersionAsync(
            TableToken tableToken,
            String columnName,
            int tableId,
            int tableTruncateVersion,
            int columnType,
            byte indexType,
            int timestampType,
            int partitionBy,
            long updateTxn,
            @Transient LongList columnVersions,
            int columnVersionsLo,
            int columnVersionsHi
    ) {
        purgeColumnVersionAsync(
                log,
                messageBus,
                tableToken,
                columnName,
                tableId,
                tableTruncateVersion,
                columnType,
                indexType,
                timestampType,
                partitionBy,
                updateTxn,
                columnVersions,
                columnVersionsLo,
                columnVersionsHi
        );
    }

}
