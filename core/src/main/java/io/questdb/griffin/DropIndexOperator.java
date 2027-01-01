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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.idx.IndexFactory;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongList;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;

import static io.questdb.cairo.TableUtils.dFile;

public class DropIndexOperator {
    private static final Log LOG = LogFactory.getLog(DropIndexOperator.class);
    private final FilesFacade ff;
    private final Path other;
    private final Path path;
    private final PurgingOperator purgingOperator;
    private final LongList rollbackColumnVersions = new LongList();
    private final LongList rollbackSidecarLinks = new LongList();
    private final int rootLen;
    private final TableWriter tableWriter;

    public DropIndexOperator(
            CairoConfiguration configuration,
            TableWriter tableWriter,
            Path path,
            Path other,
            int rootLen,
            PurgingOperator purgingOperator
    ) {
        this.other = other;
        this.tableWriter = tableWriter;
        this.rootLen = rootLen;
        this.purgingOperator = purgingOperator;
        this.path = path;
        this.ff = configuration.getFilesFacade();
    }

    public void executeDropIndex(String columnName, int columnIndex) {
        int timestampType = tableWriter.getMetadata().getTimestampType();
        int partitionBy = tableWriter.getPartitionBy();
        int partitionCount = tableWriter.getPartitionCount();
        byte indexType = tableWriter.getMetadata().getColumnIndexType(columnIndex);
        try {
            purgingOperator.clear();
            rollbackColumnVersions.clear();
            rollbackSidecarLinks.clear();
            for (int pIndex = 0; pIndex < partitionCount; pIndex++) {
                long pTimestamp = tableWriter.getPartitionTimestamp(pIndex);
                long pVersion = tableWriter.getPartitionNameTxn(pIndex);
                long columnVersion = tableWriter.getColumnNameTxn(pTimestamp, columnIndex);
                long columnTop = tableWriter.getColumnTop(pTimestamp, columnIndex, -1);
                if (columnTop != -1) {
                    // read before the upsert names the column after this txn
                    final boolean isForeignParquetVersion = tableWriter.isForeignParquetColumnVersion(pIndex, columnIndex);
                    // bump up column version, metadata will be updated later
                    tableWriter.upsertColumnVersion(pTimestamp, columnIndex, columnTop);
                    if (isForeignParquetVersion) {
                        // No purge may take a version at or above this txn: the partition moves to a new directory
                        // version without the dropped index, and the version leaves with the old directory
                        tableWriter.relocateParquetPartition(pIndex, columnIndex);
                        continue;
                    }
                    final long columnDropIndexVersion = tableWriter.getColumnNameTxn(pTimestamp, columnIndex);

                    // An evicted Delta partition's base is remote, and a Delta partition created by a Delta write has a
                    // zero-row native base: neither has a native column file to link.
                    if (tableWriter.isPartitionBaseNative(pIndex)
                            && (!tableWriter.getTxWriter().getPartitionHasDelta(pIndex) || tableWriter.getPartitionSize(pIndex) > 0)) {
                        if (columnDropIndexVersion != columnVersion) {
                            // A rolled-back operation can leave files under the new version behind.
                            removeStaleFiles(timestampType, partitionBy, pTimestamp, pVersion, columnName, indexType, columnDropIndexVersion);
                        }
                        // create hard link to column data
                        // src
                        partitionDFile(path, rootLen, timestampType, partitionBy, pTimestamp, pVersion, columnName, columnVersion);
                        // hard link
                        partitionDFile(other, rootLen, timestampType, partitionBy, pTimestamp, pVersion, columnName, columnDropIndexVersion);
                        if (ff.hardLink(path.$(), other.$()) != -1) {
                            rollbackColumnVersions.add(columnIndex, columnDropIndexVersion, pTimestamp, pVersion);
                        } else {
                            final int errno = ff.errno();
                            // A column without rows in the partition may have no file there, and then nothing to link.
                            if (columnTop < tableWriter.getPartitionPhysicalRowCount(pIndex) || ff.exists(path.$())) {
                                throw CairoException.critical(errno)
                                        .put("cannot hardLink [src=").put(path)
                                        .put(", hardLink=").put(other)
                                        .put(']');
                            }
                        }
                    }
                    // The column keeps its data under the new version, and so do the indexes that INCLUDE it.
                    // Recorded first, so a failure halfway through the links still removes the ones made.
                    rollbackSidecarLinks.add(columnIndex, columnDropIndexVersion, pTimestamp, pVersion);
                    tableWriter.linkCoveringSidecars(columnIndex, pTimestamp, pVersion, columnVersion, columnDropIndexVersion);
                    // Under SYNC, the linked names must survive a power loss before the commit that names them.
                    tableWriter.fsyncPartitionDirUnderSync(pTimestamp, pVersion);

                    // add to cleanup tasks, the index will be removed in due time
                    purgingOperator.add(columnIndex, columnName, ColumnType.SYMBOL, indexType, columnVersion, pTimestamp, pVersion);
                }
            }
        } catch (Throwable th) {
            LOG.error().$("Could not DROP INDEX: ").$safe(th.getMessage()).$();
            purgingOperator.clear();

            // remove every link made before the failure: nothing names them until the commit after this call
            for (int i = 0, n = rollbackColumnVersions.size(); i < n; i += 4) {
                final long columnDropIndexVersion = rollbackColumnVersions.getQuick(i + 1);
                final long pTimestamp = rollbackColumnVersions.getQuick(i + 2);
                final long partitionNameTxn = rollbackColumnVersions.getQuick(i + 3);
                partitionDFile(other, rootLen, timestampType, partitionBy, pTimestamp, partitionNameTxn, columnName, columnDropIndexVersion);
                if (!ff.removeQuiet(other.$())) {
                    LOG.info().$("Please remove this file \"").$(other).$('"').I$();
                }
            }
            for (int i = 0, n = rollbackSidecarLinks.size(); i < n; i += 4) {
                try {
                    tableWriter.unlinkCoveringSidecars(columnIndex, rollbackSidecarLinks.getQuick(i + 2), rollbackSidecarLinks.getQuick(i + 3), rollbackSidecarLinks.getQuick(i + 1));
                } catch (Throwable unlinkTh) {
                    // the DROP INDEX failure stays the reported error, and the other partitions still lose their links
                    LOG.error().$("could not remove covering index links of failed DROP INDEX [column=").$safe(columnName)
                            .$(", error=").$(unlinkTh).I$();
                }
            }
            throw th;
        } finally {
            path.trimTo(rootLen);
            other.trimTo(rootLen);
        }
    }

    private static void partitionDFile(
            Path path,
            int rootLen,
            int timestampType,
            int partitionBy,
            long partitionTimestamp,
            long partitionNameTxn,
            CharSequence columnName,
            long columnNameTxn
    ) {
        TableUtils.setPathForNativePartition(
                path.trimTo(rootLen),
                timestampType,
                partitionBy,
                partitionTimestamp,
                partitionNameTxn
        );
        dFile(path, columnName, columnNameTxn);
    }

    private void removeStaleFile(LPSZ file) {
        if (!ff.removeQuiet(file)) {
            final int errno = ff.errno();
            if (ff.exists(file)) {
                throw CairoException.critical(errno).put("cannot remove stale column file [path=").put(file).put(']');
            }
        }
    }

    /**
     * Removes the column's files under its new version in the partition. A rolled-back UPDATE can leave there a hard
     * link to the committed data, which the new link would collide with, and an index of the data, which ADD INDEX
     * would later adopt as the column's index instead of building one.
     */
    private void removeStaleFiles(
            int timestampType,
            int partitionBy,
            long partitionTimestamp,
            long partitionNameTxn,
            CharSequence columnName,
            byte indexType,
            long columnNameTxn
    ) {
        TableUtils.setPathForNativePartition(other.trimTo(rootLen), timestampType, partitionBy, partitionTimestamp, partitionNameTxn);
        final int plen = other.size();
        removeStaleFile(dFile(other, columnName, columnNameTxn));
        if (IndexType.isPosting(indexType)) {
            if (PostingIndexUtils.removeAllSealedFiles(ff, other, plen, columnName, columnNameTxn)) {
                throw CairoException.critical(0).put("cannot remove stale index files [path=").put(other.trimTo(plen))
                        .put(", column=").put(columnName).put(']');
            }
        } else {
            removeStaleFile(IndexFactory.valueFileName(indexType, other.trimTo(plen), columnName, columnNameTxn, columnNameTxn));
        }
        removeStaleFile(IndexFactory.keyFileName(indexType, other.trimTo(plen), columnName, columnNameTxn));
    }
}
