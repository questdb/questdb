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

import io.questdb.cairo.sql.PartitionFrameSource;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.Os;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;

import static io.questdb.cairo.TableUtils.*;

/**
 * Package-private Delta storage helpers extracted from {@link TableWriter} (filesystem base sync,
 * pre-switch adaptive manifest cleanup, Parquet base timestamp bounds, and cold-Delta indexing).
 */
final class TableWriterDeltaSupport {
    private static final Log LOG = LogFactory.getLog(TableWriterDeltaSupport.class);

    private TableWriterDeltaSupport() {
    }

    static void addColdDeltaIndex(TableWriter writer, int columnIndex, long seqTxn, boolean isNewColumn) {
        final TxWriter txWriter = writer.getTxWriter();
        final PartitionDeltaWriter deltaWriter = writer.getPartitionDeltaWriter();
        for (int partitionIndex = 0, n = txWriter.getPartitionCount(); partitionIndex < n; partitionIndex++) {
            if (deltaWriter == null || !txWriter.getPartitionHasDelta(partitionIndex)) {
                throw CairoException.critical(0).put("cannot index a Delta table partition without a catalog [table=")
                        .put(writer.getTableToken())
                        .put(", partitionTimestamp=").ts(writer.getTimestampType(), txWriter.getPartitionTimestampByIndex(partitionIndex))
                        .put(']');
            }
            deltaWriter.addIndex(writer, partitionIndex, columnIndex, seqTxn, isNewColumn);
        }
    }

    /**
     * Reads the timestamp bounds of a Delta partition's Parquet base into {@code outMinMaxAddr}
     * (16 bytes: min then max), from the metadata slot the catalog selects at its committed length.
     * Returns {@code false} without a catalog or for a native base, which the caller reads as before.
     */
    static boolean readParquetBaseMinMaxTimestamps(
            TableWriter writer,
            int partitionIndex,
            PartitionFrameSource deltaBaseSource,
            ParquetMetaFileReader parquetMetaReader,
            Path tableRootPath,
            int tableRootLen,
            long outMinMaxAddr
    ) {
        final TxWriter txWriter = writer.getTxWriter();
        if (!txWriter.getPartitionHasDelta(partitionIndex)) {
            return false;
        }
        final PartitionDeltaWriter deltaWriter = writer.getPartitionDeltaWriter();
        if (deltaWriter == null) {
            return false;
        }
        deltaWriter.readBaseSource(writer, partitionIndex, deltaBaseSource);
        final int kind = deltaBaseSource.getKind();
        if (kind != PartitionFrameSource.PARQUET
                && kind != PartitionFrameSource.REMOTE_PARQUET
                && kind != PartitionFrameSource.BASE_LOCAL_PARQUET) {
            return false;
        }
        // The catalog's base can sit in either slot and outgrow the _txn Parquet size.
        final FilesFacade ff = writer.getFilesFacade();
        final long committedBytes = deltaBaseSource.getMetadataCommittedBytes();
        final Path metaPath = Path.getThreadLocal2(tableRootPath).trimTo(tableRootLen);
        final long metadataNameTxn = kind == PartitionFrameSource.BASE_LOCAL_PARQUET
                ? txWriter.getPartitionNameTxn(partitionIndex)
                : deltaBaseSource.getPartitionNameTxn();
        setPathForNativePartition(
                metaPath,
                writer.getTimestampType(),
                writer.getPartitionBy(),
                txWriter.getPartitionTimestampByIndex(partitionIndex),
                metadataNameTxn
        );
        deltaBaseSource.appendBasePath(metaPath);
        metaPath.concat(deltaBaseSource.getMetadataSlot() == 0 ? PARQUET_METADATA_FILE_NAME : PARQUET_METADATA_B_FILE_NAME);
        final long fd = openRO(ff, metaPath.$(), LOG);
        final long addr;
        try {
            final long available = ff.length(fd);
            if (committedBytes <= 0 || available < committedBytes) {
                throw CairoException.critical(0)
                        .put("Parquet metadata is shorter than catalog prefix [path=").put(metaPath)
                        .put(", required=").put(committedBytes)
                        .put(", available=").put(available).put(']');
            }
            addr = mapRO(ff, fd, committedBytes, MemoryTag.MMAP_PARQUET_METADATA_READER);
        } finally {
            ff.close(fd);
        }
        // The committed prefix ends with the base's own footer.
        try {
            parquetMetaReader.of(addr, committedBytes);
            parquetMetaReader.resolveLastFooter(false);
            final int rowGroupCount = parquetMetaReader.getRowGroupCount();
            final int timestampIndex = parquetMetaReader.getDesignatedTimestampColumnIndex();
            if (rowGroupCount == 0) {
                Unsafe.getUnsafe().putLong(outMinMaxAddr, Long.MAX_VALUE);
                Unsafe.getUnsafe().putLong(outMinMaxAddr + Long.BYTES, Long.MIN_VALUE);
            } else {
                assert timestampIndex > -1;
                Unsafe.getUnsafe().putLong(outMinMaxAddr, parquetMetaReader.getRowGroupMinTimestamp(0, timestampIndex));
                Unsafe.getUnsafe().putLong(outMinMaxAddr + Long.BYTES, parquetMetaReader.getRowGroupMaxTimestamp(rowGroupCount - 1, timestampIndex));
            }
        } finally {
            parquetMetaReader.clear();
            ff.munmap(addr, committedBytes, MemoryTag.MMAP_PARQUET_METADATA_READER);
        }
        return true;
    }

    static void readTimestampBounds(TableWriter writer, int partitionIndex, long outMinMaxAddr) {
        final PartitionDeltaWriter deltaWriter = writer.getPartitionDeltaWriter();
        if (deltaWriter == null) {
            throw CairoException.critical(0)
                    .put("cannot read Delta timestamp bounds without a delta writer [table=").put(writer.getTableToken()).put(']');
        }
        deltaWriter.readTimestampBounds(writer, partitionIndex, outMinMaxAddr);
    }

    static void removePreSwitchWalEpochManifests(CairoConfiguration configuration, FilesFacade ff, Path path, int pathSize) {
        try {
            boolean removed = false;
            for (int gen = 0; gen < DurableEpochManifest.GENERATION_COUNT; gen++) {
                path.trimTo(pathSize).concat(DurableEpochManifest.FILE_NAME).put('.').put(gen);
                if (ff.exists(path.$()) && !DurableEpochManifest.isDeltaMeta(ff, path, pathSize, gen)) {
                    if (ff.removeQuiet(path.$())) {
                        removed = true;
                    }
                }
            }
            if (removed) {
                DurableEpochManifest.fsyncDirectory(configuration, path.trimTo(pathSize), pathSize);
            }
        } finally {
            path.trimTo(pathSize);
        }
    }

    static void replaceColdDeltaIndexCovers(TableWriter writer, int columnIndex, long seqTxn) {
        final TxWriter txWriter = writer.getTxWriter();
        PartitionDeltaWriter deltaWriter = null;
        for (int partitionIndex = 0, n = txWriter.getPartitionCount(); partitionIndex < n; partitionIndex++) {
            if (!txWriter.getPartitionHasDelta(partitionIndex)) {
                continue;
            }
            if (deltaWriter == null) {
                deltaWriter = writer.getPartitionDeltaWriter();
                if (deltaWriter == null) {
                    return;
                }
            }
            deltaWriter.replaceIndexCovers(writer, partitionIndex, columnIndex, seqTxn);
        }
    }

    static void syncDirectory(FilesFacade ff, Path syncPath) {
        if (!Os.isWindows()) {
            ff.fsyncAndClose(openRO(ff, syncPath.$(), LOG));
        }
    }

    static void syncFile(FilesFacade ff, Path syncPath, boolean listed) {
        final long size = ff.length(syncPath.$());
        long fd = -1;
        if (size >= 0) {
            fd = Os.isWindows() ? ff.openRW(syncPath.$(), CairoConfiguration.O_NONE) : ff.openRO(syncPath.$());
        }
        if (fd < 0) {
            final int errno = ff.errno();
            // While the writer holds the table, only purge jobs delete its files, and only obsolete versions.
            // A listed file they removed before its sync is not part of the base.
            if (listed && !ff.exists(syncPath.$())) {
                return;
            }
            throw CairoException.critical(errno).put(size < 0 ? "missing Delta base file [path=" : "cannot open Delta base file [path=")
                    .put(syncPath).put(']');
        }
        try {
            if (ff.length(fd) != size) {
                throw CairoException.critical(0).put("Delta base changed during sync [path=").put(syncPath).put(']');
            }
            ff.fsync(fd);
        } finally {
            ff.close(fd);
        }
    }

    static void syncFiles(FilesFacade ff, Path syncPath) {
        final int len = syncPath.size();
        final long find = ff.findFirst(syncPath.$());
        if (find <= 0) {
            throw CairoException.critical(ff.errno()).put("cannot sync Delta base [path=").put(syncPath).put(']');
        }
        try {
            int next;
            do {
                long name = ff.findName(find);
                if (Files.notDots(name)) {
                    int type = ff.findType(find);
                    syncPath.trimTo(len).concat(name);
                    if (type == Files.DT_UNKNOWN) {
                        if (ff.isSoftLink(syncPath.$())) {
                            type = Files.DT_LNK;
                        } else if (ff.isDirOrSoftLinkDir(syncPath.$())) {
                            type = Files.DT_DIR;
                        } else if (ff.exists(syncPath.$())) {
                            type = Files.DT_FILE;
                        } else {
                            // Entry vanished concurrently (e.g. background purge) before stat.
                            continue;
                        }
                    }
                    if (type == Files.DT_DIR) {
                        syncFiles(ff, syncPath);
                    } else if (type == Files.DT_FILE) {
                        syncFile(ff, syncPath, true);
                    } else {
                        throw CairoException.nonCritical().put("unsupported linked Delta base file [path=").put(syncPath).put(']');
                    }
                }
            } while ((next = ff.findNext(find)) > 0);
            if (next < 0) {
                throw CairoException.critical(ff.errno()).put("cannot list Delta base [path=").put(syncPath).put(']');
            }
        } finally {
            ff.findClose(find);
            syncPath.trimTo(len);
        }
        syncDirectory(ff, syncPath);
    }
}
