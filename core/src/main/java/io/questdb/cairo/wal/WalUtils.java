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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.DurableEpochManifest;
import io.questdb.cairo.TableDefinitionExtension;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriterMetadata;
import io.questdb.cairo.TxWriter;
import io.questdb.cairo.file.BlockFileReader;
import io.questdb.cairo.lv.LiveViewEvent;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.mv.MatViewStateReader;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCMR;
import io.questdb.cairo.vm.api.MemoryMARW;
import io.questdb.cairo.wal.seq.TableSequencerImpl;
import io.questdb.cairo.wal.seq.TableTransactionLogFile;
import io.questdb.cairo.wal.seq.TableTransactionLogV1;
import io.questdb.cairo.wal.seq.TableTransactionLogV2;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Chars;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Os;
import io.questdb.std.ReadOnlyObjList;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8s;

import static io.questdb.cairo.wal.WalTxnType.LIVE_VIEW_DATA;
import static io.questdb.cairo.wal.WalTxnType.MAT_VIEW_DATA;
import static io.questdb.cairo.wal.WalTxnType.MAT_VIEW_INVALIDATE;

public class WalUtils {
    public static final String CONVERT_FILE_NAME = "_convert";
    public static final int DROP_TABLE_STRUCTURE_VERSION = -2;
    public static final int DROP_TABLE_WAL_ID = -2;
    public static final String EVENT_FILE_NAME = "_event";
    public static final String EVENT_INDEX_FILE_NAME = "_event.i";
    public static final CharSequence INITIAL_META_FILE_NAME = "_meta.0";
    public static final int METADATA_WALID = -1;
    // The sequencer record of ALTER TABLE ... RESUME WAL FROM TXN. At seqTxn N it skips the transactions [from, to],
    // to < N: the segment id holds N - from and the segment txn N - to, so neither is ever 0. See WalSkips.
    public static final int SKIP_WAL_ID = -3;
    public static final int MIN_WAL_ID = SKIP_WAL_ID;
    // Per-table marker file written on the freshly-created table of an ALTER TABLE ... REBASE WAL. Lives
    // in the table dir and is permanent (survives restart, never removed). When the uploader first records
    // the table in the replication index it stats this marker and, if present, skips the empty seed txn and
    // records first_txn=2; a replica stalls instead of building the table from empty until a physical copy
    // arrives. This is handled entirely via the marker + first_txn, not via a getReplicationStatus byte
    // (that callback only ever returns ACTIVE/SUSPENDED/DISABLED).
    public static final String REBASE_NEW_FILE_NAME = "_rebase_new";
    // Per-table marker written on the OLD (source) dir of an ALTER TABLE ... REBASE WAL. The uploader
    // stats it as the source dir winds down and records the table in the replication index with the
    // rebase-source flag (high bit of last_txn) instead of a drop, so the object-store baseline is kept
    // for the rebased table and replicas treat the table as replication-disabled (they keep what they
    // have). The dir is purged locally by the normal WAL apply/purge jobs.
    public static final String REBASE_SOURCE_FILE_NAME = "_rebase_source";
    public static final int SEG_MIN_ID = 0;
    public static final int SEG_NONE_ID = Integer.MAX_VALUE >> 2;
    public static final int SEG_MAX_ID = SEG_NONE_ID - 1;
    public static final String SEQ_DIR = "txn_seq";
    public static final String SEQ_DIR_DEPRECATED = "seq";
    public static final long SEQ_META_COVERING_COLUMN_CHECKSUM_SALT = 0x434F5652; // COVR
    public static final long SEQ_META_INDEX_TYPE_CHECKSUM_SALT = 0x494E4458; // INDX
    public static final long SEQ_META_OFFSET_WAL_LENGTH = 0;
    public static final long SEQ_META_OFFSET_WAL_VERSION = SEQ_META_OFFSET_WAL_LENGTH + Integer.BYTES;
    public static final long SEQ_META_OFFSET_STRUCTURE_VERSION = SEQ_META_OFFSET_WAL_VERSION + Integer.BYTES;
    public static final long SEQ_META_OFFSET_COLUMN_COUNT = SEQ_META_OFFSET_STRUCTURE_VERSION + Long.BYTES;
    public static final long SEQ_META_OFFSET_TIMESTAMP_INDEX = SEQ_META_OFFSET_COLUMN_COUNT + Integer.BYTES;
    public static final long SEQ_META_TABLE_ID = SEQ_META_OFFSET_TIMESTAMP_INDEX + Integer.BYTES;
    public static final long SEQ_META_SUSPENDED = SEQ_META_TABLE_ID + Integer.BYTES;
    public static final long SEQ_META_OFFSET_COLUMNS = SEQ_META_SUSPENDED + Byte.BYTES;
    public static final String TABLE_REGISTRY_NAME_FILE = "tables.d";
    public static final String TXNLOG_FILE_NAME = "_txnlog";
    public static final String TXNLOG_FILE_NAME_META_INX = "_txnlog.meta.i";
    public static final String TXNLOG_FILE_NAME_META_VAR = "_txnlog.meta.d";
    public static final String TXNLOG_PARTS_DIR = "_txn_parts";
    public static final int WALE_HEADER_SIZE = Integer.BYTES + Integer.BYTES;
    public static final long WALE_MAX_TXN_OFFSET_32 = 0L;
    // DEFAULT DEDUP mode means following the table definition. If the table has dedup enabled, then
    // the commit will deduplicate the data, otherwise it will not.
    public static final byte WAL_DEDUP_MODE_DEFAULT = 0;
    // NO_DEDUP mode means not deduplicating the data, even if the table definition has dedup enabled. For future use.
    public static final byte WAL_DEDUP_MODE_NO_DEDUP = WAL_DEDUP_MODE_DEFAULT + 1;
    // UPSERT_NEW mode means inserting new data when the keys match, this is the initially supported deduplication type.
    public static final byte WAL_DEDUP_MODE_UPSERT_NEW = WAL_DEDUP_MODE_NO_DEDUP + 1;
    // REPLACE_RANGE mode means replacing the existing range of data with the new data.
    public static final byte WAL_DEDUP_MODE_REPLACE_RANGE = WAL_DEDUP_MODE_UPSERT_NEW + 1;
    public static final byte WAL_DEDUP_MODE_MAX = WAL_DEDUP_MODE_REPLACE_RANGE;
    public static final int WAL_FORMAT_OFFSET_32 = Integer.BYTES;
    public static final short WAL_FORMAT_VERSION = 0;
    public static final short WALE_FORMAT_VERSION = WAL_FORMAT_VERSION;
    public static final short WALE_LIVE_VIEW_FORMAT_VERSION = WALE_FORMAT_VERSION + 3;
    public static final short WALE_MAT_VIEW_FORMAT_VERSION = WALE_FORMAT_VERSION + 1;
    public static final short WALE_REMOTE_FORMAT_VERSION = WALE_FORMAT_VERSION + 4;
    public static final short WALE_VIEW_FORMAT_VERSION = WALE_MAT_VIEW_FORMAT_VERSION + 1;
    public static final String WAL_INDEX_FILE_NAME = "_wal_index.d";
    public static final String WAL_NAME_BASE = "wal";
    public static final String WAL_PENDING_FS_MARKER = ".pending";
    public static final int WAL_SEQUENCER_FORMAT_VERSION_V1 = 0;
    public static final int WAL_SEQUENCER_FORMAT_VERSION_V2 = 1;
    public static long WAL_DEFAULT_BASE_TABLE_TXN = Long.MIN_VALUE;
    public static long WAL_DEFAULT_LAST_PERIOD_HI = Long.MIN_VALUE;
    public static long WAL_DEFAULT_LAST_REFRESH_TIMESTAMP = Long.MIN_VALUE;
    private static final Log LOG = LogFactory.getLog(WalUtils.class);
    // Sentinel returned by liveViewMaxBaseSeqTxnFromRecord for a record that is not a
    // LIVE_VIEW_DATA block, so the backward scan keeps looking. Distinct from a real
    // maxBaseSeqTxn (>= 0) and from the not-found / unreadable result (-1).
    private static final long LV_SCAN_CONTINUE = Long.MIN_VALUE;

    /**
     * Builds a complete rebased table in the staging directory {@code dstDir} for
     * {@code ALTER TABLE ... REBASE WAL}: clones the source table's data (hard-links the immutable
     * partition column files, copies the table-root files, excludes the sequencer {@code txn_seq} and
     * WAL segment dirs {@code wal*} plus transient markers), resets {@code _txn}/{@code _meta} to a fresh
     * table (seqTxn 0, new tableId, metadataVersion 0), and creates the sequencer files. The caller
     * positions {@code srcDir}/{@code dstDir} at the respective table dirs and must have created
     * {@code dstDir}; it then renames {@code dstDir} into place atomically. No in-memory sequencer is
     * registered and the WAL listener is not notified - the live sequencer opens lazily on first access.
     * When {@code markRebased} is set, the permanent {@code _rebase_new} marker is written too (see below).
     * Under ADAPTIVE the clone gets its own generation-zero anchor, unless {@code localDurabilityEnabled} is
     * false (a replica, which keeps no save point).
     */
    // Returns the txn of the save point published for the clone, or -1 when none is.
    public static long cloneTableDirForRebase(
            CairoConfiguration configuration,
            WalDirectoryPolicy walDirectoryPolicy,
            TableDefinitionExtension definitionExtension,
            Path srcDir,
            Path dstDir,
            TableToken newToken,
            int newTableId,
            boolean markRebased,
            boolean localDurabilityEnabled,
            StringSink nameSink
    ) {
        final FilesFacade ff = configuration.getFilesFacade();
        final int dirMode = configuration.getMkDirMode();
        final int srcLen = srcDir.size();
        final int dstLen = dstDir.size();
        final ReadOnlyObjList<String> definitionFileNames = definitionExtension.getDefinitionFileNames();
        final long pFind = ff.findFirst(srcDir.$());
        if (pFind < 1) {
            throw CairoException.critical(ff.errno()).put("could not list table dir for rebase [path=").put(srcDir).put(']');
        }
        try {
            do {
                final long pName = ff.findName(pFind);
                if (!Files.notDots(pName)) {
                    continue;
                }
                final int type = ff.findType(pFind);
                nameSink.clear();
                Utf8s.utf8ToUtf16Z(pName, nameSink);
                if (type == Files.DT_FILE) {
                    if (isRebaseClonedRootFile(nameSink, definitionFileNames)) {
                        srcDir.trimTo(srcLen).concat(pName);
                        dstDir.trimTo(dstLen).concat(pName);
                        if (ff.copy(srcDir.$(), dstDir.$()) < 0) {
                            throw CairoException.critical(ff.errno()).put("could not clone table file [from=").put(srcDir).put(", to=").put(dstDir).put(']');
                        }
                    }
                } else if (!isRebaseExcludedDir(nameSink)) {
                    // A data partition directory: hard-link the immutable column files inside it.
                    srcDir.trimTo(srcLen).concat(pName);
                    dstDir.trimTo(dstLen).concat(pName);
                    ff.mkdir(dstDir.$(), dirMode);
                    if (ff.hardLinkDirRecursive(srcDir, dstDir, dirMode) < 0) {
                        throw CairoException.critical(ff.errno()).put("could not hard-link partition for rebase [from=").put(srcDir).put(", to=").put(dstDir).put(']');
                    }
                }
                srcDir.trimTo(srcLen);
                dstDir.trimTo(dstLen);
            } while (ff.findNext(pFind) > 0);
        } finally {
            ff.findClose(pFind);
            srcDir.trimTo(srcLen);
            dstDir.trimTo(dstLen);
        }

        // Reset _txn (seqTxn=0, lag, structure version=0) and _meta (new tableId, metadataVersion=0) in
        // the staging dir - exactly as WAL conversion does (TableConverter) - then create the sequencer
        // files so the rename carries a complete table into place.
        final int timestampType;
        final int partitionBy;
        try (
                TxWriter txWriter = new TxWriter(ff, configuration);
                MemoryMARW metaMem = Vm.getCMARWInstance()
        ) {
            txWriter.ofRW(dstDir.concat(TableUtils.TXN_FILE_NAME).$());
            // Nothing commits through this TxWriter: the resets below write the mapped _txn in place, so the grade
            // set here does not apply to them. Under ADAPTIVE the staging tree flush below makes _txn durable.
            txWriter.setCommitMode(CommitMode.structuralCommitMode(configuration.getCommitMode()));
            txWriter.resetLagValuesUnsafe();
            TableUtils.openSmallFile(ff, dstDir.trimTo(dstLen), dstLen, metaMem, TableUtils.META_FILE_NAME, MemoryTag.MMAP_TABLE_WRITER);
            metaMem.putInt(TableUtils.META_OFFSET_TABLE_ID, newTableId);
            // Through resetMetadataVersion, never a raw putLong: the metadataVersion is checksummed into the
            // meta-format minor-version field, so rewriting it in place otherwise switches off every
            // version-gated tail field and the clone silently loses its TTL and table format.
            TableUtils.resetMetadataVersion(metaMem, 0);
            txWriter.resetStructureVersionUnsafe();

            TableUtils.openSmallFile(ff, dstDir.trimTo(dstLen), dstLen, metaMem, TableUtils.META_FILE_NAME, MemoryTag.MMAP_TABLE_WRITER);
            try (TableWriterMetadata metadata = new TableWriterMetadata(newToken)) {
                metadata.reload(dstDir.trimTo(dstLen), metaMem);
                TableSequencerImpl.createSequencerFiles(configuration, walDirectoryPolicy, dstDir.trimTo(dstLen), metadata, newToken, newTableId);
                timestampType = metadata.getTimestampIndex() < 0
                        ? ColumnType.TIMESTAMP
                        : metadata.getColumnType(metadata.getTimestampIndex());
                partitionBy = metadata.getPartitionBy();
            }
        }
        dstDir.trimTo(dstLen);
        try (Path dstSeqDir = new Path()) {
            dstSeqDir.of(dstDir).concat(SEQ_DIR);
            definitionExtension.rebaseDefinitionFiles(ff, srcDir, dstDir, dstSeqDir, newToken);
        } finally {
            srcDir.trimTo(srcLen);
            dstDir.trimTo(dstLen);
        }

        // The clone is a new table, with _txn and _meta just reset, so it needs its own epoch anchor;
        // isRebaseClonedRootFile leaves the source's save point out of the copy. Publish generation zero here, in
        // the staging dir, so the rename makes visible a table that is self-consistent from the start: a boot
        // that finds the dir, as the live table or as a crash orphan the root scan adopts, can validate its epoch.
        long baselineTxn = -1;
        if (configuration.getCommitMode() == CommitMode.ADAPTIVE && localDurabilityEnabled) {
            baselineTxn = DurableEpochManifest.publishInitialAt(
                    configuration,
                    newToken,
                    dstDir.trimTo(dstLen),
                    timestampType,
                    partitionBy,
                    definitionExtension
            );
            dstDir.trimTo(dstLen);
        }

        // Mark the new table rebased while it is still invisible in the staging dir, so the permanent
        // _rebase_new marker is in place before the rename makes the table observable to the uploader.
        // The uploader's first poll stats this marker and, if present, skips the empty seed txn and records
        // first_txn=2 (otherwise it would lock first_txn=0 and a replica would build the table from an
        // incomplete baseline). The replica variant follows the primary's dir and must NOT mark rebased, so
        // markRebased is false there. No-op effect in OSS, which has no uploader to consume the marker.
        if (markRebased) {
            writeRebaseNewMarker(ff, dstDir);
        }

        // ADAPTIVE makes the staging table durable before the caller's rename publishes it, since the rename
        // itself does not (the caller fsyncs the destination parent after it). Without this, a power loss could
        // publish a table with a size-0 _meta, which recovery suspends on.
        // REBASE staging is local truth, not downloaded state: keep the configured grade.
        if (configuration.getCommitMode() == CommitMode.ADAPTIVE) {
            dstDir.trimTo(dstLen);
            syncStagingTreeDurable(ff, dstDir);
            dstDir.trimTo(dstLen);
        }
        return baselineTxn;
    }

    // Recursively makes every file under {@code dir} durable (MS_SYNC msync of the full range, then fdatasync),
    // then fsyncs {@code dir}, so a REBASE WAL staging table is durable before the caller's rename publishes it.
    // Hard-linked partition columns are synced too: durability is tracked per path, so an unsynced new path can
    // be lost even though it shares a durable inode. fdatasync of a new file does not make its directory entry
    // durable, only an fsync of the parent does. Children are synced before {@code dir}, so a child directory's
    // entries are durable before its own entry in this parent. {@code dir} is restored to its entry length.
    private static void syncStagingTreeDurable(FilesFacade ff, Path dir) {
        final int len = dir.size();
        final long pFind = ff.findFirst(dir.$());
        if (pFind < 0) {
            throw CairoException.critical(ff.errno())
                    .put("could not enumerate rebase staging directory for durability [path=").put(dir).put(']');
        }
        if (pFind > 0) {
            try {
                do {
                    final long pName = ff.findName(pFind);
                    if (!Files.notDots(pName)) {
                        continue;
                    }
                    dir.trimTo(len).concat(pName);
                    final int type = ff.findType(pFind);
                    // A file system that reports no entry type (DT_UNKNOWN) is asked whether the entry is a
                    // directory: opening a directory as a file, or recursing into a file, fails the REBASE WAL.
                    if (type == Files.DT_FILE || (type == Files.DT_UNKNOWN && !ff.isDirOrSoftLinkDir(dir.$()))) {
                        fsyncMappedFile(ff, dir);
                    } else {
                        syncStagingTreeDurable(ff, dir);
                    }
                    dir.trimTo(len);
                } while (ff.findNext(pFind) > 0);
            } finally {
                ff.findClose(pFind);
                dir.trimTo(len);
            }
        }
        // With every child durable, fsync this directory so the children's entries are durable before the
        // rename publishes it.
        fsyncDirDurable(ff, dir);
    }

    // fsyncs one staging directory so its entries are durable; a no-op on Windows, which has no directory fsync.
    // Fail-stop, as TableUtils.fsyncDirDurable: this barrier stands between a power loss and a rename that
    // publishes entries pointing at non-durable inodes. openRO can fail for transient reasons such as EMFILE,
    // so a failure propagates instead of skipping the barrier.
    private static void fsyncDirDurable(FilesFacade ff, Path dir) {
        if (Os.isWindows()) {
            return;
        }
        final long dirFd = ff.openRO(dir.$());
        if (dirFd < 0) {
            throw CairoException.critical(ff.errno())
                    .put("could not open rebase staging directory for fsync [path=").put(dir).put(']');
        }
        ff.fsyncAndClose(dirFd);
    }

    // Map the file's full extent, MS_SYNC msync it (flushes the mmap-written content and advances its durable
    // extent) then fdatasync for the on-device size. A no-op for a 0-length file.
    // Fail-stop for the same reason as fsyncDirDurable: an unopenable or unmappable staging file leaves
    // content that the publishing rename would expose as durable when it is not.
    private static void fsyncMappedFile(FilesFacade ff, Path filePath) {
        final long fd = ff.openRWExisting(filePath.$());
        if (fd < 0) {
            throw CairoException.critical(ff.errno())
                    .put("could not open rebase staging file for durability [path=").put(filePath).put(']');
        }
        try {
            final long size = ff.length(fd);
            if (size > 0) {
                final long addr = ff.mmap(fd, size, 0, Files.MAP_RW, MemoryTag.MMAP_TABLE_WRITER);
                if (addr == -1 || addr == 0) {
                    throw CairoException.critical(ff.errno())
                            .put("could not map rebase staging file for durability [path=").put(filePath)
                            .put(", size=").put(size).put(']');
                }
                try {
                    ff.msync(addr, size, false);
                } finally {
                    ff.munmap(addr, size, MemoryTag.MMAP_TABLE_WRITER);
                }
                ff.fdatasync(fd);
            }
        } finally {
            ff.close(fd);
        }
    }

    public static void createTxnLogFile(FilesFacade ff, MemoryMARW mem, Path txnSeqDirPath, long tableCreateDate, int chunkSize, int mkDirMode) {
        int rootLen = txnSeqDirPath.size();
        try {
            if (chunkSize < 1) {
                mem.smallFile(ff, txnSeqDirPath.concat(WalUtils.TXNLOG_FILE_NAME).$(), MemoryTag.MMAP_DEFAULT);
                mem.putInt(WAL_SEQUENCER_FORMAT_VERSION_V1);
                mem.putLong(0L);
                mem.putLong(tableCreateDate);
                mem.close();
            } else {
                mem.smallFile(ff, txnSeqDirPath.concat(WalUtils.TXNLOG_FILE_NAME).$(), MemoryTag.MMAP_DEFAULT);
                mem.putInt(WAL_SEQUENCER_FORMAT_VERSION_V2);
                mem.putLong(0L);
                mem.putLong(tableCreateDate);
                mem.putInt(chunkSize);
                // A new log has no flushed-through field and no slot, whatever an existing file held there.
                mem.putLong(TableTransactionLogV2.UNSYNCED_FROM_TXN_OFFSET_64, 0L);
                mem.putLong(TableTransactionLogV2.KNOWN_MAX_TXN_OFFSET_64, 0L);
                mem.jumpTo(TableTransactionLogFile.HEADER_SIZE);
                mem.close(false);

                txnSeqDirPath.trimTo(rootLen).concat(WalUtils.TXNLOG_PARTS_DIR);
                if (!ff.exists(txnSeqDirPath.$())) {
                    ff.mkdir(txnSeqDirPath.$(), mkDirMode);
                }
            }
        } finally {
            txnSeqDirPath.trimTo(rootLen);
        }
    }

    /**
     * Whether the {@link #REBASE_NEW_FILE_NAME} marker exists in the table dir.
     *
     * @param tableDirPath path positioned at the table directory ({@code <dbRoot>/<dirName>}); restored on return.
     */
    public static boolean isRebaseNewMarkerPresent(FilesFacade ff, Path tableDirPath) {
        final int len = tableDirPath.size();
        try {
            return ff.exists(tableDirPath.concat(REBASE_NEW_FILE_NAME).$());
        } finally {
            tableDirPath.trimTo(len);
        }
    }

    /**
     * Validate equivalent of "^\d+$" regex: a WAL segment directory or a sequencer part file.
     */
    public static boolean matchesNumberPattern(Utf8Sequence name) {
        final int n = name.size();
        if (n == 0) {
            return false;
        }
        for (int i = 0; i < n; i++) {
            final byte b = name.byteAt(i);
            if (b < '0' || b > '9') {
                return false;
            }
        }
        return true;
    }

    /**
     * Validate equivalent of "^wal\d+$" regex: a WAL directory, whose id follows {@link #WAL_NAME_BASE}.
     */
    public static boolean matchesWalNamePattern(Utf8Sequence name) {
        final int len = name.size();
        if (len < (WAL_NAME_BASE.length() + 1)) {
            return false;
        }
        if (name.byteAt(0) != 'w' || name.byteAt(1) != 'a' || name.byteAt(2) != 'l') {
            return false;  // Not a "wal" prefix.
        }
        for (int i = 3; i < len; ++i) {
            final byte b = name.byteAt(i);
            if (b < '0' || b > '9') {
                return false; // Not a number.
            }
        }
        return true;
    }

    /**
     * Retrieves the last refresh state for a materialized view, taking its base table id from the {@code _mv.s}
     * state file alone. See {@link #readMatViewState(Path, TableToken, CairoConfiguration, MemoryCMR, WalEventReader,
     * BlockFileReader, MatViewStateReader, long)}.
     */
    public static boolean readMatViewState(
            Path tablePath,
            TableToken tableToken,
            CairoConfiguration configuration,
            MemoryCMR txnLogMemory,
            WalEventReader walEventReader,
            BlockFileReader blockFileReader,
            MatViewStateReader matViewStateReader
    ) {
        return readMatViewState(
                tablePath,
                tableToken,
                configuration,
                txnLogMemory,
                walEventReader,
                blockFileReader,
                matViewStateReader,
                Long.MAX_VALUE
        );
    }

    /**
     * Retrieves the last refresh state for a materialized view.
     * <p>
     * The state comes from the newest {@code MAT_VIEW_DATA} or {@code MAT_VIEW_INVALIDATE} event above
     * {@code appliedSeqTxn}, the view's applied seqTxn, past the unapplied transactions that carry no view state and
     * the structural transactions, which carry no WAL event. When there is none, it comes from the newest applied
     * transaction with a WAL event: its view state event, or the {@code _mv.s} state file, which holds the state of the
     * applied transactions, when the event carries no view state. The event comes first because the WAL apply job only
     * logs a failed write of the state file after it commits a refresh. An event that cannot be opened gives the state
     * file's state too, and so does a txn-log part that the WAL purge job deleted or that cannot be opened, and a scan
     * that finds no transaction with a WAL event. The base table id comes from the newest
     * {@code MAT_VIEW_INVALIDATE} event above {@code appliedSeqTxn}, and otherwise from the {@code _mv.s} state file,
     * which the WAL apply job writes before it marks a view state event applied and keeps when it applies a data
     * commit. A data commit cannot carry the id. Bounding the scan by the applied seqTxn keeps the load from opening
     * the event of every refresh commit in the view's unpurged WAL.
     * <p>
     * Note: This function is intended to be used during the initialization phase only.
     * It has been extracted into `WalUtils` solely to facilitate its usage in tests.
     *
     * @param tablePath          the path to the table
     * @param tableToken         the table token
     * @param configuration      the Cairo configuration
     * @param txnLogMemory       the memory to iterate over transaction logs
     * @param walEventReader     the reader to read WAL events
     * @param blockFileReader    the reader to read the state file
     * @param matViewStateReader the reader used to collect the state
     * @param appliedSeqTxn      the seqTxn the view's table has applied up to; -1 scans every transaction and
     *                           Long.MAX_VALUE none, taking the base table id from the state file alone
     * @return true if the last mat view state was successfully retrieved, false otherwise
     */
    public static boolean readMatViewState(
            Path tablePath,
            TableToken tableToken,
            CairoConfiguration configuration,
            MemoryCMR txnLogMemory,
            WalEventReader walEventReader,
            BlockFileReader blockFileReader,
            MatViewStateReader matViewStateReader,
            long appliedSeqTxn
    ) {
        final MatViewStateScan scan = new MatViewStateScan(appliedSeqTxn);
        try (MemoryCMR mem = txnLogMemory) {
            final int tablePathLen = tablePath.size();
            mem.smallFile(configuration.getFilesFacade(), tablePath.concat(SEQ_DIR).concat(TXNLOG_FILE_NAME).$(), MemoryTag.MMAP_TX_LOG);
            if (mem.size() < TableTransactionLogFile.HEADER_SIZE) {
                throw CairoException.critical(0).put("invalid transaction log file [path=")
                        .put(tablePath)
                        .put(", size=")
                        .put(mem.size())
                        .put(']');
            }
            final int formatVersion = mem.getInt(TableTransactionLogFile.TX_LOG_STRUCTURE_VERSION_OFFSET);
            if (formatVersion == WAL_SEQUENCER_FORMAT_VERSION_V1) {
                final long txnCount = mem.getLong(TableTransactionLogFile.MAX_TXN_OFFSET_64);
                if (txnCount > 0 && mem.size() >= TableTransactionLogFile.HEADER_SIZE + txnCount * TableTransactionLogV1.RECORD_SIZE) {
                    for (long txn = txnCount - 1; txn >= 0; txn--) {
                        final long offset = TableTransactionLogFile.HEADER_SIZE + txn * TableTransactionLogV1.RECORD_SIZE;
                        if (scan.process(
                                mem,
                                offset,
                                txn + 1,
                                tablePath,
                                tablePathLen,
                                walEventReader,
                                blockFileReader,
                                matViewStateReader,
                                tableToken
                        )) {
                            break;
                        }
                    }
                }
            } else if (formatVersion == WAL_SEQUENCER_FORMAT_VERSION_V2) {
                final long txnCount = mem.getLong(TableTransactionLogFile.MAX_TXN_OFFSET_64);
                final long partSize = mem.getInt(TableTransactionLogFile.HEADER_SEQ_PART_SIZE_32);
                if (txnCount > 0 && partSize > 0) {
                    final long partCount = (txnCount + partSize - 1) / partSize;
                    try (MemoryCMR partMem = Vm.getCMRInstance(configuration.getBypassWalFdCache())) {
                        PARTS:
                        for (long part = partCount - 1; part >= 0; part--) {
                            tablePath.trimTo(tablePathLen).concat(SEQ_DIR).concat(TXNLOG_PARTS_DIR).slash().put(part);
                            // The WAL purge job deletes the parts below the one of the view's applied seqTxn, so the
                            // transactions of a missing part and the ones below are applied, and the state file holds
                            // their state and base table id. The scan reads it below, after the loop. A part that the
                            // job deletes during a promote's reload cannot be opened, and gives the same.
                            if (!configuration.getFilesFacade().exists(tablePath.$())) {
                                break;
                            }
                            try {
                                partMem.smallFile(configuration.getFilesFacade(), tablePath.$(), MemoryTag.MMAP_TX_LOG);
                            } catch (CairoException e) {
                                break;
                            }
                            final long partTxnCount = Math.min(partSize, txnCount - part * partSize);
                            for (long txn = partTxnCount - 1; txn >= 0; txn--) {
                                final long offset = txn * TableTransactionLogV2.RECORD_SIZE;
                                if (scan.process(
                                        partMem,
                                        offset,
                                        part * partSize + txn + 1,
                                        tablePath,
                                        tablePathLen,
                                        walEventReader,
                                        blockFileReader,
                                        matViewStateReader,
                                        tableToken
                                )) {
                                    break PARTS;
                                }
                            }
                        }
                    }
                }
            } else {
                throw new UnsupportedOperationException("Unsupported transaction log version: " + formatVersion);
            }
            if (!scan.isStateLoaded) {
                // No transaction with a WAL event gave the state: the scan reached a missing part or the first
                // transaction, past transactions without view state and structural ones. The state file holds the state
                // of the applied transactions, the ones the scan did not read, and the scanned ones carry none.
                scan.isStateLoaded = readMatViewStateFile(tablePath, tablePathLen, blockFileReader, matViewStateReader, tableToken);
            }
        } finally {
            // The scan reads a segment's transactions from the newest down, and the reader keeps the segment's files
            // mapped meanwhile, so it opens each segment once.
            walEventReader.close();
        }
        if (scan.isStateLoaded && scan.isBaseTableIdFound) {
            matViewStateReader.setBaseTableId(scan.baseTableId);
        }
        return scan.isStateLoaded;
    }

    /**
     * Recovers the in-band {@code maxBaseSeqTxn} of a live view's last <em>committed</em>
     * {@code LIVE_VIEW_DATA} block by scanning its own sequencer transaction log
     * backward and reading the first (latest) such block's WAL-e event. The log records
     * commits, not applies, so a caller that also derives coordinates from the LV
     * <em>table</em> - a row count, a materialization frontier - must first establish
     * that nothing committed is still unapplied, or those coordinates and this one
     * describe different states. This is the
     * "forward-scan recovery from the LV WAL" that closes the durable-floor gap left
     * when a crash lands between the inline apply and the trailing {@code _lv.s}
     * persist: the block's {@code maxBaseSeqTxn} is the base seqTxn the LV table
     * committed, which the stale {@code _lv.s} may not record. It equals what the
     * view materialised only once that block has applied, which this scan does not
     * check - {@code LiveViewRefreshJob.reconcileAppliedFloorAfterRestart} compares
     * the LV table's applied seqTxn against its sequencer's committed one and defers
     * rather than clamp when they differ. Committed is the right answer for a caller
     * that only needs a resume floor, because the block's derived rows are already
     * durable in the view's own WAL: {@code CairoEngine.buildViewGraphs} rebuilds a
     * torn {@code _lv.s} from it, and clamping lower there would re-derive the range
     * the pending block also carries.
     * <p>
     * The caller owns {@code txnLogMemory} and {@code walEventReader}. Returns the
     * {@code maxBaseSeqTxn} of the latest {@code LIVE_VIEW_DATA} block, or {@code -1}
     * when there is none or the backing WAL-e cannot be read (a missing/purged event
     * yields {@code -1} so the caller safely no-ops rather than clamps to a guess).
     */
    public static long readLiveViewMaxBaseSeqTxn(
            Path tablePath,
            CairoConfiguration configuration,
            MemoryCMR txnLogMemory,
            WalEventReader walEventReader
    ) {
        final int tablePathLen = tablePath.size();
        try {
            return liveViewMaxBaseSeqTxn0(tablePath, tablePathLen, configuration, txnLogMemory, walEventReader);
        } catch (Exception e) {
            // Honour the -1 contract on every path, not just the per-record one. Three
            // sites throw: the _txnlog open (a concurrent DROP loses the file between the
            // caller's isDropped() check and here), a V2 part open (the part was purged),
            // and the unsupported-format-version guard. Each means the same thing the
            // contract already names - the log cannot be read - and each caller handles
            // -1 far better than a throw: the restart reconcile no-ops instead of burning
            // retry budget, and buildViewGraphs surfaces a droppable state_unreadable stub.
            // Exception, not Throwable: an OOM or a linkage failure here is not an
            // unreadable log, and folding it into a safe-abort return would hide it.
            LiveViewEvent.MAX_BASE_SEQTXN_UNREADABLE.error(LOG).$("could not read live view max base seqTxn, reporting no floor [path=")
                    .$(tablePath)
                    .$(", error=").$(e).I$();
            return -1;
        }
    }

    /**
     * Creates the {@link #REBASE_NEW_FILE_NAME} marker in the table dir. Idempotent.
     *
     * @param tableDirPath path positioned at the table directory; restored on return.
     */
    public static void writeRebaseNewMarker(FilesFacade ff, Path tableDirPath) {
        final int len = tableDirPath.size();
        try {
            if (!ff.exists(tableDirPath.concat(REBASE_NEW_FILE_NAME).$()) && !ff.touch(tableDirPath.$())) {
                throw CairoException.critical(ff.errno()).put("could not create rebase-new marker [path=").put(tableDirPath).put(']');
            }
        } finally {
            tableDirPath.trimTo(len);
        }
    }

    /**
     * Creates the {@link #REBASE_SOURCE_FILE_NAME} marker in the table dir. Idempotent.
     *
     * @param tableDirPath path positioned at the table directory; restored on return.
     */
    public static void writeRebaseSourceMarker(FilesFacade ff, Path tableDirPath) {
        final int len = tableDirPath.size();
        try {
            if (!ff.exists(tableDirPath.concat(REBASE_SOURCE_FILE_NAME).$()) && !ff.touch(tableDirPath.$())) {
                throw CairoException.critical(ff.errno()).put("could not create rebase-source marker [path=").put(tableDirPath).put(']');
            }
        } finally {
            tableDirPath.trimTo(len);
        }
    }

    public static void writeSequencerMetadataOptionalSections(
            MemoryMARW metaMem,
            int columnCount,
            long checkSum,
            RecordMetadata metadata,
            IntList readColumnOrder
    ) {
        metaMem.putLong(checkSum);
        if (readColumnOrder != null && readColumnOrder.size() > 0) {
            metaMem.putInt(readColumnOrder.size());
            for (int i = 0, n = readColumnOrder.size(); i < n; i++) {
                metaMem.putInt(readColumnOrder.getQuick(i));
            }
        } else {
            metaMem.putInt(columnCount);
            for (int i = 0; i < columnCount; i++) {
                metaMem.putInt(i);
            }
        }

        metaMem.putLong(checkSum * 31 + SEQ_META_INDEX_TYPE_CHECKSUM_SALT);
        metaMem.putInt(columnCount);
        for (int i = 0; i < columnCount; i++) {
            metaMem.putByte(metadata.getColumnMetadata(i).getIndexType());
        }

        metaMem.putLong(checkSum * 31 + SEQ_META_COVERING_COLUMN_CHECKSUM_SALT);
        int coveringColumnCount = 0;
        for (int i = 0; i < columnCount; i++) {
            IntList indices = metadata.getColumnMetadata(i).getCoveringColumnIndices();
            if (indices != null && indices.size() > 0) {
                coveringColumnCount++;
            }
        }
        metaMem.putInt(coveringColumnCount);
        for (int i = 0; i < columnCount; i++) {
            IntList indices = metadata.getColumnMetadata(i).getCoveringColumnIndices();
            if (indices != null && indices.size() > 0) {
                metaMem.putInt(i);
                metaMem.putInt(indices.size());
                for (int j = 0, n = indices.size(); j < n; j++) {
                    metaMem.putInt(indices.getQuick(j));
                }
            }
        }
    }

    // Whether a top-level file is copied into a rebase clone: every file except the source's work and rebase
    // files, its save point files (the clone resets _txn and _meta and needs its own generation-zero save point),
    // and extension definition files (populated by TableDefinitionExtension.rebaseDefinitionFiles after txn_seq/ exists).
    private static boolean isRebaseClonedRootFile(CharSequence name, ReadOnlyObjList<String> definitionFileNames) {
        if (Chars.equals(name, TableUtils.TODO_FILE_NAME)
                || Chars.equals(name, CONVERT_FILE_NAME)
                || Chars.equals(name, REBASE_NEW_FILE_NAME)
                || Chars.equals(name, REBASE_SOURCE_FILE_NAME)
                || Chars.equals(name, WalSkips.FILE_NAME)
                || Chars.equals(name, TableUtils.TXN_SCOREBOARD_FILE_NAME)
                || Chars.startsWith(name, DurableEpochManifest.FILE_NAME)) {
            return false;
        }
        for (int i = 0, n = definitionFileNames.size(); i < n; i++) {
            if (Chars.equals(name, definitionFileNames.getQuick(i))) {
                return false;
            }
        }
        return !Chars.endsWith(name, WAL_PENDING_FS_MARKER);
    }

    // Whether a top-level directory entry should be EXCLUDED from a rebase clone (sequencer + WAL dirs).
    private static boolean isRebaseExcludedDir(CharSequence name) {
        return Chars.equals(name, SEQ_DIR)
                || Chars.equals(name, SEQ_DIR_DEPRECATED)
                || Chars.startsWith(name, WAL_NAME_BASE);
    }

    // Returns the base table id of the MAT_VIEW_INVALIDATE event of the transaction log record at the offset, or
    // Integer.MIN_VALUE when the record is of another type or its event cannot be opened.
    private static int readInvalidationBaseTableId(
            MemoryCMR mem,
            long offset,
            Path tablePath,
            int tablePathLen,
            WalEventReader walEventReader
    ) {
        final int walId = mem.getInt(offset + TableTransactionLogFile.TX_LOG_WAL_ID_OFFSET);
        if (walId > 0) {
            final int segmentId = mem.getInt(offset + TableTransactionLogFile.TX_LOG_SEGMENT_OFFSET);
            final int segmentTxn = mem.getInt(offset + TableTransactionLogFile.TX_LOG_SEGMENT_TXN_OFFSET);
            tablePath.trimTo(tablePathLen).concat(WAL_NAME_BASE).put(walId).slash().put(segmentId);
            try {
                // the reader keeps the segment's files mapped for its older transactions, see readMatViewState()
                final WalEventCursor walEventCursor = walEventReader.of(tablePath, walId, segmentId, segmentTxn);
                if (walEventCursor.getType() == MAT_VIEW_INVALIDATE) {
                    return walEventCursor.getMatViewInvalidationInfo().getBaseTableId();
                }
            } catch (Throwable th) {
                // the WAL-e files may be gone; an older event gives the id, or the state file does
                LOG.info().$("could not read materialized view WAL event, skipping it for the base table id [path=").$(tablePath)
                        .$(", ex=").$(th)
                        .I$();
            }
        }
        return Integer.MIN_VALUE;
    }

    private static boolean processTransaction(
            MemoryCMR mem,
            long offset,
            Path tablePath,
            int tablePathLen,
            WalEventReader walEventReader,
            BlockFileReader blockFileReader,
            MatViewStateReader matViewStateReader,
            TableToken tableToken,
            MatViewStateScan scan,
            boolean isUnapplied
    ) {
        final int walId = mem.getInt(offset + TableTransactionLogFile.TX_LOG_WAL_ID_OFFSET);
        final int segmentId = mem.getInt(offset + TableTransactionLogFile.TX_LOG_SEGMENT_OFFSET);
        final int segmentTxn = mem.getInt(offset + TableTransactionLogFile.TX_LOG_SEGMENT_TXN_OFFSET);
        // Only process valid WAL IDs
        if (walId > 0) {
            tablePath.trimTo(tablePathLen).concat(WAL_NAME_BASE).put(walId).slash().put(segmentId);
            // Since we are scanning the transaction log of a materialized view table,
            // we assume the last transaction is the one we are looking for (for the most cases).
            boolean refreshStateLoaded = false;
            int eventBaseTableId = Integer.MIN_VALUE;
            boolean isUnappliedWithoutState = false;
            try {
                // the reader keeps the segment's files mapped for its older transactions, see readMatViewState()
                final WalEventCursor walEventCursor = walEventReader.of(tablePath, walId, segmentId, segmentTxn);
                if (walEventCursor.getType() == MAT_VIEW_DATA) {
                    matViewStateReader.of(walEventCursor.getMatViewDataInfo());
                    refreshStateLoaded = true;
                } else if (walEventCursor.getType() == MAT_VIEW_INVALIDATE) {
                    matViewStateReader.of(walEventCursor.getMatViewInvalidationInfo());
                    eventBaseTableId = matViewStateReader.getBaseTableId();
                    refreshStateLoaded = true;
                } else {
                    // a plain user backfill (DATA) or another type that carries no mat-view state
                    isUnappliedWithoutState = isUnapplied;
                }
            } catch (Throwable th) {
                // walEventReader may not be able to find/open the WAL-e files; fall back to file.
            }
            if (isUnappliedWithoutState) {
                // The state file does not hold the view state events below this transaction until the view's WAL
                // applies them, so the state comes from an older transaction.
                return false;
            }
            if (refreshStateLoaded) {
                // Consult the _mv.s state file. It is the authoritative source for the frozen-zone
                // runtime fields (backfill frontier / boundary floor), which no WAL event carries.
                try (BlockFileReader blockReader = blockFileReader) {
                    tablePath.trimTo(tablePathLen).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME);
                    blockReader.of(tablePath.$());
                    // Keep the refresh state from the WAL event; overlay only the frozen-zone fields and the
                    // base table id.
                    matViewStateReader.ofFrozenZoneOverlay(blockReader);
                } catch (Throwable ignored) {
                    // _mv.s may not exist yet (never refreshed/backfilled). Keep the refresh state of the WAL
                    // event with default frozen-zone fields and no base table id.
                    matViewStateReader.setBaseTableId(MatViewState.BASE_TABLE_ID_UNKNOWN);
                }
                // Only a view state event that loaded the state sets eventBaseTableId.
                if (isUnapplied && eventBaseTableId != Integer.MIN_VALUE) {
                    // A view state event that the view's WAL has not applied yet is newer than the state file.
                    scan.onBaseTableIdFound(eventBaseTableId);
                }
                return true;
            }
            // No usable WAL event: an applied transaction without view state, or an event that cannot be opened.
            return readMatViewStateFile(tablePath, tablePathLen, blockFileReader, matViewStateReader, tableToken);
        }
        // A structural transaction carries no WAL event and no view state.
        return false;
    }

    // Loads the complete state, frozen-zone fields included, from the _mv.s state file, and returns whether it could
    // read the file.
    private static boolean readMatViewStateFile(
            Path tablePath,
            int tablePathLen,
            BlockFileReader blockFileReader,
            MatViewStateReader matViewStateReader,
            TableToken tableToken
    ) {
        try (BlockFileReader blockReader = blockFileReader) {
            tablePath.trimTo(tablePathLen).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME);
            blockReader.of(tablePath.$());
            matViewStateReader.of(blockReader, tableToken);
            return true;
        } catch (Throwable ignored) {
            // _mv.s may not exist yet (never refreshed/backfilled)
            matViewStateReader.setBaseTableId(MatViewState.BASE_TABLE_ID_UNKNOWN);
            return false;
        }
    }

    /**
     * Runs {@link #readLiveViewMaxBaseSeqTxn}'s backward scan. Split out so the caller
     * can convert every failure into that method's documented {@code -1}; this one is
     * free to let the sequencer-log reads throw.
     */
    private static long liveViewMaxBaseSeqTxn0(
            Path tablePath,
            int tablePathLen,
            CairoConfiguration configuration,
            MemoryCMR txnLogMemory,
            WalEventReader walEventReader
    ) {
        txnLogMemory.smallFile(configuration.getFilesFacade(), tablePath.concat(SEQ_DIR).concat(TXNLOG_FILE_NAME).$(), MemoryTag.MMAP_TX_LOG);
        if (txnLogMemory.size() < TableTransactionLogFile.HEADER_SIZE) {
            return -1;
        }
        final int formatVersion = txnLogMemory.getInt(TableTransactionLogFile.TX_LOG_STRUCTURE_VERSION_OFFSET);
        if (formatVersion == WAL_SEQUENCER_FORMAT_VERSION_V1) {
            final long txnCount = txnLogMemory.getLong(TableTransactionLogFile.MAX_TXN_OFFSET_64);
            if (txnCount > 0 && txnLogMemory.size() >= TableTransactionLogFile.HEADER_SIZE + txnCount * TableTransactionLogV1.RECORD_SIZE) {
                for (long txn = txnCount - 1; txn >= 0; txn--) {
                    final long offset = TableTransactionLogFile.HEADER_SIZE + txn * TableTransactionLogV1.RECORD_SIZE;
                    final long result = liveViewMaxBaseSeqTxnFromRecord(txnLogMemory, offset, tablePath, tablePathLen, walEventReader);
                    if (result != LV_SCAN_CONTINUE) {
                        return result;
                    }
                }
            }
        } else if (formatVersion == WAL_SEQUENCER_FORMAT_VERSION_V2) {
            final long txnCount = txnLogMemory.getLong(TableTransactionLogFile.MAX_TXN_OFFSET_64);
            final long partSize = txnLogMemory.getInt(TableTransactionLogFile.HEADER_SEQ_PART_SIZE_32);
            if (txnCount > 0 && partSize > 0) {
                final long partCount = (txnCount + partSize - 1) / partSize;
                try (MemoryCMR partMem = Vm.getCMRInstance(configuration.getBypassWalFdCache())) {
                    for (long part = partCount - 1; part >= 0; part--) {
                        tablePath.trimTo(tablePathLen).concat(SEQ_DIR).concat(TXNLOG_PARTS_DIR).slash().put(part);
                        partMem.smallFile(configuration.getFilesFacade(), tablePath.$(), MemoryTag.MMAP_TX_LOG);
                        final long partTxnCount = Math.min(partSize, txnCount - part * partSize);
                        // Mirror the V1 size guard: never read a record past the mapped
                        // part file. A truncated or corrupt part means the log cannot be
                        // trusted, so bail with "no info" rather than reading out of bounds.
                        if (partMem.size() < partTxnCount * TableTransactionLogV2.RECORD_SIZE) {
                            return -1;
                        }
                        for (long txn = partTxnCount - 1; txn >= 0; txn--) {
                            final long offset = txn * TableTransactionLogV2.RECORD_SIZE;
                            final long result = liveViewMaxBaseSeqTxnFromRecord(partMem, offset, tablePath, tablePathLen, walEventReader);
                            if (result != LV_SCAN_CONTINUE) {
                                return result;
                            }
                        }
                    }
                }
            }
        } else {
            throw new UnsupportedOperationException("Unsupported transaction log version: " + formatVersion);
        }
        return -1;
    }

    /**
     * Inspects one sequencer-log record for {@link #readLiveViewMaxBaseSeqTxn}. Returns
     * the block's {@code maxBaseSeqTxn} when the record is a {@code LIVE_VIEW_DATA}
     * block (the caller's backward scan stops at the first, i.e. latest, one),
     * {@link #LV_SCAN_CONTINUE} for a structural / non-WAL record so the scan keeps
     * looking, or {@code -1} to abort the reconciliation safely (an unreadable WAL-e
     * or an unexpected block type: the caller then no-ops rather than clamp to a value
     * older than the true applied point, which would itself re-emit rows).
     */
    private static long liveViewMaxBaseSeqTxnFromRecord(
            MemoryCMR mem,
            long offset,
            Path tablePath,
            int tablePathLen,
            WalEventReader walEventReader
    ) {
        final int walId = mem.getInt(offset + TableTransactionLogFile.TX_LOG_WAL_ID_OFFSET);
        final int segmentId = mem.getInt(offset + TableTransactionLogFile.TX_LOG_SEGMENT_OFFSET);
        final int segmentTxn = mem.getInt(offset + TableTransactionLogFile.TX_LOG_SEGMENT_TXN_OFFSET);
        // Structural / non-WAL records (walId <= 0) carry no data event; skip them and
        // keep scanning back to the latest LIVE_VIEW_DATA block below.
        if (walId <= 0) {
            return LV_SCAN_CONTINUE;
        }
        tablePath.trimTo(tablePathLen).concat(WAL_NAME_BASE).put(walId).slash().put(segmentId);
        try {
            final WalEventCursor walEventCursor = walEventReader.of(tablePath, segmentTxn);
            if (walEventCursor.getType() == LIVE_VIEW_DATA) {
                return walEventCursor.getLiveViewDataInfo().getMaxBaseSeqTxnInBlock();
            }
            // First data record scanning back is not a LIVE_VIEW_DATA block: an older
            // block would under-clamp, so abort safely.
            return -1;
        } catch (Exception e) {
            // WAL-e missing / purged / unreadable: cannot recover the in-band value.
            // Exception rather than Throwable - an OOM or a linkage failure here is
            // not a missing WAL-e file, and swallowing it into a safe-abort return
            // would hide it from the caller.
            return -1;
        }
    }

    // Collects the state and the base table id of a materialized view while readMatViewState() scans the view's
    // transaction log from the newest record down.
    private static final class MatViewStateScan {
        private final long appliedSeqTxn;
        private int baseTableId = MatViewState.BASE_TABLE_ID_UNKNOWN;
        private boolean isBaseTableIdFound;
        private boolean isStateLoaded;

        private MatViewStateScan(long appliedSeqTxn) {
            this.appliedSeqTxn = appliedSeqTxn;
        }

        private void onBaseTableIdFound(int baseTableId) {
            this.baseTableId = baseTableId;
            isBaseTableIdFound = true;
        }

        // Processes the transaction log record of the seqTxn at the offset, and returns true once the scan is done:
        // the state is loaded, and either an unapplied view state event gave the base table id, or the scan reached
        // the applied transactions, whose id the state file holds.
        private boolean process(
                MemoryCMR mem,
                long offset,
                long seqTxn,
                Path tablePath,
                int tablePathLen,
                WalEventReader walEventReader,
                BlockFileReader blockFileReader,
                MatViewStateReader matViewStateReader,
                TableToken tableToken
        ) {
            final boolean isUnapplied = seqTxn > appliedSeqTxn;
            if (!isStateLoaded) {
                isStateLoaded = processTransaction(
                        mem,
                        offset,
                        tablePath,
                        tablePathLen,
                        walEventReader,
                        blockFileReader,
                        matViewStateReader,
                        tableToken,
                        this,
                        isUnapplied
                );
            } else {
                // once the state is loaded, the scan goes on only while the records are unapplied
                assert isUnapplied;
                final int eventBaseTableId = readInvalidationBaseTableId(mem, offset, tablePath, tablePathLen, walEventReader);
                if (eventBaseTableId != Integer.MIN_VALUE) {
                    onBaseTableIdFound(eventBaseTableId);
                }
            }
            return isStateLoaded && (isBaseTableIdFound || seqTxn - 1 <= appliedSeqTxn);
        }
    }
}
