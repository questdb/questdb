/******************************************************************************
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
 ******************************************************************************/
package io.questdb.cairo;

import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCMR;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongHashSet;
import io.questdb.std.MemoryTag;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.QuietCloseable;
import io.questdb.std.ReadOnlyObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

/**
 * One save point generation of one table, in one file: a {@link #FILE_SIZE}-byte header, then byte copies
 * (sections) of the live {@code _txn}, {@code _cv} and {@code _meta}, in that order, optionally followed (in
 * {@link #FORMAT_VERSION_V4}) by a checksummed extension section carrying adaptive-tracked definition files
 * (each recorded as present bytes or absent). The header binds the sections to one table and cut and carries
 * the size and checksum of each, so every reader rejects a file whose sections did not all land. A table has
 * two generations, {@code 0} and {@code 1}. The table stands on one of them, the current save point: the
 * generation recovery selected, or the one its writer last published, which the table's {@code SeqTxnTracker}
 * records with the save point's pin; without a pin it is the valid generation with the higher
 * (seqTxn, txn, formatVersion). A new save point is always written into the other generation. The header is
 * written last, once the sections and the file's name are durable, so its fsync publishes the generation.
 */
public final class DurableEpochManifest {
    public static final String FILE_NAME = "_epoch.manifest";
    // The header; the sections follow it.
    public static final int FILE_SIZE = 120;
    public static final int FORMAT_VERSION_V3 = 3;
    public static final int FORMAT_VERSION_V4 = 4;
    private static final int BODY_SIZE = 104;
    private static final int EXT_MIN_SIZE = Integer.BYTES + 2 * Long.BYTES;
    private static final int EXT_TRAILER_SIZE = 2 * Long.BYTES;
    private static final int HEADER_ABSENT = 0;
    private static final int HEADER_DAMAGED = 2;
    private static final int HEADER_UNPUBLISHED = 1;
    private static final int HEADER_VALID = 3;
    private static final Log LOG = LogFactory.getLog(DurableEpochManifest.class);
    private static final int MAX_EXT_NAME_LEN = 255;
    private static final int OFFSET_CV_SIZE = 64;
    private static final int OFFSET_EXT_SIZE = 20;
    private static final int OFFSET_FORMAT_VERSION = 8;
    private static final int OFFSET_META_SIZE = 80;
    private static final int OFFSET_SEQ_TXN = 24;
    private static final int OFFSET_TXN = 32;
    private static final int OFFSET_TXN_SIZE = 48;

    private DurableEpochManifest() {
    }

    // Whether a save point file of either generation exists, published or not. Leaves the path at the table root.
    public static boolean exists(FilesFacade ff, Path tablePath, int rootLen) {
        final boolean exists = ff.exists(tablePath.trimTo(rootLen).concat(FILE_NAME).put(".0").$())
                || ff.exists(tablePath.trimTo(rootLen).concat(FILE_NAME).put(".1").$());
        tablePath.trimTo(rootLen);
        return exists;
    }

    /**
     * Whether at least one adaptive-tracked definition file named by {@code extension} currently exists
     * in {@code tablePath}. Leaves {@code tablePath} at {@code rootLen}.
     */
    public static boolean hasAdaptiveSnapshotFiles(
            FilesFacade ff,
            Path tablePath,
            int rootLen,
            @Nullable TableDefinitionExtension extension
    ) {
        if (extension == null) {
            return false;
        }
        final ReadOnlyObjList<String> extFiles = extension.getAdaptiveSnapshotFileNames();
        final int count = extFiles.size();
        if (count == 0) {
            return false;
        }
        try {
            for (int i = 0; i < count; i++) {
                if (ff.exists(tablePath.trimTo(rootLen).concat(extFiles.getQuick(i)).$())) {
                    return true;
                }
            }
            return false;
        } finally {
            tablePath.trimTo(rootLen);
        }
    }

    /**
     * Whether at least one header-valid save point generation exists on disk and every valid generation carries
     * at least the format version that {@code extension} requires for {@code tablePath}
     * ({@link #FORMAT_VERSION_V4} when an adaptive-tracked definition file exists in {@code tablePath},
     * {@link #FORMAT_VERSION_V3} otherwise). Leaves the path at {@code rootLen}.
     */
    public static boolean hasCurrentFormatCandidate(
            FilesFacade ff,
            Path tablePath,
            int rootLen,
            int tableId,
            @Nullable TableDefinitionExtension extension
    ) {
        final int requiredVersion = requiredFormatVersion(ff, tablePath, rootLen, extension);
        final Candidate[] candidates = loadCandidates(ff, tablePath, rootLen, tableId);
        if (candidates.length == 0) {
            return false;
        }
        for (int i = 0; i < candidates.length; i++) {
            if (candidates[i].formatVersion < requiredVersion) {
                return false;
            }
        }
        return true;
    }

    /**
     * The generations whose header is valid, the current one (the higher seqTxn, then txn, then formatVersion)
     * first. Reads only the headers; {@link #validateSections} checks the rest. A {@code tableId} of {@code -1}
     * accepts any table.
     */
    public static Candidate[] loadCandidates(FilesFacade ff, Path tablePath, int rootLen, int tableId) {
        final long scratch = Unsafe.malloc(FILE_SIZE, MemoryTag.NATIVE_DEFAULT);
        try {
            Candidate current = null;
            Candidate other = null;
            for (int generation = 0; generation < 2; generation++) {
                tablePath.trimTo(rootLen).concat(FILE_NAME).put('.').put(generation);
                if (readHeader(ff, tablePath, tableId, generation, scratch) == HEADER_VALID) {
                    final Candidate candidate = new Candidate(
                            Unsafe.getUnsafe().getLong(scratch + OFFSET_SEQ_TXN),
                            Unsafe.getUnsafe().getLong(scratch + OFFSET_TXN),
                            generation,
                            Unsafe.getUnsafe().getInt(scratch + OFFSET_FORMAT_VERSION)
                    );
                    if (current == null) {
                        current = candidate;
                    } else if (candidate.epochSeqTxn > current.epochSeqTxn
                            || (candidate.epochSeqTxn == current.epochSeqTxn
                            && (candidate.epochTxn > current.epochTxn
                            || (candidate.epochTxn == current.epochTxn && candidate.formatVersion > current.formatVersion)))) {
                        other = current;
                        current = candidate;
                    } else {
                        other = candidate;
                    }
                }
            }
            if (current == null) {
                return new Candidate[0];
            }
            return other == null ? new Candidate[]{current} : new Candidate[]{current, other};
        } finally {
            Unsafe.free(scratch, FILE_SIZE, MemoryTag.NATIVE_DEFAULT);
            tablePath.trimTo(rootLen);
        }
    }

    /**
     * The lowest seqTxn a valid generation of the table names, {@link Long#MAX_VALUE} when there is none, or
     * {@code 0} when a header cannot be read. For threads other than the table's writer.
     *
     * @param scratch native memory of at least {@link #FILE_SIZE} bytes, owned by the caller
     */
    public static long readLowestSeqTxn(FilesFacade ff, Path tablePath, int rootLen, int tableId, long scratch) {
        long lowest = Long.MAX_VALUE;
        try {
            for (int generation = 0; generation < 2; generation++) {
                tablePath.trimTo(rootLen).concat(FILE_NAME).put('.').put(generation);
                if (readHeader(ff, tablePath, tableId, generation, scratch) == HEADER_VALID) {
                    lowest = Math.min(lowest, Unsafe.getUnsafe().getLong(scratch + OFFSET_SEQ_TXN));
                }
            }
        } catch (CairoException e) {
            return 0;
        } finally {
            tablePath.trimTo(rootLen);
        }
        return lowest;
    }

    /**
     * Removes each generation file whose header was never written (no magic, an older format, shorter than a
     * header): a write a crash interrupted, never published. Syncs the directory once after a removal. A
     * generation with magic but an invalid header is damaged and stays.
     *
     * @return whether a file was removed
     */
    public static boolean removeUnpublished(CairoConfiguration configuration, Path tablePath, int rootLen, int tableId) {
        final FilesFacade ff = configuration.getFilesFacade();
        final long scratch = Unsafe.malloc(FILE_SIZE, MemoryTag.NATIVE_DEFAULT);
        boolean removed = false;
        try {
            for (int generation = 0; generation < 2; generation++) {
                tablePath.trimTo(rootLen).concat(FILE_NAME).put('.').put(generation);
                if (readHeader(ff, tablePath, tableId, generation, scratch) == HEADER_UNPUBLISHED) {
                    if (!ff.removeQuiet(tablePath.$())) {
                        throw CairoException.critical(ff.errno()).put("could not remove unpublished adaptive save point [path=").put(tablePath).put(']');
                    }
                    LOG.info().$("removed unpublished adaptive save point [path=").$(tablePath).I$();
                    removed = true;
                }
            }
        } finally {
            Unsafe.free(scratch, FILE_SIZE, MemoryTag.NATIVE_DEFAULT);
            tablePath.trimTo(rootLen);
        }
        if (removed) {
            fsyncDirectory(configuration, tablePath, rootLen);
        }
        return removed;
    }

    public static void publishInitial(
            CairoConfiguration configuration,
            TableToken tableToken,
            int timestampType,
            int partitionBy
    ) {
        publishBaseline(configuration, tableToken, null, timestampType, partitionBy, TableDefinitionExtension.NONE);
    }

    public static void publishInitial(
            CairoConfiguration configuration,
            TableToken tableToken,
            int timestampType,
            int partitionBy,
            @Nullable TableDefinitionExtension extension
    ) {
        publishBaseline(configuration, tableToken, null, timestampType, partitionBy, extension);
    }

    /**
     * {@link #publishInitial} for a table that is not at its final path yet: publishes the generation-zero
     * baseline into {@code tableDirPath}, the staging clone of an {@code ALTER TABLE ... REBASE WAL}. The clone is
     * a new table (its {@code _txn} and {@code _meta} are reset), so it needs its own save point. Publishing before
     * the rename makes the table carry a valid save point from the moment it is visible: a start that finds an
     * adaptive table with no valid generation fails rather than trust its live files.
     *
     * @return the txn the baseline names, for the caller to pin
     */
    public static long publishInitialAt(
            CairoConfiguration configuration,
            TableToken tableToken,
            Path tableDirPath,
            int timestampType,
            int partitionBy
    ) {
        return publishBaseline(configuration, tableToken, tableDirPath, timestampType, partitionBy, TableDefinitionExtension.NONE);
    }

    public static long publishInitialAt(
            CairoConfiguration configuration,
            TableToken tableToken,
            Path tableDirPath,
            int timestampType,
            int partitionBy,
            @Nullable TableDefinitionExtension extension
    ) {
        return publishBaseline(configuration, tableToken, tableDirPath, timestampType, partitionBy, extension);
    }

    /**
     * Format version required for {@code tablePath}: {@link #FORMAT_VERSION_V4} when at least one
     * adaptive-tracked definition file named by {@code extension} exists in {@code tablePath}, and
     * {@link #FORMAT_VERSION_V3} otherwise so tables without such files remain byte-exact v3 and
     * rollback-compatible with v3 releases. Leaves {@code tablePath} at {@code rootLen}.
     */
    public static int requiredFormatVersion(
            FilesFacade ff,
            Path tablePath,
            int rootLen,
            @Nullable TableDefinitionExtension extension
    ) {
        return hasAdaptiveSnapshotFiles(ff, tablePath, rootLen, extension)
                ? FORMAT_VERSION_V4
                : FORMAT_VERSION_V3;
    }

    private static long publishBaseline(
            CairoConfiguration configuration,
            TableToken tableToken,
            @Nullable Path tableDirPath,
            int timestampType,
            int partitionBy,
            @Nullable TableDefinitionExtension extension
    ) {
        final FilesFacade ff = configuration.getFilesFacade();
        final TableDefinitionExtension ext = extension != null ? extension : TableDefinitionExtension.NONE;
        try (Path tablePath = new Path()) {
            // A staging clone publishes into its own (not yet renamed) dir; everything else into the live one.
            if (tableDirPath != null) {
                tablePath.of(tableDirPath);
            } else {
                tablePath.of(configuration.getDbRoot()).concat(tableToken);
            }
            final int rootLen = tablePath.size();
            fsyncFile(configuration, tablePath, rootLen, TableUtils.META_FILE_NAME);
            fsyncFile(configuration, tablePath, rootLen, TableUtils.COLUMN_VERSION_FILE_NAME);
            fsyncFile(configuration, tablePath, rootLen, TableUtils.TXN_FILE_NAME);

            long seqTxn;
            long txn;
            long columnVersion;
            long metadataVersion;
            try (TxReader txReader = new TxReader(ff); ColumnVersionReader cvReader = new ColumnVersionReader()) {
                tablePath.trimTo(rootLen).concat(TableUtils.TXN_FILE_NAME);
                txReader.ofRO(tablePath.$(), timestampType, partitionBy);
                // A torn live area loads its predecessor silently; saving the file would make the tear the
                // durable cut, and the writer refuses to roll back an anchored table.
                if (!txReader.unsafeLoadAll() || txReader.unsafeIsLiveAreaTorn()) {
                    throw CairoException.critical(0).put("could not validate initial adaptive _txn baseline [table=").put(tableToken.getTableName()).put(']');
                }
                tablePath.trimTo(rootLen).concat(TableUtils.COLUMN_VERSION_FILE_NAME);
                cvReader.ofRO(ff, tablePath.$());
                if (!cvReader.readSafe() || cvReader.hasTornLiveArea() || txReader.getColumnVersion() != cvReader.getVersion()) {
                    throw CairoException.critical(0).put("could not validate initial adaptive _cv baseline [table=").put(tableToken.getTableName()).put(']');
                }
                // A populated baseline (a conversion to WAL, a REBASE clone) names partitions written lazily, maybe
                // under NOSYNC: generation zero certifies them only after they are durable. An empty table has
                // nothing to flush, and a non-partitioned one names its default partition before any directory.
                if (txReader.getRowCount() > 0) {
                    final boolean isFileByFile = !ff.isSyncfsFileSystemWide();
                    fsyncPartitions(configuration, tablePath, rootLen, txReader, timestampType, partitionBy, null, null, isFileByFile);
                    if (isFileByFile) {
                        fsyncTableRoot(configuration, tablePath, rootLen);
                    } else {
                        syncfsTable(configuration, tablePath, rootLen);
                    }
                }
                // A conversion to WAL or a REBASE clone created the table's sequencer just before, and an Enterprise
                // replica materialising the table downloaded it. Its few files are flushed one by one on every
                // platform, so a table without rows pays no filesystem-wide flush; a new table's baseline comes before
                // its sequencer, which then does not exist yet.
                if (ff.exists(tablePath.trimTo(rootLen).concat(WalUtils.SEQ_DIR).$())) {
                    fsyncSequencer(configuration, tablePath, rootLen);
                }
                tablePath.trimTo(rootLen);
                seqTxn = txReader.getSeqTxn();
                txn = txReader.getTxn();
                columnVersion = txReader.getColumnVersion();
                metadataVersion = txReader.getMetadataVersion();
            } finally {
                tablePath.trimTo(rootLen);
            }
            if (seqTxn != 0) {
                throw CairoException.critical(0).put("initial adaptive baseline is not at sequencer transaction zero [table=")
                        .put(tableToken.getTableName()).put(", seqTxn=").put(seqTxn).put(']');
            }
            ext.reconcileUncommittedDefinitionFiles(ff, tablePath, rootLen, tableToken, seqTxn, CommitMode.NOSYNC);
            final ReadOnlyObjList<String> extFiles = ext.getAdaptiveSnapshotFileNames();
            for (int i = 0, n = extFiles.size(); i < n; i++) {
                final String fileName = extFiles.getQuick(i);
                if (ff.exists(tablePath.trimTo(rootLen).concat(fileName).$())) {
                    fsyncFile(configuration, tablePath, rootLen, fileName);
                }
                tablePath.trimTo(rootLen);
            }
            // Durable, name included, before table-name/sequencer registration.
            write(configuration, tableToken, tablePath, rootLen, 0, seqTxn, txn, columnVersion, metadataVersion, ext);
            return txn;
        }
    }

    /**
     * Whether the live {@code _txn} is byte-equal to the {@code _txn} section of a generation that
     * {@link #validateSections} accepted, that is, whether the live cut is the one that generation saved. A read
     * failure of either file throws, so {@code false} is a definite difference: the caller takes it as a verdict on
     * the table's lineage.
     */
    public static boolean liveTxnEqualsSection(CairoConfiguration configuration, Path tablePath, int rootLen, int generation) {
        final FilesFacade ff = configuration.getFilesFacade();
        try (Path manifest = new Path()) {
            manifest.of(tablePath).trimTo(rootLen).concat(FILE_NAME).put('.').put(generation);
            final long manifestSize = ff.length(manifest.$());
            if (manifestSize < 0) {
                throw CairoException.critical(ff.errno()).put("could not stat adaptive save point [path=").put(manifest).put(']');
            }
            try (MemoryCMR mem = Vm.getCMRInstance(ff, manifest.$(), manifestSize, MemoryTag.MMAP_TABLE_READER)) {
                return liveFileEqualsOrFail(ff, tablePath, rootLen, TableUtils.TXN_FILE_NAME, mem.addressOf(FILE_SIZE), mem.getLong(OFFSET_TXN_SIZE));
            }
        }
    }

    /**
     * Whether the header of generation {@code generation} records these column and metadata versions. Like
     * {@link #validate}, a read failure throws, so {@code false} is a definite mismatch.
     */
    public static boolean recordsVersions(CairoConfiguration configuration, Path tablePath, int rootLen, int generation, long columnVersion, long metadataVersion) {
        final FilesFacade ff = configuration.getFilesFacade();
        try (Path manifest = new Path()) {
            manifest.of(tablePath).trimTo(rootLen).concat(FILE_NAME).put('.').put(generation);
            try (MemoryCMR mem = Vm.getCMRInstance(ff, manifest.$(), FILE_SIZE, MemoryTag.MMAP_TABLE_READER)) {
                return mem.getLong(40) == columnVersion && mem.getLong(96) == metadataVersion;
            }
        }
    }

    /**
     * Writes each section of a generation that {@link #validateSections} accepted over its live file where the
     * two differ: truncate, copy, fsync. {@code _meta} goes first and its directory entry is synced before the
     * pointers, so they are always interpreted with the metadata of the same cut. {@code _txn} goes before
     * {@code _cv}: a crash between the two leaves {@code _txn} behind {@code _cv}, which never references a
     * column version it does not have. The directory is synced again after them. Truncating first leaves each
     * live file exactly as long as its section, so the next start compares equal and restores nothing.
     *
     * @return whether any live file was written
     */
    public static boolean restoreLiveFiles(CairoConfiguration configuration, TableToken tableToken, Path tablePath, int rootLen, int generation) {
        final FilesFacade ff = configuration.getFilesFacade();
        try (Path manifest = new Path()) {
            manifest.of(tablePath).trimTo(rootLen).concat(FILE_NAME).put('.').put(generation);
            final long txnSize;
            final long cvSize;
            final long metaSize;
            final int formatVersion;
            final int extSize;
            final boolean txnDiffers;
            final boolean cvDiffers;
            final boolean metaDiffers;
            boolean extDiffers = false;
            try (MemoryCMR mem = Vm.getCMRInstance(ff, manifest.$(), ff.length(manifest.$()), MemoryTag.MMAP_TABLE_READER)) {
                formatVersion = mem.getInt(OFFSET_FORMAT_VERSION);
                extSize = mem.getInt(OFFSET_EXT_SIZE);
                txnSize = mem.getLong(OFFSET_TXN_SIZE);
                cvSize = mem.getLong(OFFSET_CV_SIZE);
                metaSize = mem.getLong(OFFSET_META_SIZE);
                txnDiffers = !liveFileEquals(ff, tablePath, rootLen, TableUtils.TXN_FILE_NAME, mem.addressOf(FILE_SIZE), txnSize);
                cvDiffers = !liveFileEquals(ff, tablePath, rootLen, TableUtils.COLUMN_VERSION_FILE_NAME, mem.addressOf(FILE_SIZE + txnSize), cvSize);
                metaDiffers = !liveFileEquals(ff, tablePath, rootLen, TableUtils.META_FILE_NAME, mem.addressOf(FILE_SIZE + txnSize + cvSize), metaSize);
                if (formatVersion == FORMAT_VERSION_V4) {
                    extDiffers = extensionSectionDiffers(ff, tablePath, rootLen, mem.addressOf(FILE_SIZE + txnSize + cvSize + metaSize), extSize);
                }
            }
            if (!txnDiffers && !cvDiffers && !metaDiffers && !extDiffers) {
                return false;
            }
            final long manifestFd = TableUtils.openRO(ff, manifest.$(), LOG);
            try {
                if (metaDiffers) {
                    restoreSection(configuration, tableToken, tablePath, rootLen, TableUtils.META_FILE_NAME, manifestFd, FILE_SIZE + txnSize + cvSize, metaSize);
                    fsyncDirectory(configuration, tablePath, rootLen);
                }
                if (txnDiffers) {
                    restoreSection(configuration, tableToken, tablePath, rootLen, TableUtils.TXN_FILE_NAME, manifestFd, FILE_SIZE, txnSize);
                }
                if (cvDiffers) {
                    restoreSection(configuration, tableToken, tablePath, rootLen, TableUtils.COLUMN_VERSION_FILE_NAME, manifestFd, FILE_SIZE + txnSize, cvSize);
                }
                if (extDiffers) {
                    final long extFileOffset = FILE_SIZE + txnSize + cvSize + metaSize;
                    try (MemoryCMR mem = Vm.getCMRInstance(ff, manifest.$(), extFileOffset + extSize, MemoryTag.MMAP_TABLE_READER)) {
                        restoreExtensionSection(configuration, tableToken, tablePath, rootLen, manifestFd, mem.addressOf(extFileOffset), extFileOffset, extSize);
                    }
                }
            } finally {
                ff.close(manifestFd);
            }
            fsyncDirectory(configuration, tablePath, rootLen);
            return true;
        } finally {
            tablePath.trimTo(rootLen);
        }
    }

    /**
     * Writes the header of generation {@code generation} over itself and, with {@code sync}, syncs it to the device;
     * without it, the caller flushes the filesystem before anything trusts the header. A failed header sync stops
     * the engine and leaves the header only in the page cache; a restart without a power loss then selects that save
     * point, while the device still holds the older one. The write matters: a failed writeback leaves the page clean,
     * and a bare sync would write nothing.
     */
    public static void rewriteHeader(FilesFacade ff, Path tablePath, int rootLen, int generation, boolean sync) {
        tablePath.trimTo(rootLen).concat(FILE_NAME).put('.').put(generation);
        final long fd = TableUtils.openRW(ff, tablePath.$(), LOG, CairoConfiguration.O_NONE);
        try {
            final long header = Unsafe.malloc(FILE_SIZE, MemoryTag.NATIVE_TABLE_WRITER);
            try {
                if (ff.read(fd, header, FILE_SIZE, 0) != FILE_SIZE || ff.write(fd, header, FILE_SIZE, 0) != FILE_SIZE) {
                    throw CairoException.critical(ff.errno()).put("could not rewrite adaptive save point header [path=").put(tablePath).put(']');
                }
                if (sync) {
                    ff.fsyncDurable(fd);
                }
            } finally {
                Unsafe.free(header, FILE_SIZE, MemoryTag.NATIVE_TABLE_WRITER);
            }
        } finally {
            ff.close(fd);
            tablePath.trimTo(rootLen);
        }
    }

    /**
     * Whether generation {@code generation} is a complete save point of this table at the given cut, and its
     * {@code _txn} section records the given column and metadata versions.
     */
    public static boolean validate(
            CairoConfiguration configuration,
            TableToken tableToken,
            Path tablePath,
            int rootLen,
            int generation,
            long seqTxn,
            long txn,
            long columnVersion,
            long metadataVersion
    ) {
        return validate0(configuration, tableToken, tablePath, rootLen, generation, seqTxn, txn, true, columnVersion, metadataVersion);
    }

    /**
     * Whether generation {@code generation} is a complete save point of this table at the given cut: its header
     * is whole and names this table, generation and cut, and every section has the size and checksum the
     * header records. Reads only the save point file.
     */
    public static boolean validateSections(
            CairoConfiguration configuration,
            TableToken tableToken,
            Path tablePath,
            int rootLen,
            int generation,
            long seqTxn,
            long txn
    ) {
        return validate0(configuration, tableToken, tablePath, rootLen, generation, seqTxn, txn, false, 0, 0);
    }

    /**
     * Saves the live {@code _txn}, {@code _cv} and {@code _meta} as generation {@code generation} and publishes it.
     * Truncates the file, writes the three sections after the header and fsyncs them, syncs the directory unless
     * the file already held a valid header (whose name a sync before that header made durable), then writes the
     * header in one call and fsyncs it to the device. That fsync is the publish point: a crash before the header
     * lands leaves a file with no header, which is never selected, and nothing that can fail without poisoning the
     * engine follows it. The caller holds the table, so the live files do not change meanwhile.
     */
    public static void write(
            CairoConfiguration configuration,
            TableToken tableToken,
            Path tablePath,
            int rootLen,
            int generation,
            long seqTxn,
            long txn,
            long columnVersion,
            long metadataVersion
    ) {
        write(configuration, tableToken, tablePath, rootLen, generation, seqTxn, txn, columnVersion, metadataVersion, TableDefinitionExtension.NONE);
    }

    public static void write(
            CairoConfiguration configuration,
            TableToken tableToken,
            Path tablePath,
            int rootLen,
            int generation,
            long seqTxn,
            long txn,
            long columnVersion,
            long metadataVersion,
            @Nullable TableDefinitionExtension extension
    ) {
        final FilesFacade ff = configuration.getFilesFacade();
        final TableDefinitionExtension ext = extension != null ? extension : TableDefinitionExtension.NONE;
        final ReadOnlyObjList<String> extFiles = ext.getAdaptiveSnapshotFileNames();
        long fd = -1;
        long header = 0;
        // The finally trims the path back to rootLen: it belongs to the caller (TableWriter passes its own),
        // which concatenates onto it next.
        try {
            header = Unsafe.calloc(FILE_SIZE, MemoryTag.NATIVE_TABLE_WRITER);
            tablePath.trimTo(rootLen).concat(FILE_NAME).put('.').put(generation);
            final boolean nameDurable = readHeader(ff, tablePath, tableToken.getTableId(), generation, header) == HEADER_VALID;
            Vect.memset(header, FILE_SIZE, 0);
            Unsafe.getUnsafe().putLong(header + OFFSET_SEQ_TXN, seqTxn);
            Unsafe.getUnsafe().putLong(header + OFFSET_TXN, txn);
            Unsafe.getUnsafe().putLong(header + 40, columnVersion);
            Unsafe.getUnsafe().putLong(header + 96, metadataVersion);
            fd = TableUtils.openRW(ff, tablePath.$(), LOG, CairoConfiguration.O_NONE);
            if (fd == -1) {
                throw CairoException.critical(ff.errno()).put("could not open adaptive epoch manifest [path=").put(tablePath).put(']');
            }
            if (!ff.truncate(fd, 0)) {
                throw CairoException.critical(ff.errno()).put("could not truncate adaptive epoch manifest [path=").put(tablePath).put(']');
            }
            long offset = FILE_SIZE;
            offset = writeSection(ff, tablePath, rootLen, TableUtils.TXN_FILE_NAME, fd, offset, header, OFFSET_TXN_SIZE);
            offset = writeSection(ff, tablePath, rootLen, TableUtils.COLUMN_VERSION_FILE_NAME, fd, offset, header, OFFSET_CV_SIZE);
            offset = writeSection(ff, tablePath, rootLen, TableUtils.META_FILE_NAME, fd, offset, header, OFFSET_META_SIZE);
            final int formatVersion;
            final int extSize;
            if (requiredFormatVersion(ff, tablePath, rootLen, ext) == FORMAT_VERSION_V4) {
                extSize = writeExtensionSection(ff, tablePath, rootLen, extFiles, fd, offset);
                formatVersion = FORMAT_VERSION_V4;
            } else {
                extSize = 0;
                formatVersion = FORMAT_VERSION_V3;
            }
            ff.fsync(fd);
            if (!nameDurable) {
                fsyncDirectory(configuration, tablePath, rootLen);
            }

            Unsafe.getUnsafe().putLong(header, TableUtils.SNAPSHOT_CHECKSUM_MAGIC);
            Unsafe.getUnsafe().putInt(header + OFFSET_FORMAT_VERSION, formatVersion);
            Unsafe.getUnsafe().putInt(header + 12, generation);
            Unsafe.getUnsafe().putInt(header + 16, tableToken.getTableId());
            Unsafe.getUnsafe().putInt(header + OFFSET_EXT_SIZE, extSize);
            Unsafe.getUnsafe().putLong(header + BODY_SIZE, TableUtils.SNAPSHOT_CHECKSUM_MAGIC);
            Unsafe.getUnsafe().putLong(header + BODY_SIZE + 8, TableUtils.calculateCvAreaChecksum(header, BODY_SIZE));
            tablePath.trimTo(rootLen).concat(FILE_NAME).put('.').put(generation);
            if (ff.write(fd, header, FILE_SIZE, 0) != FILE_SIZE) {
                throw CairoException.critical(ff.errno()).put("could not write adaptive epoch manifest header [path=").put(tablePath).put(']');
            }
            ff.fsyncDurable(fd);
        } finally {
            if (header != 0) {
                Unsafe.free(header, FILE_SIZE, MemoryTag.NATIVE_TABLE_WRITER);
            }
            if (fd != -1) {
                ff.close(fd);
            }
            tablePath.trimTo(rootLen);
        }
    }

    /**
     * Makes the table directory's entries durable, and hands the caller's path back at {@code rootLen}.
     * The trim sits in a {@code finally} outside the platform guard: Windows has no directory fsync, but its
     * caller needs the path back as much as any other.
     */
    public static void fsyncDirectory(CairoConfiguration configuration, Path tablePath, int rootLen) {
        fsyncDirectory(configuration.getFilesFacade(), tablePath, rootLen);
    }

    public static void fsyncDirectory(FilesFacade ff, Path tablePath, int rootLen) {
        try {
            if (Os.isWindows()) {
                return; // no directory fsync on Windows -- but the caller still gets its path back
            }
            tablePath.trimTo(rootLen).slash$();
            final long fd = TableUtils.openRONoCache(ff, tablePath.$(), LOG);
            if (fd == -1) {
                throw CairoException.critical(ff.errno()).put("could not open adaptive epoch directory for fsync [path=").put(tablePath).put(']');
            }
            ff.fsyncAndClose(fd);
        } finally {
            tablePath.trimTo(rootLen);
        }
    }

    public static void fsyncDirectoryFiles(CairoConfiguration configuration, Path dirPath, int dirLen, boolean readOnly) {
        final FilesFacade ff = configuration.getFilesFacade();
        final long findPtr = ff.findFirst(dirPath.trimTo(dirLen).$());
        if (findPtr <= 0) {
            throw CairoException.critical(ff.errno()).put("could not enumerate adaptive directory for fsync [path=").put(dirPath).put(']');
        }
        try {
            int findResult;
            do {
                final long namePtr = ff.findName(findPtr);
                final int type = ff.findType(findPtr);
                final boolean isLink = type == Files.DT_LNK;
                // A file system that reports no entry type (DT_UNKNOWN) is asked whether the entry is a directory,
                // which holds no data of its own to flush.
                if (Files.notDots(namePtr) && (type == Files.DT_FILE || isLink
                        || (type == Files.DT_UNKNOWN && !ff.isDirOrSoftLinkDir(dirPath.trimTo(dirLen).concat(namePtr).$())))) {
                    dirPath.trimTo(dirLen).concat(namePtr);
                    final long fd = openForFsync(configuration, dirPath, readOnly || isLink);
                    if (fd != -1) {
                        try {
                            // A link's target may be on another filesystem, out of reach of the caller's closing
                            // barrier, so it gets its own: syncfs is filesystem-wide on Linux, a durable flush of
                            // the file elsewhere.
                            if (isLink) {
                                ff.syncfs(fd);
                            } else {
                                ff.fsync(fd);
                            }
                        } finally {
                            ff.close(fd);
                        }
                    } else {
                        // A file removed after the listing, by a column purge for one, has nothing to flush. The errno
                        // alone does not prove it: one left over from an earlier call would turn a failed open into
                        // a skipped flush, so the file must also be gone.
                        final int errno = ff.errno();
                        if (!Files.isErrnoFileDoesNotExist(errno) || ff.exists(dirPath.$())) {
                            throw CairoException.critical(errno).put("could not open adaptive file for fsync [path=").put(dirPath).put(']');
                        }
                    }
                }
                findResult = ff.findNext(findPtr);
            } while (findResult > 0);
            if (findResult < 0) {
                throw CairoException.critical(ff.errno()).put("could not finish enumerating adaptive directory for fsync [path=")
                        .put(dirPath.trimTo(dirLen)).put(']');
            }
        } finally {
            ff.findClose(findPtr);
            dirPath.trimTo(dirLen);
        }
        // Per-file fsync does not persist a newly created file's directory entry.
        fsyncDirectory(configuration, dirPath, dirLen);
    }

    /**
     * Flushes the partitions a save point or a baseline names, from the table root at {@code rootLen}: those in
     * either write set, or every attached partition when the sets are null. File by file, each partition's files
     * and directory are flushed; otherwise the caller's filesystem-wide {@code syncfs} covers them. Either way a
     * partition linked to another filesystem then gets a barrier through its link, as the caller's closing barrier
     * covers only the table's own filesystem. Sealing a partition does not make its last writes durable.
     */
    public static void fsyncPartitions(
            CairoConfiguration configuration,
            Path path,
            int rootLen,
            TxReader txReader,
            int timestampType,
            int partitionBy,
            @Nullable LongHashSet txnDirty,
            @Nullable LongHashSet cvDirty,
            boolean isFileByFile
    ) {
        final FilesFacade ff = configuration.getFilesFacade();
        try {
            // Where syncfs is filesystem-wide, the walk only looks for links: a full one first asks a single
            // listing of the table directory whether any entry is, or may be, a link.
            if (!isFileByFile && (txnDirty == null || cvDirty == null) && !mayHoldSoftLink(ff, path, rootLen)) {
                return;
            }
            for (int i = 0, n = txReader.getPartitionCount(); i < n; i++) {
                final long timestamp = txReader.getPartitionTimestampByIndex(i);
                if (txnDirty != null && cvDirty != null && txnDirty.excludes(timestamp) && cvDirty.excludes(timestamp)) {
                    continue;
                }
                TableUtils.setPathForNativePartition(path.trimTo(rootLen), timestampType, partitionBy, timestamp, txReader.getPartitionNameTxn(i));
                final int partitionDirLen = path.size();
                if (isFileByFile) {
                    fsyncDirectoryFiles(configuration, path, partitionDirLen, txReader.isPartitionReadOnly(i));
                }
                if (ff.isSoftLink(path.trimTo(partitionDirLen).$())) {
                    if (isFileByFile) {
                        // The target directory's own entry, in its parent; Linux gets it from the syncfs below.
                        fsyncDirectory(configuration, path.concat(".."), path.size());
                    }
                    // Opened through the link, so the barrier lands on the target's filesystem.
                    final long fd = TableUtils.openRONoCache(ff, path.trimTo(partitionDirLen).slash$(), LOG);
                    if (fd == -1) {
                        throw CairoException.critical(ff.errno()).put("could not open linked partition for fsync [path=").put(path).put(']');
                    }
                    try {
                        ff.syncfs(fd);
                    } finally {
                        ff.close(fd);
                    }
                }
            }
        } finally {
            path.trimTo(rootLen);
        }
    }

    /**
     * Makes a WAL table's sequencer durable, from the table root at {@code rootLen}: every file of {@code txn_seq} and
     * of each directory in it ({@code _txn_parts}, the Enterprise {@code .pending}), each of those directories, then
     * {@code txn_seq} and the table directory, which hold their entries. The caller issues the device barrier. The
     * files come from the listing, so a file removed meanwhile, a purged log part for one, is skipped.
     */
    public static void fsyncSequencer(CairoConfiguration configuration, Path tablePath, int rootLen) {
        final FilesFacade ff = configuration.getFilesFacade();
        try {
            final int seqLen = tablePath.trimTo(rootLen).concat(WalUtils.SEQ_DIR).size();
            final long findPtr = ff.findFirst(tablePath.$());
            if (findPtr <= 0) {
                throw CairoException.critical(ff.errno()).put("could not enumerate sequencer directory for fsync [path=").put(tablePath).put(']');
            }
            try {
                int findResult;
                do {
                    final long namePtr = ff.findName(findPtr);
                    final int type = ff.findType(findPtr);
                    if (Files.notDots(namePtr) && (type == Files.DT_DIR || type == Files.DT_UNKNOWN)) {
                        final int subDirLen = tablePath.trimTo(seqLen).concat(namePtr).size();
                        // A file system that reports no entry type (DT_UNKNOWN) is asked whether it is a directory.
                        if (type == Files.DT_DIR || ff.isDirOrSoftLinkDir(tablePath.$())) {
                            fsyncDirectoryFiles(configuration, tablePath, subDirLen, false);
                        }
                    }
                    findResult = ff.findNext(findPtr);
                } while (findResult > 0);
                if (findResult < 0) {
                    throw CairoException.critical(ff.errno()).put("could not finish enumerating sequencer directory for fsync [path=")
                            .put(tablePath.trimTo(seqLen)).put(']');
                }
            } finally {
                ff.findClose(findPtr);
            }
            fsyncDirectoryFiles(configuration, tablePath, seqLen, false);
            fsyncDirectory(configuration, tablePath, rootLen);
        } finally {
            tablePath.trimTo(rootLen);
        }
    }

    /**
     * Flushes a table's materialized state. Where {@link FilesFacade#syncfs(long)} flushes a single file, that is
     * file by file: every file of every attached partition and the partition directory, then for a WAL table its
     * sequencer, then every file in the table root and the root itself, then one device barrier, the same write set as
     * the writer's first epoch there. The table's entry in the database root closes the flush: nothing else makes a
     * table created since the last filesystem-wide sync durable. Where syncfs is filesystem-wide, the caller's sync of
     * the database root covers all that, and this flushes only the partitions linked to another filesystem.
     *
     * <p>The per-file fsync moves each file's bytes to the drive, and the closing {@code syncfs} flushes the drive
     * cache once for all of them: F_FULLFSYNC on macOS acts as a barrier for data fsync'd on the same device before
     * it, and on Windows each file's flush is already durable.
     */
    public static void fsyncTableFiles(CairoConfiguration configuration, TableToken tableToken, int timestampType, int partitionBy) {
        final FilesFacade ff = configuration.getFilesFacade();
        final boolean isFileByFile = !ff.isSyncfsFileSystemWide();
        try (Path path = new Path(); TxReader txReader = new TxReader(ff)) {
            final int dbRootLen = path.of(configuration.getDbRoot()).size();
            final int rootLen = path.concat(tableToken).size();
            txReader.ofRO(path.concat(TableUtils.TXN_FILE_NAME).$(), timestampType, partitionBy);
            if (!txReader.unsafeLoadAll()) {
                throw CairoException.critical(0).put("could not read adaptive _txn to flush the table [table=")
                        .put(tableToken.getTableName()).put(']');
            }
            fsyncPartitions(configuration, path, rootLen, txReader, timestampType, partitionBy, null, null, isFileByFile);
            if (isFileByFile) {
                // A replica's downloaded sequencer, or one created under a mode that did not flush it.
                if (tableToken.isWal()) {
                    fsyncSequencer(configuration, path, rootLen);
                }
                fsyncTableRoot(configuration, path, rootLen);
                fsyncDirectory(configuration, path, dbRootLen);
            }
        }
    }

    /**
     * Flushes every file in the table root and the root itself, then issues one device barrier through {@code _txn}:
     * the closing step of a file-by-file table flush.
     */
    public static void fsyncTableRoot(CairoConfiguration configuration, Path tablePath, int rootLen) {
        fsyncDirectoryFiles(configuration, tablePath, rootLen, false);
        syncfsTable(configuration, tablePath, rootLen);
    }

    /**
     * Makes the live files of the given tables durable, for a caller that keeps them while no save point protects
     * them: a start that leaves adaptive commit mode, and an Enterprise promote, which inherits what the replica applied
     * lazily. Where {@link FilesFacade#syncfs(long)} is filesystem-wide, one sync of the database root and of every
     * volume a table links to covers every table but its linked partitions; elsewhere each table is flushed file by
     * file.
     */
    public static void fsyncTables(CairoEngine engine, ObjList<TableToken> tableTokens) {
        if (tableTokens.size() == 0) {
            return;
        }
        final CairoConfiguration configuration = engine.getConfiguration();
        final FilesFacade ff = configuration.getFilesFacade();
        if (ff.isSyncfsFileSystemWide()) {
            try (Path path = new Path()) {
                DatabaseCheckpointAgent.syncRestoredState(ff, path.of(configuration.getDbRoot()), true);
            }
        }
        for (int i = 0, n = tableTokens.size(); i < n; i++) {
            final TableToken tableToken = tableTokens.getQuick(i);
            try (TableMetadata metadata = engine.getTableMetadata(tableToken)) {
                fsyncTableFiles(configuration, tableToken, metadata.getTimestampType(), metadata.getPartitionBy());
            }
        }
    }

    /**
     * Opens a file for a per-file flush, or returns -1 with the facade's errno set. FlushFileBuffers needs a writable
     * handle, so this is a write open, except for a read-only partition on POSIX: it may be a link to storage that
     * refuses write opens, and POSIX fsyncs a readable handle. Neither open creates the file: a flush never changes
     * which files exist, and a file removed since its listing has nothing to flush.
     */
    public static long openForFsync(CairoConfiguration configuration, Path path, boolean readOnly) {
        final FilesFacade ff = configuration.getFilesFacade();
        return readOnly && !Os.isWindows()
                ? ff.openRO(path.$())
                : ff.openRWExisting(path.$());
    }

    private static boolean extensionSectionDiffers(FilesFacade ff, Path tablePath, int rootLen, long extBaseAddr, int extSize) {
        final int entryCount = Unsafe.getUnsafe().getInt(extBaseAddr);
        long pos = Integer.BYTES;
        final StringSink nameSink = new StringSink();
        try {
            for (int i = 0; i < entryCount; i++) {
                final int nameLen = Unsafe.getUnsafe().getInt(extBaseAddr + pos);
                pos += Integer.BYTES;
                nameSink.clear();
                for (int c = 0; c < nameLen; c++) {
                    nameSink.put((char) (Unsafe.getUnsafe().getByte(extBaseAddr + pos + c) & 0xFF));
                }
                pos += nameLen;
                final long dataSize = Unsafe.getUnsafe().getLong(extBaseAddr + pos);
                pos += Long.BYTES;
                if (dataSize < 0) {
                    if (ff.exists(tablePath.trimTo(rootLen).concat(nameSink).$())) {
                        return true;
                    }
                    tablePath.trimTo(rootLen);
                } else {
                    if (!liveFileEquals(ff, tablePath, rootLen, nameSink, extBaseAddr + pos, dataSize)) {
                        return true;
                    }
                    pos += dataSize;
                }
            }
            assert pos == extSize - EXT_TRAILER_SIZE;
            return false;
        } finally {
            tablePath.trimTo(rootLen);
        }
    }

    private static void fsyncFile(CairoConfiguration configuration, Path tablePath, int rootLen, String name) {
        final FilesFacade ff = configuration.getFilesFacade();
        tablePath.trimTo(rootLen).concat(name);
        final long fd = ff.openRWExisting(tablePath.$());
        if (fd == -1) {
            throw CairoException.critical(ff.errno()).put("could not open initial adaptive file for fsync [path=").put(tablePath).put(']');
        }
        try {
            ff.fsync(fd);
        } finally {
            ff.close(fd);
        }
    }

    // Whether the header at `addr` is whole and names this generation and table (any table for a tableId of -1).
    private static boolean isHeaderValid(long addr, int generation, int tableId) {
        final int version = Unsafe.getUnsafe().getInt(addr + OFFSET_FORMAT_VERSION);
        final int extSize = Unsafe.getUnsafe().getInt(addr + OFFSET_EXT_SIZE);
        final boolean validVersion = (version == FORMAT_VERSION_V3 && extSize == 0)
                || (version == FORMAT_VERSION_V4 && extSize >= EXT_MIN_SIZE);
        return Unsafe.getUnsafe().getLong(addr) == TableUtils.SNAPSHOT_CHECKSUM_MAGIC
                && validVersion
                && Unsafe.getUnsafe().getInt(addr + 12) == generation
                && (tableId == -1 || Unsafe.getUnsafe().getInt(addr + 16) == tableId)
                && Unsafe.getUnsafe().getLong(addr + BODY_SIZE) == TableUtils.SNAPSHOT_CHECKSUM_MAGIC
                && Unsafe.getUnsafe().getLong(addr + BODY_SIZE + 8) == TableUtils.calculateCvAreaChecksum(addr, BODY_SIZE);
    }

    private static boolean isValidExtFileNameByte(byte b) {
        final int ch = b & 0xFF;
        return ch >= 0x20 && ch <= 0x7E && ch != '/' && ch != '\\';
    }

    // The restore's variant: any failure to compare sends the file down the restore.
    private static boolean liveFileEquals(FilesFacade ff, Path tablePath, int rootLen, CharSequence name, long sectionAddr, long sectionSize) {
        try {
            return liveFileEqualsOrFail(ff, tablePath, rootLen, name, sectionAddr, sectionSize);
        } catch (CairoException | CairoError e) {
            return false;
        }
    }

    // A read failure of the live file throws, so false is a definite difference; a missing live file differs.
    private static boolean liveFileEqualsOrFail(FilesFacade ff, Path tablePath, int rootLen, CharSequence name, long sectionAddr, long sectionSize) {
        tablePath.trimTo(rootLen).concat(name);
        try {
            if (!ff.exists(tablePath.$())) {
                return false;
            }
            final long length = ff.length(tablePath.$());
            if (length < 0) {
                throw CairoException.critical(ff.errno()).put("could not stat live table file [path=").put(tablePath).put(']');
            }
            if (length != sectionSize) {
                return false;
            }
            if (sectionSize == 0) {
                return true;
            }
            try (MemoryCMR live = Vm.getCMRInstance(ff, tablePath.$(), sectionSize, MemoryTag.MMAP_TABLE_READER)) {
                return Vect.memeq(live.addressOf(0), sectionAddr, sectionSize);
            }
        } finally {
            tablePath.trimTo(rootLen);
        }
    }

    // False only when one listing of the table directory completes and shows no entry that is a link or whose type
    // the filesystem does not report. It only reads the listing: it creates and writes nothing.
    private static boolean mayHoldSoftLink(FilesFacade ff, Path path, int rootLen) {
        final long findPtr = ff.findFirst(path.trimTo(rootLen).$());
        if (findPtr <= 0) {
            return true;
        }
        try {
            int findResult;
            do {
                final int type = ff.findType(findPtr);
                if ((type == Files.DT_LNK || type == Files.DT_UNKNOWN) && Files.notDots(ff.findName(findPtr))) {
                    return true;
                }
                findResult = ff.findNext(findPtr);
            } while (findResult > 0);
            // An incomplete listing proves nothing.
            return findResult < 0;
        } finally {
            ff.findClose(findPtr);
            path.trimTo(rootLen);
        }
    }

    // Reads the header of generation `generation` (at `path`) into `scratch` and classifies it. A header is written in
    // one call after its sections are durable, so a file without magic, of an older format or shorter than a header
    // was never published, and one with magic that fails a check is damaged.
    private static int readHeader(FilesFacade ff, Path path, int tableId, int generation, long scratch) {
        // Check existence first: whether a failed open means "absent" must not depend on errno, which some
        // facades report for every failure. A file that exists but cannot be opened still fails.
        if (!ff.exists(path.$())) {
            return HEADER_ABSENT;
        }
        final long fd = ff.openRO(path.$());
        if (fd < 0) {
            // Removed after the existence check.
            if (Files.isErrnoFileDoesNotExist(ff.errno())) {
                return HEADER_ABSENT;
            }
            throw CairoException.critical(ff.errno()).put("could not open adaptive save point [path=").put(path).put(']');
        }
        final long bytesRead;
        try {
            bytesRead = ff.read(fd, scratch, FILE_SIZE, 0);
        } finally {
            ff.close(fd);
        }
        if (bytesRead < 0) {
            throw CairoException.critical(ff.errno()).put("could not read adaptive save point [path=").put(path).put(']');
        }
        if (bytesRead < FILE_SIZE
                || Unsafe.getUnsafe().getLong(scratch) != TableUtils.SNAPSHOT_CHECKSUM_MAGIC
                || Unsafe.getUnsafe().getInt(scratch + OFFSET_FORMAT_VERSION) < FORMAT_VERSION_V3) {
            return HEADER_UNPUBLISHED;
        }
        return isHeaderValid(scratch, generation, tableId) ? HEADER_VALID : HEADER_DAMAGED;
    }

    // Reads the _txn section of the generation at `path`, whose valid header is at `header`, into memory the caller
    // frees (NATIVE_DEFAULT, the size the header records). Returns 0 when the section cannot be opened or read, is
    // short, or fails its checksum.
    private static long readTxnSection(FilesFacade ff, Path path, long header) {
        final long size = Unsafe.getUnsafe().getLong(header + OFFSET_TXN_SIZE);
        if (size <= 0) {
            return 0;
        }
        final long fd = ff.openRO(path.$());
        if (fd < 0) {
            return 0;
        }
        long buf = 0;
        try {
            buf = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
            if (ff.read(fd, buf, size, FILE_SIZE) != size
                    || Unsafe.getUnsafe().getLong(header + OFFSET_TXN_SIZE + Long.BYTES) != TableUtils.calculateCvAreaChecksum(buf, size)) {
                return 0;
            }
            final long copy = buf;
            buf = 0;
            return copy;
        } finally {
            if (buf != 0) {
                Unsafe.free(buf, size, MemoryTag.NATIVE_DEFAULT);
            }
            ff.close(fd);
        }
    }

    private static void restoreExtensionSection(
            CairoConfiguration configuration,
            TableToken tableToken,
            Path tablePath,
            int rootLen,
            long manifestFd,
            long extBaseAddr,
            long extFileOffset,
            int extSize
    ) {
        final FilesFacade ff = configuration.getFilesFacade();
        final int entryCount = Unsafe.getUnsafe().getInt(extBaseAddr);
        long pos = Integer.BYTES;
        final StringSink nameSink = new StringSink();
        try {
            for (int i = 0; i < entryCount; i++) {
                final int nameLen = Unsafe.getUnsafe().getInt(extBaseAddr + pos);
                pos += Integer.BYTES;
                nameSink.clear();
                for (int c = 0; c < nameLen; c++) {
                    nameSink.put((char) (Unsafe.getUnsafe().getByte(extBaseAddr + pos + c) & 0xFF));
                }
                pos += nameLen;
                final long dataSize = Unsafe.getUnsafe().getLong(extBaseAddr + pos);
                pos += Long.BYTES;
                if (dataSize < 0) {
                    tablePath.trimTo(rootLen).concat(nameSink);
                    if (ff.exists(tablePath.$()) && !ff.removeQuiet(tablePath.$())) {
                        final int removeErrno = ff.errno();
                        if (ff.exists(tablePath.$())) {
                            throw CairoException.critical(removeErrno)
                                    .put("adaptive epoch roll-forward could not remove [table=")
                                    .put(tableToken.getTableName()).put(", path=").put(tablePath).put(']');
                        }
                    }
                    tablePath.trimTo(rootLen);
                } else {
                    if (!liveFileEquals(ff, tablePath, rootLen, nameSink, extBaseAddr + pos, dataSize)) {
                        restoreSection(configuration, tableToken, tablePath, rootLen, nameSink, manifestFd, extFileOffset + pos, dataSize);
                    }
                    pos += dataSize;
                }
            }
            assert pos == extSize - EXT_TRAILER_SIZE;
        } finally {
            tablePath.trimTo(rootLen);
        }
    }

    private static void restoreSection(
            CairoConfiguration configuration,
            TableToken tableToken,
            Path tablePath,
            int rootLen,
            CharSequence name,
            long manifestFd,
            long offset,
            long size
    ) {
        final FilesFacade ff = configuration.getFilesFacade();
        tablePath.trimTo(rootLen).concat(name);
        // Windows cannot shrink a file while a mapping of it is live; replace the file there, as
        // TableUtils.replaceFileContent does.
        if (Os.isWindows() && !ff.removeQuiet(tablePath.$()) && ff.exists(tablePath.$())) {
            throw CairoException.critical(ff.errno()).put("adaptive epoch roll-forward could not replace [table=")
                    .put(tableToken.getTableName()).put(", path=").put(tablePath).put(']');
        }
        final long fd = TableUtils.openRW(ff, tablePath.$(), LOG, configuration.getWriterFileOpenOpts());
        if (fd == -1) {
            throw CairoException.critical(ff.errno()).put("adaptive epoch roll-forward could not open [table=")
                    .put(tableToken.getTableName()).put(", path=").put(tablePath).put(']');
        }
        try {
            if (!ff.truncate(fd, 0) || (size > 0 && ff.copyData(manifestFd, fd, offset, size) != size)) {
                throw CairoException.critical(ff.errno()).put("adaptive epoch roll-forward failed to restore [table=")
                        .put(tableToken.getTableName()).put(", path=").put(tablePath).put(", size=").put(size).put(']');
            }
            ff.fsync(fd);
        } finally {
            ff.close(fd);
            tablePath.trimTo(rootLen);
        }
    }

    // syncfs through the table's _txn: filesystem-wide on Linux, a device barrier elsewhere.
    private static void syncfsTable(CairoConfiguration configuration, Path tablePath, int rootLen) {
        final FilesFacade ff = configuration.getFilesFacade();
        tablePath.trimTo(rootLen).concat(TableUtils.TXN_FILE_NAME);
        final long fd = ff.openRWExisting(tablePath.$());
        if (fd == -1) {
            throw CairoException.critical(ff.errno()).put("could not open adaptive _txn for the device flush [path=").put(tablePath).put(']');
        }
        try {
            ff.syncfs(fd);
        } finally {
            ff.close(fd);
            tablePath.trimTo(rootLen);
        }
    }

    private static boolean validate0(
            CairoConfiguration configuration,
            TableToken tableToken,
            Path tablePath,
            int rootLen,
            int generation,
            long seqTxn,
            long txn,
            boolean checkVersions,
            long columnVersion,
            long metadataVersion
    ) {
        if (generation < 0) {
            return false;
        }
        final FilesFacade ff = configuration.getFilesFacade();
        tablePath.trimTo(rootLen).concat(FILE_NAME).put('.').put(generation);
        try {
            if (!ff.exists(tablePath.$())) {
                return false;
            }
            // A read error is never a verdict: a generation this cannot stat, open or map has not failed its
            // checksums, and a caller that fell back on false would rewind the table over a transient fault. The
            // stat throws here; the open and the map throw in getCMRInstance. Every false below is a definite
            // comparison, since the sizes are checked before any section is read.
            final long fileSize = ff.length(tablePath.$());
            if (fileSize < 0) {
                throw CairoException.critical(ff.errno()).put("could not stat adaptive save point [path=").put(tablePath).put(']');
            }
            if (fileSize <= FILE_SIZE) {
                return false;
            }
            try (MemoryCMR mem = Vm.getCMRInstance(ff, tablePath.$(), fileSize, MemoryTag.MMAP_TABLE_READER)) {
                if (!isHeaderValid(mem.addressOf(0), generation, tableToken.getTableId())
                        || mem.getLong(OFFSET_SEQ_TXN) != seqTxn
                        || mem.getLong(OFFSET_TXN) != txn
                        || (checkVersions && (mem.getLong(40) != columnVersion || mem.getLong(96) != metadataVersion))) {
                    return false;
                }
                final int formatVersion = mem.getInt(OFFSET_FORMAT_VERSION);
                final int extSize = mem.getInt(OFFSET_EXT_SIZE);
                final long txnSize = mem.getLong(OFFSET_TXN_SIZE);
                final long cvSize = mem.getLong(OFFSET_CV_SIZE);
                final long metaSize = mem.getLong(OFFSET_META_SIZE);
                if (txnSize <= 0 || cvSize <= 0 || metaSize <= 0
                        || txnSize > fileSize - FILE_SIZE) {
                    return false;
                }
                final long afterTxn = FILE_SIZE + txnSize;
                if (cvSize > fileSize - afterTxn) {
                    return false;
                }
                final long afterCv = afterTxn + cvSize;
                if (metaSize > fileSize - afterCv) {
                    return false;
                }
                final long afterMeta = afterCv + metaSize;
                final long remaining = fileSize - afterMeta;
                if (formatVersion == FORMAT_VERSION_V3) {
                    if (extSize != 0 || remaining != 0) {
                        return false;
                    }
                } else if (formatVersion == FORMAT_VERSION_V4) {
                    if (extSize < EXT_MIN_SIZE || remaining != extSize) {
                        return false;
                    }
                } else {
                    return false;
                }
                if (TableUtils.calculateCvAreaChecksum(mem.addressOf(FILE_SIZE), txnSize) != mem.getLong(OFFSET_TXN_SIZE + 8)
                        || TableUtils.calculateCvAreaChecksum(mem.addressOf(afterTxn), cvSize) != mem.getLong(OFFSET_CV_SIZE + 8)
                        || TableUtils.calculateCvAreaChecksum(mem.addressOf(afterCv), metaSize) != mem.getLong(OFFSET_META_SIZE + 8)) {
                    return false;
                }
                return formatVersion == FORMAT_VERSION_V3 || validateExtensionSection(mem.addressOf(afterMeta), extSize);
            }
        } finally {
            tablePath.trimTo(rootLen);
        }
    }

    private static boolean validateExtensionSection(long baseAddr, int extSize) {
        if (extSize < EXT_MIN_SIZE) {
            return false;
        }
        final int payloadLen = extSize - EXT_TRAILER_SIZE;
        if (Unsafe.getUnsafe().getLong(baseAddr + payloadLen) != TableUtils.SNAPSHOT_CHECKSUM_MAGIC
                || Unsafe.getUnsafe().getLong(baseAddr + payloadLen + Long.BYTES) != TableUtils.calculateCvAreaChecksum(baseAddr, payloadLen)) {
            return false;
        }
        final int entryCount = Unsafe.getUnsafe().getInt(baseAddr);
        final int maxEntries = (payloadLen - Integer.BYTES) / (Integer.BYTES + 1 + Long.BYTES);
        if (entryCount <= 0 || entryCount > maxEntries) {
            return false;
        }
        long pos = Integer.BYTES;
        final long[] seenNameOffsets = entryCount > 1 ? new long[entryCount] : null;
        final int[] seenNameLens = entryCount > 1 ? new int[entryCount] : null;
        for (int i = 0; i < entryCount; i++) {
            if (payloadLen - pos < Integer.BYTES) {
                return false;
            }
            final int nameLen = Unsafe.getUnsafe().getInt(baseAddr + pos);
            pos += Integer.BYTES;
            if (nameLen <= 0 || nameLen > MAX_EXT_NAME_LEN || payloadLen - pos < nameLen + Long.BYTES) {
                return false;
            }
            final long nameOffset = pos;
            boolean allDots = true;
            for (int c = 0; c < nameLen; c++) {
                final byte b = Unsafe.getUnsafe().getByte(baseAddr + nameOffset + c);
                if (!isValidExtFileNameByte(b)) {
                    return false;
                }
                if (b != '.') {
                    allDots = false;
                }
            }
            if (allDots) {
                return false;
            }
            if (seenNameOffsets != null) {
                for (int prev = 0; prev < i; prev++) {
                    if (seenNameLens[prev] == nameLen && Vect.memeq(baseAddr + seenNameOffsets[prev], baseAddr + nameOffset, nameLen)) {
                        return false;
                    }
                }
                seenNameOffsets[i] = nameOffset;
                seenNameLens[i] = nameLen;
            }
            pos += nameLen;
            final long dataSize = Unsafe.getUnsafe().getLong(baseAddr + pos);
            pos += Long.BYTES;
            if (dataSize < -1L || (dataSize > 0 && dataSize > payloadLen - pos)) {
                return false;
            }
            if (dataSize > 0) {
                pos += dataSize;
            }
        }
        return pos == payloadLen;
    }

    private static int writeExtensionSection(
            FilesFacade ff,
            Path tablePath,
            int rootLen,
            ReadOnlyObjList<String> extFiles,
            long fd,
            long offset
    ) {
        final int count = extFiles.size();
        final long[] sizes = new long[count];
        long totalLen = Integer.BYTES + EXT_TRAILER_SIZE;
        try {
            for (int i = 0; i < count; i++) {
                final String name = extFiles.getQuick(i);
                final int nameLen = name.length();
                if (nameLen <= 0 || nameLen > MAX_EXT_NAME_LEN) {
                    throw CairoException.critical(0).put("invalid adaptive extension file name [name=").put(name).put(']');
                }
                tablePath.trimTo(rootLen).concat(name);
                final long size;
                if (!ff.exists(tablePath.$())) {
                    size = -1L;
                } else {
                    size = ff.length(tablePath.$());
                    if (size < 0) {
                        throw CairoException.critical(ff.errno())
                                .put("could not stat adaptive extension file [path=").put(tablePath).put(']');
                    }
                }
                sizes[i] = size;
                if (size > Integer.MAX_VALUE) {
                    throw CairoException.critical(0).put("adaptive extension file exceeds maximum size [size=").put(size).put(']');
                }
                totalLen += Integer.BYTES + nameLen + Long.BYTES + Math.max(0L, size);
                if (totalLen > Integer.MAX_VALUE) {
                    throw CairoException.critical(0).put("adaptive extension section exceeds maximum size [size=").put(totalLen).put(']');
                }
            }
            final int extSize = (int) totalLen;
            final long buf = Unsafe.malloc(extSize, MemoryTag.NATIVE_TABLE_WRITER);
            try {
                long pos = 0;
                Unsafe.getUnsafe().putInt(buf, count);
                pos += Integer.BYTES;
                for (int i = 0; i < count; i++) {
                    final String name = extFiles.getQuick(i);
                    final int nameLen = name.length();
                    Unsafe.getUnsafe().putInt(buf + pos, nameLen);
                    pos += Integer.BYTES;
                    for (int c = 0; c < nameLen; c++) {
                        final char ch = name.charAt(c);
                        if (ch < 0x20 || ch > 0x7E || ch == '/' || ch == '\\') {
                            throw CairoException.critical(0).put("non-ASCII adaptive extension file name [name=").put(name).put(']');
                        }
                        Unsafe.getUnsafe().putByte(buf + pos + c, (byte) ch);
                    }
                    pos += nameLen;
                    final long size = sizes[i];
                    Unsafe.getUnsafe().putLong(buf + pos, size);
                    pos += Long.BYTES;
                    if (size > 0) {
                        tablePath.trimTo(rootLen).concat(name);
                        try (MemoryCMR mem = Vm.getCMRInstance(ff, tablePath.$(), size, MemoryTag.MMAP_TABLE_READER)) {
                            Vect.memcpy(buf + pos, mem.addressOf(0), size);
                        }
                        pos += size;
                    }
                }
                final int payloadLen = extSize - EXT_TRAILER_SIZE;
                assert pos == payloadLen;
                Unsafe.getUnsafe().putLong(buf + payloadLen, TableUtils.SNAPSHOT_CHECKSUM_MAGIC);
                Unsafe.getUnsafe().putLong(buf + payloadLen + Long.BYTES, TableUtils.calculateCvAreaChecksum(buf, payloadLen));
                if (ff.write(fd, buf, extSize, offset) != extSize) {
                    throw CairoException.critical(ff.errno())
                            .put("could not write adaptive extension section [size=").put(extSize).put(']');
                }
                return extSize;
            } finally {
                Unsafe.free(buf, extSize, MemoryTag.NATIVE_TABLE_WRITER);
            }
        } finally {
            tablePath.trimTo(rootLen);
        }
    }

    /**
     * Appends the live file {@code name} to the save point file at {@code offset}, records its size and
     * checksum in the header at {@code sizeOffset}, and returns the offset after it.
     */
    private static long writeSection(FilesFacade ff, Path tablePath, int rootLen, String name, long fd, long offset, long header, int sizeOffset) {
        tablePath.trimTo(rootLen).concat(name);
        final long size = ff.length(tablePath.$());
        if (size <= 0) {
            throw CairoException.critical(ff.errno()).put("invalid adaptive epoch section size [path=").put(tablePath).put(", size=").put(size).put(']');
        }
        try (MemoryCMR mem = Vm.getCMRInstance(ff, tablePath.$(), size, MemoryTag.MMAP_TABLE_READER)) {
            if (sizeOffset == OFFSET_TXN_SIZE) {
                if (size < TableUtils.TX_BASE_HEADER_SIZE) {
                    throw CairoException.critical(0).put("invalid adaptive epoch transaction header [path=").put(tablePath).put(']');
                }
                final long version = mem.getLong(TableUtils.TX_BASE_OFFSET_VERSION_64);
                final int base = mem.getInt((version & 1) == 0 ? TableUtils.TX_BASE_OFFSET_A_32 : TableUtils.TX_BASE_OFFSET_B_32);
                if (base < TableUtils.TX_BASE_HEADER_SIZE || base > size - TableUtils.TX_OFFSET_SEQ_TXN_64 - Long.BYTES) {
                    throw CairoException.critical(0).put("invalid adaptive epoch transaction record [path=").put(tablePath).put(']');
                }
                final long expectedSeqTxn = Unsafe.getUnsafe().getLong(header + OFFSET_SEQ_TXN);
                final long expectedTxn = Unsafe.getUnsafe().getLong(header + OFFSET_TXN);
                final long expectedColumnVersion = Unsafe.getUnsafe().getLong(header + 40);
                final long expectedMetadataVersion = Unsafe.getUnsafe().getLong(header + 96);
                final long seqTxn = mem.getLong(base + TableUtils.TX_OFFSET_SEQ_TXN_64);
                final long txn = mem.getLong(base + TableUtils.TX_OFFSET_TXN_64);
                final long columnVersion = mem.getLong(base + TableUtils.TX_OFFSET_COLUMN_VERSION_64);
                final int metadataVersion = Numbers.decodeLowInt(mem.getLong(base + TableUtils.TX_OFFSET_STRUCT_VERSION_64));
                if (expectedSeqTxn != seqTxn || expectedTxn != txn || expectedColumnVersion != columnVersion || expectedMetadataVersion != metadataVersion) {
                    LOG.critical().$("adaptive epoch identity mismatch [path=").$(tablePath)
                            .$(", expectedSeqTxn=").$(expectedSeqTxn).$(", foundSeqTxn=").$(seqTxn)
                            .$(", expectedTxn=").$(expectedTxn).$(", foundTxn=").$(txn)
                            .$(", expectedColumnVersion=").$(expectedColumnVersion).$(", foundColumnVersion=").$(columnVersion)
                            .$(", expectedMetadataVersion=").$(expectedMetadataVersion).$(", foundMetadataVersion=").$(metadataVersion).$(']').$();
                    throw CairoException.critical(0).put("adaptive epoch identity mismatch [path=").put(tablePath).put(']');
                }
            }
            if (ff.write(fd, mem.addressOf(0), size, offset) != size) {
                throw CairoException.critical(ff.errno()).put("could not write adaptive epoch section [path=").put(tablePath).put(", size=").put(size).put(']');
            }
            Unsafe.getUnsafe().putLong(header + sizeOffset, size);
            Unsafe.getUnsafe().putLong(header + sizeOffset + 8, TableUtils.calculateCvAreaChecksum(mem.addressOf(0), size));
        } finally {
            tablePath.trimTo(rootLen);
        }
        return offset + size;
    }

    public static final class Candidate {
        public final long epochSeqTxn;
        public final long epochTxn;
        public final int formatVersion;
        public final int generation;

        private Candidate(long epochSeqTxn, long epochTxn, int generation, int formatVersion) {
            this.epochSeqTxn = epochSeqTxn;
            this.epochTxn = epochTxn;
            this.generation = generation;
            this.formatVersion = formatVersion;
        }
    }

    /**
     * Holds the {@code _txn} section of each generation, read at most once until {@link #clear()}. It owns the
     * copies' native memory. It is for one table and one thread at a time.
     */
    public static final class TxnSectionCache implements Mutable, QuietCloseable {
        private static final int STATE_LISTS_EVERYTHING = 1;
        private static final int STATE_LISTS_NOTHING = 2;
        private static final int STATE_LOADED = 3;
        private static final int STATE_NOT_LOADED = 0;
        private final long[] addresses = new long[2];
        private final long[] sizes = new long[2];
        private final int[] states = new int[2];

        @Override
        public void clear() {
            for (int generation = 0; generation < 2; generation++) {
                if (addresses[generation] != 0) {
                    Unsafe.free(addresses[generation], sizes[generation], MemoryTag.NATIVE_DEFAULT);
                    addresses[generation] = 0;
                    sizes[generation] = 0;
                }
                states[generation] = STATE_NOT_LOADED;
            }
        }

        @Override
        public void close() {
            clear();
        }

        /**
         * Whether a save point of either generation lists the partition version, so that recovery can restore it.
         * A generation whose header is not valid lists nothing. One whose {@code _txn} copy cannot be read or fails
         * its checksum, or whose load throws, counts as listing it until {@link #clear()}. Leaves the path at the
         * table root.
         */
        public boolean namesPartition(FilesFacade ff, Path tablePath, int rootLen, int tableId, long partitionTimestamp, long partitionNameTxn) {
            try {
                for (int generation = 0; generation < 2; generation++) {
                    if (states[generation] == STATE_NOT_LOADED) {
                        load(ff, tablePath, rootLen, tableId, generation);
                    }
                    final int state = states[generation];
                    if (state == STATE_LISTS_EVERYTHING
                            || (state == STATE_LOADED && TxReader.imageListsPartition(addresses[generation], sizes[generation], partitionTimestamp, partitionNameTxn))) {
                        return true;
                    }
                }
                return false;
            } catch (CairoException e) {
                return true;
            } finally {
                tablePath.trimTo(rootLen);
            }
        }

        private void load(FilesFacade ff, Path tablePath, int rootLen, int tableId, int generation) {
            // A throw from here on leaves the generation listing everything.
            states[generation] = STATE_LISTS_EVERYTHING;
            final long header = Unsafe.malloc(FILE_SIZE, MemoryTag.NATIVE_DEFAULT);
            try {
                tablePath.trimTo(rootLen).concat(FILE_NAME).put('.').put(generation);
                if (readHeader(ff, tablePath, tableId, generation, header) != HEADER_VALID) {
                    states[generation] = STATE_LISTS_NOTHING;
                    return;
                }
                final long address = readTxnSection(ff, tablePath, header);
                if (address != 0) {
                    addresses[generation] = address;
                    sizes[generation] = Unsafe.getUnsafe().getLong(header + OFFSET_TXN_SIZE);
                    states[generation] = STATE_LOADED;
                }
            } finally {
                Unsafe.free(header, FILE_SIZE, MemoryTag.NATIVE_DEFAULT);
            }
        }
    }
}
