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

package io.questdb.cairo.wal.seq;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoError;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CairoKeywords;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.MemorySerializer;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.vm.MemoryFCRImpl;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCMARW;
import io.questdb.cairo.wal.LocalDurabilityPolicy;
import io.questdb.cairo.wal.WalDirectoryPolicy;
import io.questdb.griffin.engine.ops.AlterOperation;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.CarrierLocal;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Os;
import io.questdb.std.Transient;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.Closeable;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import static io.questdb.cairo.TableUtils.openSmallFile;
import static io.questdb.cairo.wal.WalUtils.*;

public class TableTransactionLog implements Closeable {
    // The header's version, max txn, creation time and part size. An open writes to the reserved bytes after them.
    private static final long HEADER_FIELDS_SIZE = TableTransactionLogFile.HEADER_SEQ_PART_SIZE_32 + Integer.BYTES;
    private static final Log LOG = LogFactory.getLog(TableTransactionLog.class);
    private static final CarrierLocal<AlterOperation> tlAlterOperation = new CarrierLocal<>();
    private static final CarrierLocal<TableMetadataChangeLogImpl> tlStructChangeCursor = new CarrierLocal<>();
    private final Supplier<long[]> committedTableTxn;
    private final CairoConfiguration configuration;
    private final LocalDurabilityPolicy durabilityPolicy;
    private final FilesFacade ff;
    private final AtomicLong maxMetadataVersion = new AtomicLong();
    private final Utf8StringSink rootPath = new Utf8StringSink();
    private final MemoryCMARW txnMetaMem = Vm.getCMARWInstance();
    private final MemoryCMARW txnMetaMemIndex = Vm.getCMARWInstance();
    private final WalDirectoryPolicy walDirectoryPolicy;
    private volatile long lastTxn = -1;
    private TableTransactionLogFile txnLogFile;

    /**
     * @param committedTableTxn one read of the table's {@code _txn}, asked only when an open finds a torn record: its
     *                          committed txn, below which the open never cuts the log, and its structure version, which
     *                          an open that keeps a torn last record takes. Null when it is not known
     */
    TableTransactionLog(
            CairoConfiguration configuration,
            @NotNull WalDirectoryPolicy walDirectoryPolicy,
            @NotNull LocalDurabilityPolicy durabilityPolicy,
            @NotNull Supplier<long[]> committedTableTxn
    ) {
        this.configuration = configuration;
        this.durabilityPolicy = durabilityPolicy;
        this.ff = configuration.getFilesFacade();
        this.walDirectoryPolicy = walDirectoryPolicy;
        this.committedTableTxn = committedTableTxn;
    }

    /**
     * Whether {@code _txn} shows seqTxn 0 and no transaction in the lag. The table can have rows from before it became a
     * WAL table. A {@code _txn} that is missing, unwritten, damaged or can't be read answers false.
     *
     * @param tableDir the table's directory; restored on return
     */
    public static boolean hasNoAppliedTransactions(FilesFacade ff, Path tableDir) {
        final int pathLen = tableDir.size();
        try {
            final LPSZ txnPath = tableDir.concat(TableUtils.TXN_FILE_NAME).$();
            return !isTxnUnwritten(ff, txnPath) && hasNoAppliedTransactions(ff, txnPath, true);
        } finally {
            tableDir.trimTo(pathLen);
        }
    }

    /**
     * Whether the table holds nothing: its log is unwritten ({@link #isUnwritten(FilesFacade, Path)}), so is the rest
     * of it ({@link #isTableEmpty(FilesFacade, Path)}), and it has no {@code wal<N>} directory. An unwritten log beside
     * data is a log that was lost, and rows that were committed but not applied are only in the WAL.
     *
     * @param tableDir the table's directory; restored on return
     */
    public static boolean holdsNothing(FilesFacade ff, Path tableDir) {
        final int pathLen = tableDir.size();
        try {
            return isUnwritten(ff, tableDir.concat(SEQ_DIR))
                    && isTableEmpty(ff, tableDir.trimTo(pathLen))
                    && !hasWal(ff, tableDir.trimTo(pathLen));
        } finally {
            tableDir.trimTo(pathLen);
        }
    }

    /**
     * Whether the creation of the log was cut off before the log was complete, so that the CREATE of its table never
     * returned: the log is unwritten ({@link #isUnwritten(FilesFacade, Path)}), or it counts no transaction and lacks
     * the parts directory its format needs, which can also be lost later, see {@link #isPartsDirLost}. An I/O error
     * answers false.
     *
     * @param tableTxnSeqDir the table's {@code txn_seq} directory; restored on return
     */
    public static boolean isCreationUnfinished(FilesFacade ff, Path tableTxnSeqDir) {
        final int pathLen = tableTxnSeqDir.size();
        try {
            if (isUnwritten(ff, tableTxnSeqDir)) {
                // The creation writes the WAL id counter after the header. Zeros beside the counter are a header that a
                // power loss took after the CREATE returned: the table is there, and the log still opens as an empty one.
                if (ff.length(tableTxnSeqDir.concat(TXNLOG_FILE_NAME).$()) > 0
                        && !isMissing(ff, tableTxnSeqDir.trimTo(pathLen).concat(WAL_INDEX_FILE_NAME).$())) {
                    return false;
                }
            } else {
                final long fd = ff.openRONoCache(tableTxnSeqDir.concat(TXNLOG_FILE_NAME).$());
                if (fd < 0) {
                    return false;
                }
                try {
                    if (ff.readNonNegativeInt(fd, 0) != WAL_SEQUENCER_FORMAT_VERSION_V2
                            || ff.readNonNegativeLong(fd, TableTransactionLogFile.MAX_TXN_OFFSET_64) != 0) {
                        return false;
                    }
                } finally {
                    ff.close(fd);
                }
            }
            // The creation makes it last, so beside an unwritten log it names a log that was lost.
            return isMissing(ff, tableTxnSeqDir.trimTo(pathLen).concat(TXNLOG_PARTS_DIR).$());
        } finally {
            tableTxnSeqDir.trimTo(pathLen);
        }
    }

    /**
     * Whether a log that {@link #isCreationUnfinished} names was complete once and lost only its parts directory, as in
     * a copy of the database that drops empty directories: its header is there, and so is the WAL id counter, which the
     * creation writes after both. An open writes the counter too, so it can also be a creation that was cut off before
     * the directory and opened since. An I/O error answers true.
     *
     * @param tableTxnSeqDir the table's {@code txn_seq} directory; restored on return
     */
    public static boolean isPartsDirLost(FilesFacade ff, Path tableTxnSeqDir) {
        final int pathLen = tableTxnSeqDir.size();
        try {
            return !isUnwritten(ff, tableTxnSeqDir) && !isMissing(ff, tableTxnSeqDir.concat(WAL_INDEX_FILE_NAME).$());
        } finally {
            tableTxnSeqDir.trimTo(pathLen);
        }
    }

    /**
     * Whether no transaction and no row reached the table: {@code _txn} is missing or was never written, or shows
     * seqTxn 0, no rows and no transaction in the lag, and no type conversion is pending, which can leave a table full
     * of rows beside a missing log. An I/O error or a damaged {@code _txn} answers false.
     *
     * @param tableDir the table's directory; restored on return
     */
    public static boolean isTableEmpty(FilesFacade ff, Path tableDir) {
        final int pathLen = tableDir.size();
        try {
            if (!isMissing(ff, tableDir.concat(CONVERT_FILE_NAME).$())) {
                return false;
            }
            final LPSZ txnPath = tableDir.trimTo(pathLen).concat(TableUtils.TXN_FILE_NAME).$();
            return isTxnUnwritten(ff, txnPath) || hasNoAppliedTransactions(ff, txnPath, false);
        } finally {
            tableDir.trimTo(pathLen);
        }
    }

    /**
     * Whether a log that this process has not opened ends, once opened, at the max txn its header names: an open in
     * the current commit mode and durability policy would cut no record. Applies the open's own rule for the log's
     * format; for a V1 log that reads the records the open would check. An unknown format answers true: its open
     * fails whatever the header says.
     *
     * @param fd            the log's {@code _txnlog}, open for reading
     * @param formatVersion the header's format version
     * @param maxTxn        the header's max txn
     * @param unsyncedFrom  the header's flushed-through txn, at the same offset in both formats
     * @param commitMode    the configured commit mode
     * @param policy        the engine's current local durability policy
     */
    public static boolean isTailCertain(
            FilesFacade ff,
            long fd,
            int formatVersion,
            long maxTxn,
            long unsyncedFrom,
            int commitMode,
            LocalDurabilityPolicy policy
    ) {
        final int mode = LocalDurabilityPolicy.resolveCommitMode(commitMode, policy);
        return switch (formatVersion) {
            case WAL_SEQUENCER_FORMAT_VERSION_V1 -> TableTransactionLogV1.isTailIntact(
                    ff,
                    fd,
                    maxTxn,
                    unsyncedFrom,
                    mode == CommitMode.ADAPTIVE || mode == CommitMode.SYNC
            );
            case WAL_SEQUENCER_FORMAT_VERSION_V2 -> TableTransactionLogV2.isTailCertain(
                    maxTxn,
                    unsyncedFrom,
                    policy.isLocalDurabilityEnabled(),
                    mode == CommitMode.ADAPTIVE
            );
            default -> true;
        };
    }

    /**
     * Whether nothing was ever written to the log: {@code _txnlog} is missing or empty, or its version, max txn,
     * creation time and part size, the first 24 bytes, are zeros. The bytes after them do not count: an open of such a
     * log writes its flushed-through txn there. An I/O error answers false.
     *
     * @param tableTxnSeqDir the table's {@code txn_seq} directory; restored on return
     */
    public static boolean isUnwritten(FilesFacade ff, Path tableTxnSeqDir) {
        final int pathLen = tableTxnSeqDir.size();
        try {
            final LPSZ logPath = tableTxnSeqDir.concat(TXNLOG_FILE_NAME).$();
            return isMissing(ff, logPath) || TableUtils.isZeroFilled(ff, logPath, HEADER_FIELDS_SIZE);
        } finally {
            tableTxnSeqDir.trimTo(pathLen);
        }
    }

    public static long readMaxStructureVersion(FilesFacade ff, Path path) {
        int pathLen = path.size();
        long logFileFd = openExistingTxnLog(ff, path);
        try {
            int formatVersion = ff.readNonNegativeInt(logFileFd, 0);
            if (formatVersion < 0) {
                throw CairoException.critical(0).put("invalid transaction log file: ").put(path).put(", cannot read version at offset 0");
            }

            return switch (formatVersion) {
                case WAL_SEQUENCER_FORMAT_VERSION_V1 -> TableTransactionLogV1.readMaxStructureVersion(logFileFd, ff);
                case WAL_SEQUENCER_FORMAT_VERSION_V2 ->
                        TableTransactionLogV2.readMaxStructureVersion(path.trimTo(pathLen), logFileFd, ff, true);
                default ->
                        throw new UnsupportedOperationException("Unsupported transaction log version: " + formatVersion);
            };
        } finally {
            path.trimTo(pathLen);
            ff.close(logFileFd);
        }
    }

    @Override
    public void close() {
        Throwable failure = null;
        final TableTransactionLogFile logFile = txnLogFile;
        txnLogFile = null;
        failure = Misc.freeBestEffortPreferringError(failure, logFile);
        try {
            txnMetaMem.close(false);
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailurePreferringError(failure, th);
        }
        try {
            txnMetaMemIndex.close(false);
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailurePreferringError(failure, th);
        }
        rootPath.clear();
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Flushes the transaction log files to the device, parts before the header, for the adaptive group commit's
     * batched flush. The metadata change log holds structural changes only, not data commits, and is not part of
     * the per-commit deferred flush, so this method leaves it alone.
     *
     * @param fromTxn the first txn whose part file a log kept in parts flushes too, see
     *                {@link TableTransactionLogFile#fdatasyncTxnLog(long)}
     */
    public void fdatasyncTxnLog(long fromTxn) {
        txnLogFile.fdatasyncTxnLog(fromTxn);
    }

    /**
     * See {@link TableTransactionLogFile#flushOnCleanClose()}. A no-op when the log was not opened.
     */
    public void flushOnCleanClose() {
        if (txnLogFile != null) {
            txnLogFile.flushOnCleanClose();
        }
    }

    public void fullSync() {
        txnMetaMemIndex.sync(false);
        txnMetaMem.sync(false);
        txnLogFile.fullSync();
    }

    public void open(Path path) {
        if (rootPath.size() == 0) {
            assert txnLogFile == null;
            rootPath.put(path);

            txnLogFile = openTxnFile(path, configuration, walDirectoryPolicy, durabilityPolicy, committedTableTxn);
            long maxStructureVersion = txnLogFile.open(path);

            openFiles(path);
            maxMetadataVersion.set(maxStructureVersion);
            long structureAppendOffset = maxStructureVersion * Long.BYTES;
            long txnMetaMemSize = txnMetaMemIndex.getLong(structureAppendOffset);
            txnMetaMemIndex.jumpTo(structureAppendOffset + Long.BYTES);
            txnMetaMem.jumpTo(txnMetaMemSize);
        } else {
            assert Utf8s.equals(path, rootPath);
        }
        lastTxn = txnLogFile.lastTxn();
    }

    public boolean reload(Path path) {
        close();
        open(path);
        return true;
    }

    private static int getFormatVersion(Path path, FilesFacade ff) {
        int pathLen = path.size();
        long logFileFd = openExistingTxnLog(ff, path);
        int formatVersion;
        try {
            formatVersion = ff.readNonNegativeInt(logFileFd, 0);
            if (formatVersion < 0) {
                throw CairoException.critical(0).put("invalid transaction log file: ").put(path).put(", cannot read version at offset 0");
            }
        } finally {
            path.trimTo(pathLen);
            ff.close(logFileFd);
        }
        return formatVersion;
    }

    private static boolean hasNoAppliedTransactions(FilesFacade ff, LPSZ txnPath, boolean canHaveRows) {
        try (TxReader txReader = new TxReader(ff)) {
            // None of the values below depends on the partitioning or the timestamp type.
            txReader.ofRO(txnPath, ColumnType.TIMESTAMP, PartitionBy.NONE);
            return txReader.unsafeLoadAll()
                    && !txReader.unsafeIsLiveAreaTorn()
                    // A header without an offset leads to its own zeros, not to a record.
                    && txReader.getBaseOffset() >= TableUtils.TX_BASE_HEADER_SIZE
                    && txReader.getSeqTxn() == 0
                    // The apply job can leave the first transactions in the lag, and seqTxn at 0.
                    && txReader.getLagTxnCount() == 0
                    && (canHaveRows || (txReader.getRowCount() == 0 && txReader.getLagRowCount() == 0));
        } catch (CairoException | CairoError e) {
            return false;
        }
    }

    // An I/O error answers true.
    private static boolean hasWal(FilesFacade ff, Path tableDir) {
        final int pathLen = tableDir.size();
        try {
            final long findPtr = ff.findFirst(tableDir.$());
            if (findPtr <= 0) {
                return false;
            }
            try {
                do {
                    final long pUtf8NameZ = ff.findName(findPtr);
                    if (isWalName(pUtf8NameZ) && ff.isDirOrSoftLinkDirNoDots(tableDir, pathLen, pUtf8NameZ, ff.findType(findPtr))) {
                        return true;
                    }
                } while (ff.findNext(findPtr) > 0);
                return false;
            } finally {
                ff.findClose(findPtr);
            }
        } catch (CairoException e) {
            return !isMissingErrno(e.getErrno());
        }
    }

    // Not FilesFacade.exists(): that answers false on every error.
    private static boolean isMissing(FilesFacade ff, LPSZ path) {
        return ff.length(path) < 0 && isMissingErrno(ff.errno());
    }

    private static boolean isMissingErrno(int errno) {
        return Files.isErrnoFileDoesNotExist(errno) || (!Os.isWindows() && errno == CairoException.ERRNO_NOT_A_DIRECTORY);
    }

    // A CREATE sizes the file before it writes it.
    private static boolean isTxnUnwritten(FilesFacade ff, LPSZ txnPath) {
        return isMissing(ff, txnPath) || TableUtils.isZeroFilled(ff, txnPath, Long.MAX_VALUE);
    }

    private static boolean isWalName(long pUtf8NameZ) {
        if (!CairoKeywords.isWal(pUtf8NameZ)) {
            return false;
        }
        final long pDigits = pUtf8NameZ + WAL_NAME_BASE.length();
        long p = pDigits;
        while (Unsafe.getByte(p) >= '0' && Unsafe.getByte(p) <= '9') {
            p++;
        }
        return p > pDigits && Unsafe.getByte(p) == 0;
    }

    private static long openFileRO(final FilesFacade ff, final Path path, final String fileName, boolean bypassFdCache) {
        return bypassFdCache ? TableUtils.openRONoCache(ff, path, fileName, LOG) : TableUtils.openRO(ff, path, fileName, LOG);
    }

    private static TableTransactionLogFile openTxnFile(
            Path path,
            CairoConfiguration configuration,
            WalDirectoryPolicy walDirectoryPolicy,
            LocalDurabilityPolicy durabilityPolicy,
            Supplier<long[]> committedTableTxn
    ) {
        int formatVersion = getFormatVersion(path, configuration.getFilesFacade());
        return switch (formatVersion) {
            case WAL_SEQUENCER_FORMAT_VERSION_V1 ->
                    new TableTransactionLogV1(configuration, durabilityPolicy, committedTableTxn);
            case WAL_SEQUENCER_FORMAT_VERSION_V2 ->
                    new TableTransactionLogV2(configuration, -1, walDirectoryPolicy, durabilityPolicy, committedTableTxn);
            default -> throw new UnsupportedOperationException("Unsupported transaction log version: " + formatVersion);
        };
    }

    private void createTxnLogFileInstance() {
        if (txnLogFile == null) {
            if (configuration.getDefaultSeqPartTxnCount() > 0) {
                txnLogFile = new TableTransactionLogV2(configuration, configuration.getDefaultSeqPartTxnCount(), walDirectoryPolicy, durabilityPolicy, committedTableTxn);
            } else {
                txnLogFile = new TableTransactionLogV1(configuration, durabilityPolicy, committedTableTxn);
            }
        } else {
            throw new IllegalStateException("transaction log file already opened");
        }
    }

    @NotNull
    static TableMetadataChangeLog getTableMetadataChangeLog() {
        TableMetadataChangeLogImpl instance = tlStructChangeCursor.get();
        if (instance == null) {
            tlStructChangeCursor.set(instance = new TableMetadataChangeLogImpl());
        }
        return instance;
    }

    /**
     * Opens the log. The open never creates the file: a missing log reports so, rather than coming back as an empty
     * or zero-filled file that then reads as a broken or an empty one.
     */
    static long openExistingTxnLog(FilesFacade ff, Path path) {
        final long fd = ff.openRWExisting(path.concat(TXNLOG_FILE_NAME).$());
        if (fd < 0) {
            final int errno = ff.errno();
            if (Files.isErrnoFileDoesNotExist(errno)) {
                throw CairoException.critical(errno).put("could not open, file does not exist [file=").put(path).put(']');
            }
            throw CairoException.critical(errno).put("could not open read-write [file=").put(path).put(']');
        }
        return fd;
    }

    long addEntry(long structureVersion, int walId, int segmentId, int segmentTxn, long timestamp, long txnMinTimestamp, long txnMaxTimestamp, long txnRowCount) {
        return lastTxn = txnLogFile.addEntry(structureVersion, walId, segmentId, segmentTxn, timestamp, txnMinTimestamp, txnMaxTimestamp, txnRowCount);
    }

    void beginMetadataChangeEntry(long newStructureVersion, MemorySerializer serializer, Object instance, long timestamp) {
        if (newStructureVersion != txnMetaMemIndex.getAppendOffset() / Long.BYTES) {
            if (instance instanceof AlterOperation) {
                throw CairoException.critical(0).put("possible corruption in transaction metadata [table=")
                        .put(((AlterOperation) instance).getTableToken())
                        .put(", offset=").put(txnMetaMemIndex.getAppendOffset())
                        .put(", newVersion=").put(newStructureVersion)
                        .put(']');
            }
            throw CairoException.critical(0).put("possible corruption in transaction metadata [offset=")
                    .put(txnMetaMemIndex.getAppendOffset())
                    .put(", newVersion=").put(newStructureVersion)
                    .put(']');
        }

        txnLogFile.beginMetadataChangeEntry(newStructureVersion, serializer, instance, timestamp);

        txnMetaMem.putInt(0);
        long varMemBegin = txnMetaMem.getAppendOffset();
        serializer.toSink(instance, txnMetaMem);
        int len = (int) (txnMetaMem.getAppendOffset() - varMemBegin);
        txnMetaMem.putInt(varMemBegin - Integer.BYTES, len);
        txnMetaMemIndex.putLong(varMemBegin + len);
    }

    void create(Path path, long tableCreateTimestamp) {
        this.rootPath.put(path);

        createTxnLogFileInstance();
        txnLogFile.create(path, tableCreateTimestamp);

        openFiles(path);

        txnMetaMem.jumpTo(0L);
        txnMetaMem.sync(false); // empty

        txnMetaMemIndex.jumpTo(0L);
        txnMetaMemIndex.putLong(0L); // N + 1, first entry is 0.
        txnMetaMemIndex.sync(false);
    }

    long endMetadataChangeEntry() {
        fullSync();
        Unsafe.storeFence();
        long txn = lastTxn = txnLogFile.endMetadataChangeEntry();
        // endMetadataChangeEntry publishes MAX_TXN after the pre-sync above. Under SYNC and ADAPTIVE flush that
        // commit pointer too; otherwise an acknowledged idle structural ALTER can disappear on a power loss.
        // NOSYNC and ASYNC promise nothing across a power loss.
        // Local commits keep the configured grade, including on a replica.
        if (CommitMode.isPowerLossDurable(configuration.getCommitMode())) {
            txnLogFile.fullSync();
        }
        maxMetadataVersion.incrementAndGet();
        return txn;
    }

    TransactionLogCursor getCursor(long txnLo) {
        return getCursor(txnLo, null);
    }

    TransactionLogCursor getCursor(long txnLo, @Nullable TableSequencerCursorHolder cursorHolder) {
        final Path cursorPath = cursorHolder != null
                ? cursorHolder.getPath(rootPath)
                : Path.getThreadLocal(rootPath);
        return txnLogFile.getCursor(txnLo, cursorPath, cursorHolder);
    }

    long getMaxMetadataVersion() {
        return maxMetadataVersion.get();
    }

    @NotNull
    TableMetadataChangeLog getTableMetadataChangeLog(long structureVersionLo, MemorySerializer serializer) {
        return getTableMetadataChangeLog(structureVersionLo, serializer, null);
    }

    @NotNull
    TableMetadataChangeLog getTableMetadataChangeLog(
            long structureVersionLo,
            MemorySerializer serializer,
            @Nullable TableSequencerCursorHolder cursorHolder
    ) {
        TableMetadataChangeLogImpl cursor;
        final Path cursorPath;
        if (cursorHolder != null) {
            cursor = (TableMetadataChangeLogImpl) cursorHolder.getMetadataChangeLog();
            if (cursor == null) {
                cursor = new TableMetadataChangeLogImpl();
                cursorHolder.setMetadataChangeLog(cursor);
            }
            cursorPath = cursorHolder.getPath(rootPath);
        } else {
            cursor = (TableMetadataChangeLogImpl) getTableMetadataChangeLog();
            cursorPath = Path.getThreadLocal(rootPath);
        }
        cursor.of(
                ff,
                structureVersionLo,
                serializer,
                cursorPath,
                maxMetadataVersion.get(),
                configuration.getBypassWalFdCache()
        );
        return cursor;
    }

    boolean isDropped() {
        return txnLogFile.isDropped();
    }

    long lastTxn() {
        return lastTxn;
    }

    void openFiles(Path path) {
        final int pathLength = path.size();
        openSmallFile(ff, path, pathLength, txnMetaMem, TXNLOG_FILE_NAME_META_VAR, MemoryTag.MMAP_TX_LOG);
        openSmallFile(ff, path, pathLength, txnMetaMemIndex, TXNLOG_FILE_NAME_META_INX, MemoryTag.MMAP_TX_LOG);
    }

    AlterOperation readTableMetadataChangeLog(long structureVersion, MemorySerializer serializer) {
        long txnMetaOffset = txnMetaMemIndex.getLong(structureVersion * Long.BYTES);
        int recordSize = txnMetaMem.getInt(txnMetaOffset);
        if (recordSize < 0 || recordSize > Files.PAGE_SIZE) {
            throw CairoException.critical(0).put("invalid sequencer txn metadata [offset=").put(txnMetaOffset).put(", recordSize=").put(recordSize).put(']');
        }
        txnMetaOffset += Integer.BYTES;
        AlterOperation alterToDeserializeTo = tlAlterOperation.get();
        if (alterToDeserializeTo == null) {
            tlAlterOperation.set(alterToDeserializeTo = new AlterOperation());
        }
        serializer.fromSink(alterToDeserializeTo, txnMetaMem, txnMetaOffset, txnMetaOffset + recordSize);
        txnMetaMem.jumpTo(txnMetaOffset + recordSize);
        return alterToDeserializeTo;
    }

    private static class TableMetadataChangeLogImpl implements TableMetadataChangeLog {
        private final AlterOperation alterOp = new AlterOperation();
        private final MemoryFCRImpl txnMetaMem = new MemoryFCRImpl();
        private FilesFacade ff;
        private MemorySerializer serializer;
        private long txnMetaAddress;
        private long txnMetaOffset;
        private long txnMetaOffsetHi;

        @Override
        public void close() {
            if (txnMetaAddress > 0) {
                ff.munmap(txnMetaAddress, txnMetaOffsetHi, MemoryTag.MMAP_TX_LOG_CURSOR);
                txnMetaAddress = 0;
            }
            txnMetaOffset = 0;
            txnMetaOffsetHi = 0;
        }

        @Override
        public boolean hasNext() {
            return txnMetaOffset < txnMetaOffsetHi;
        }

        @Override
        public TableMetadataChange next() {
            int recordSize = txnMetaMem.getInt(txnMetaOffset);
            if (recordSize < 0 || recordSize > Files.PAGE_SIZE) {
                throw CairoException.critical(0).put("invalid sequencer txn metadata [offset=").put(txnMetaOffset).put(", recordSize=").put(recordSize).put(']');
            }
            txnMetaOffset += Integer.BYTES;
            serializer.fromSink(alterOp, txnMetaMem, txnMetaOffset, txnMetaOffset + recordSize);
            txnMetaOffset += recordSize;
            return alterOp;
        }

        public void of(
                FilesFacade ff,
                long structureVersionLo,
                MemorySerializer serializer,
                @Transient final Path path,
                long maxStructureVersion,
                boolean bypassFdCache
        ) {
            // deallocates current state
            close();

            this.ff = ff;
            this.serializer = serializer;

            long txnMetaFd = -1;
            long txnMetaIndexFd = -1;
            try {
                if (maxStructureVersion > structureVersionLo) {
                    txnMetaFd = openFileRO(ff, path, TXNLOG_FILE_NAME_META_VAR, bypassFdCache);
                    txnMetaIndexFd = openFileRO(ff, path, TXNLOG_FILE_NAME_META_INX, bypassFdCache);
                    txnMetaOffset = ff.readNonNegativeLong(txnMetaIndexFd, structureVersionLo * Long.BYTES);
                    if (txnMetaOffset > -1L) {
                        txnMetaOffsetHi = ff.readNonNegativeLong(txnMetaIndexFd, maxStructureVersion * Long.BYTES);

                        if (txnMetaOffsetHi > txnMetaOffset) {
                            long newAddr = ff.mmap(
                                    txnMetaFd,
                                    txnMetaOffsetHi,
                                    0L,
                                    Files.MAP_RO,
                                    MemoryTag.MMAP_TX_LOG_CURSOR
                            );
                            if (newAddr != FilesFacade.MAP_FAILED) {
                                txnMetaAddress = newAddr;
                                txnMetaMem.of(txnMetaAddress, txnMetaOffsetHi);
                                return;
                            } else {
                                close();
                                throw CairoException.critical(Os.errno())
                                        .put("cannot mmap table transaction log [path=").put(path)
                                        .put(", txnMetaOffsetHi=").put(txnMetaOffsetHi)
                                        .put(']');
                            }
                        }
                    }
                } else {
                    // Set empty. This is not an error, it just means that there are no changes.
                    txnMetaOffset = txnMetaOffsetHi = 0;
                    return;
                }

                throw CairoException.critical(0).put("expected to read table structure changes but there is none saved in the sequencer [structureVersionLo=").put(structureVersionLo).put(']');
            } finally {
                ff.close(txnMetaFd);
                ff.close(txnMetaIndexFd);
            }
        }
    }
}
