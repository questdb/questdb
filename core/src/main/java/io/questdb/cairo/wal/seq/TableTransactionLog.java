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

import io.questdb.cairo.BinaryAlterSerializer;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.MemorySerializer;
import io.questdb.cairo.TableUtils;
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
    private volatile TableTransactionLogFile txnLogFile;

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
     * Opens the metadata changes kept in a sequencer directory that no sequencer of this node holds, such as a
     * copy of another node's table definition: the changes from structure version 0 up to
     * {@code structureVersionHi}, which the caller takes from that table's transaction log, as the directory may
     * hold changes that were never committed. The caller closes the returned log.
     *
     * @param seqDirPath the directory holding the {@code _txnlog.meta.i} and {@code _txnlog.meta.d} files
     */
    public static TableMetadataChangeLog openMetadataChangeLog(FilesFacade ff, Path seqDirPath, long structureVersionHi) {
        final TableMetadataChangeLogImpl changeLog = new TableMetadataChangeLogImpl();
        try {
            changeLog.of(ff, 0, new BinaryAlterSerializer(), seqDirPath, structureVersionHi, false);
        } catch (Throwable th) {
            changeLog.close();
            throw th;
        }
        return changeLog;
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
        txnLogFile = Misc.free(txnLogFile);
        txnMetaMem.close(false);
        txnMetaMemIndex.close(false);
        rootPath.clear();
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
            final int pathLen = path.size();
            try {
                rootPath.put(path);

                txnLogFile = openTxnFile(path, configuration, walDirectoryPolicy, durabilityPolicy, committedTableTxn);
                long maxStructureVersion = txnLogFile.open(path);

                if (maxStructureVersion < 0 || maxStructureVersion > (Long.MAX_VALUE / Long.BYTES) - 1) {
                    throw CairoException.critical(0)
                            .put("corrupt transaction metadata index [path=").put(path)
                            .put(", maxStructureVersion=").put(maxStructureVersion)
                            .put(']');
                }

                // Validate _txnlog.meta.i and _txnlog.meta.d existence and sizes before calling
                // openSmallFile (which maps RW and extends missing/0-byte files to a page of zeros).
                final long structureAppendOffset = maxStructureVersion * Long.BYTES;
                final long requiredIndexSize = structureAppendOffset + Long.BYTES;
                path.concat(TXNLOG_FILE_NAME_META_INX);
                final boolean metaInxExists = ff.exists(path.$());
                final int metaInxErrno = metaInxExists ? 0 : ff.errno();
                final long indexFileLen = metaInxExists ? ff.length(path.$()) : -1L;
                path.trimTo(pathLen);

                path.concat(TXNLOG_FILE_NAME_META_VAR);
                final boolean metaVarExists = ff.exists(path.$());
                final int metaVarErrno = metaVarExists ? 0 : ff.errno();
                final long metaFileLen = metaVarExists ? ff.length(path.$()) : -1L;
                path.trimTo(pathLen);

                if (maxStructureVersion == 0 && !metaInxExists && !metaVarExists) {
                    // Freshly seeded structureVersion == 0 sequencer directories (for example,
                    // remote table seeds that strip untrusted source change logs) legitimately
                    // omit both files; initialize clean empty metadata change log files.
                    openFiles(path);
                    txnMetaMem.jumpTo(0L);
                    txnMetaMem.sync(false);
                    txnMetaMemIndex.jumpTo(0L);
                    txnMetaMemIndex.putLong(0L);
                    txnMetaMemIndex.sync(false);
                    maxMetadataVersion.set(0L);
                } else {
                    if (!metaInxExists) {
                        throw CairoException.critical(metaInxErrno)
                                .put("missing transaction metadata index [path=").put(path)
                                .put(", maxStructureVersion=").put(maxStructureVersion)
                                .put(']');
                    }
                    if (indexFileLen < requiredIndexSize) {
                        throw CairoException.critical(0)
                                .put("corrupt transaction metadata index [path=").put(path)
                                .put(", maxStructureVersion=").put(maxStructureVersion)
                                .put(", indexSize=").put(indexFileLen)
                                .put(']');
                    }
                    if (!metaVarExists) {
                        throw CairoException.critical(metaVarErrno)
                                .put("missing transaction metadata file [path=").put(path)
                                .put(", maxStructureVersion=").put(maxStructureVersion)
                                .put(']');
                    }
                    if (metaFileLen < 0) {
                        throw CairoException.critical(0)
                                .put("corrupt transaction metadata file [path=").put(path)
                                .put(", maxStructureVersion=").put(maxStructureVersion)
                                .put(", metaSize=").put(metaFileLen)
                                .put(']');
                    }

                    // _txnlog.meta.i is verified to exist with indexFileLen >= 8, so openSmallFile maps
                    // it directly without creating or extending the file, and opens it exactly once.
                    openSmallFile(ff, path, pathLen, txnMetaMemIndex, TXNLOG_FILE_NAME_META_INX, MemoryTag.MMAP_TX_LOG);
                    final long txnMetaMemSize = txnMetaMemIndex.getLong(structureAppendOffset);
                    if (txnMetaMemSize < 0
                            || txnMetaMemSize > metaFileLen
                            || (maxStructureVersion > 0 && txnMetaMemSize == 0)) {
                        throw CairoException.critical(0)
                                .put("corrupt transaction metadata offset [path=").put(path)
                                .put(", maxStructureVersion=").put(maxStructureVersion)
                                .put(", txnMetaMemSize=").put(txnMetaMemSize)
                                .put(", metaSize=").put(metaFileLen)
                                .put(']');
                    }

                    openSmallFile(ff, path, pathLen, txnMetaMem, TXNLOG_FILE_NAME_META_VAR, MemoryTag.MMAP_TX_LOG);
                    maxMetadataVersion.set(maxStructureVersion);
                    txnMetaMemIndex.jumpTo(requiredIndexSize);
                    txnMetaMem.jumpTo(txnMetaMemSize);
                }
            } catch (Throwable th) {
                path.trimTo(pathLen);
                close();
                throw th;
            }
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

    int getPartTransactionCount() {
        final TableTransactionLogFile file = this.txnLogFile;
        return file != null ? file.getPartTransactionCount() : 0;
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
