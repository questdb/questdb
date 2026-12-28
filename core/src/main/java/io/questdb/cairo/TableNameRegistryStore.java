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

import io.questdb.cairo.view.ViewDefinition;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCMR;
import io.questdb.cairo.vm.api.MemoryMR;
import io.questdb.cairo.wal.seq.TableTransactionLogFile;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.CharSequenceIntHashMap;
import io.questdb.std.Chars;
import io.questdb.std.ConcurrentHashMap;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.Map;

import static io.questdb.cairo.TableUtils.*;
import static io.questdb.cairo.wal.WalUtils.*;
import static io.questdb.std.Files.DT_FILE;
import static io.questdb.std.Files.DT_UNKNOWN;

public class TableNameRegistryStore extends GrowOnlyTableNameRegistryStore {
    private static final Log LOG = LogFactory.getLog(TableNameRegistryStore.class);
    private static final long TABLE_ID_FLAG_DELTA = 1L << 33;
    private static final long TABLE_ID_FLAG_WAL = 1L << 32;
    private final CairoConfiguration configuration;
    private final StringSink nameSink = new StringSink();
    private final TableFlagResolver tableFlagResolver;
    private final MemoryCMR tableNameRoMemory = Vm.getCMRInstance();
    private long lockFd = -1;
    private long longBuffer;

    public TableNameRegistryStore(CairoConfiguration configuration, TableFlagResolver tableFlagResolver) {
        super(configuration.getFilesFacade());
        this.configuration = configuration;
        this.tableFlagResolver = tableFlagResolver;
    }

    public static int findLastTablesFileVersion(FilesFacade ff, Path path, StringSink nameSink) {
        long findPtr = ff.findFirst(path.$());
        if (findPtr == 0) {
            throw CairoException.critical(0).put("database root directory does not exist at ").put(path);
        }
        final int plimit = path.size();
        try {
            int lastVersion = 0;
            do {
                long pUtf8NameZ = ff.findName(findPtr);
                int type = ff.findType(findPtr);
                if (type == DT_FILE || type == DT_UNKNOWN) {
                    nameSink.clear();
                    boolean validUtf8 = Utf8s.utf8ToUtf16Z(pUtf8NameZ, nameSink);
                    assert validUtf8 : "invalid UTF-8 in file name";
                    if (Chars.startsWith(nameSink, TABLE_REGISTRY_NAME_FILE) && nameSink.length() > TABLE_REGISTRY_NAME_FILE.length() + 1) {
                        if (type == DT_UNKNOWN && ff.isDirOrSoftLinkDir(path.trimTo(plimit).concat(nameSink).$())) {
                            continue;
                        }
                        try {
                            int version = Numbers.parseInt(nameSink, TABLE_REGISTRY_NAME_FILE.length() + 1, nameSink.length());
                            if (version > lastVersion) {
                                lastVersion = version;
                            }
                        } catch (NumericException ignore) {
                            // no-op
                        }
                    }
                }
            } while (ff.findNext(findPtr) > 0);
            return lastVersion;
        } finally {
            ff.findClose(findPtr);
            path.trimTo(plimit);
        }
    }

    @Override
    public void close() {
        tableNameRoMemory.close();
        super.close();
        if (lockFd != -1) {
            configuration.getFilesFacade().close(lockFd);
            lockFd = -1;
        }
    }

    public boolean isLocked() {
        return lockFd != -1;
    }

    public boolean lock() {
        if (lockFd != -1) {
            throw CairoException.critical(0).put("table registry already locked");
        }

        // Windows does not allow to lock directories, so we lock a special lock file
        FilesFacade ff = configuration.getFilesFacade();
        LPSZ path = Path.getThreadLocal(configuration.getDbRoot()).concat(TABLE_REGISTRY_NAME_FILE).put(".lock").$();
        if (ff.exists(path)) {
            ff.touch(path);
        }
        lockFd = TableUtils.lock(ff, path);
        return lockFd != -1;
    }

    public boolean reload(
            ConcurrentHashMap<TableToken> tableNameToTokenMap,
            ConcurrentHashMap<ReverseTableMapItem> dirNameToTokenMap,
            @Nullable ConcurrentHashMap<TableModeState> dirNameToModeStateMap,
            @Nullable ObjList<TableToken> convertedTables
    ) {
        boolean consistent = reloadFromTablesFile(tableNameToTokenMap, dirNameToTokenMap, dirNameToModeStateMap, convertedTables);
        reloadFromRootDirectory(tableNameToTokenMap, dirNameToTokenMap, dirNameToModeStateMap);
        return consistent;
    }

    @TestOnly
    public synchronized void resetMemory() {
        if (!isLocked()) {
            if (!lock()) {
                throw CairoException.critical(0).put("table registry is not locked");
            }
        }
        tableNameMemory.close();

        final LPSZ path = Path.getThreadLocal(configuration.getDbRoot()).concat(TABLE_REGISTRY_NAME_FILE).put(".0").$();
        configuration.getFilesFacade().remove(path);

        tableNameMemory.smallFile(configuration.getFilesFacade(), path, MemoryTag.MMAP_DEFAULT);
        tableNameMemory.putLong(Long.BYTES);
    }

    @Override
    public void writeEntry(TableToken tableToken, int operation) {
        writeEntry(tableToken, operation, false);
    }

    @Override
    protected void appendEntry(TableToken tableToken, int operation, boolean isDelta) {
        if (!isLocked()) {
            throw CairoException.critical(0).put("table registry is not locked");
        }
        super.appendEntry(tableToken, operation, isDelta);
    }

    private static boolean isDelta(@Nullable ConcurrentHashMap<TableModeState> dirNameToModeStateMap, TableToken token) {
        if (dirNameToModeStateMap == null) {
            return false;
        }
        final TableModeState state = dirNameToModeStateMap.get(token.getDirName());
        return state != null && state.isDelta();
    }

    private static void putModeState(@Nullable ConcurrentHashMap<TableModeState> dirNameToModeStateMap, CharSequence dirName, boolean isDelta) {
        if (dirNameToModeStateMap != null) {
            dirNameToModeStateMap.put(dirName, isDelta ? TableModeState.DeltaRuns.INSTANCE : TableModeState.WalSegments.INSTANCE);
        }
    }

    private boolean checkWalTableInPendingDropState(TableToken tableToken, FilesFacade ff, Path path, int plimit) {
        if (longBuffer == 0) {
            // lazy init
            longBuffer = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_DEFAULT);
        }

        path.trimTo(plimit).concat(tableToken.getDirName()).concat(SEQ_DIR).concat(META_FILE_NAME);
        long seqMetaFd = ff.openRO(path.$());
        if (seqMetaFd == -1) {
            LOG.error().$("cannot open seq meta file, assume table is being dropped [path=").$(path).I$();
            return true;
        }

        try {
            if (ff.read(seqMetaFd, longBuffer, Long.BYTES, SEQ_META_OFFSET_STRUCTURE_VERSION) == Long.BYTES) {
                long structureVersion = Unsafe.getLong(longBuffer);
                return structureVersion == DROP_TABLE_STRUCTURE_VERSION;
            } else {
                LOG.error().$("cannot read structure version, assume table is being dropped [path=").$(path).I$();
                // cannot read structure version, assume table is being dropped
                return true;
            }
        } finally {
            ff.close(seqMetaFd);
        }
    }

    private void clearRegistryToReloadFromFileSystem(
            ConcurrentHashMap<TableToken> tableNameToTableTokenMap,
            ConcurrentHashMap<ReverseTableMapItem> dirNameToTableTokenMap,
            @Nullable ConcurrentHashMap<TableModeState> dirNameToModeStateMap,
            int lastFileVersion,
            String errorTableName,
            String errorDirName,
            TableToken conflictTableToken
    ) {
        LOG.critical().$("duplicate table dir to name mapping found [tableName=").$safe(errorTableName)
                .$(", dirName1=").$(conflictTableToken.getDirNameUtf8())
                .$(", dirName2=").$safe(errorDirName)
                .I$();
        dumpTableRegistry(lastFileVersion);
        if (isLocked()) {
            // Reset existing registry to empty state
            tableNameMemory.putLong(0, Long.BYTES);
            tableNameMemory.jumpTo(Long.BYTES);
        }
        tableNameToTableTokenMap.clear();
        dirNameToTableTokenMap.clear();
        if (dirNameToModeStateMap != null) {
            dirNameToModeStateMap.clear();
        }
    }

    private boolean compactTableNameFile(
            Map<CharSequence, TableToken> nameTableTokenMap,
            Map<CharSequence, ReverseTableMapItem> reverseNameMap,
            @Nullable ConcurrentHashMap<TableModeState> dirNameToModeStateMap,
            ObjHashSet<TableToken> unverifiedLegacyTokens,
            int lastFileVersion,
            FilesFacade ff,
            Path path
    ) {
        final int pathRootLen = path.size();
        long currentOffset = tableNameMemory.getAppendOffset();
        try {
            path.concat(TABLE_REGISTRY_NAME_FILE).putAscii(".tmp");
            tableNameMemory.close(false);
            tableNameMemory.smallFile(ff, path.$(), MemoryTag.MMAP_DEFAULT);
            tableNameMemory.jumpTo(0);
            tableNameMemory.putLong(Long.BYTES);

            // Save tables not fully deleted yet to complete the deletion.
            for (ReverseTableMapItem reverseMapItem : reverseNameMap.values()) {
                if (reverseMapItem.isDropped()) {
                    final TableToken dropped = reverseMapItem.getToken();
                    writeEntry(dropped, OPERATION_ADD, isDelta(dirNameToModeStateMap, dropped));
                    writeEntry(dropped, OPERATION_REMOVE, false);
                }
            }

            for (TableToken token : nameTableTokenMap.values()) {
                writeEntry(token, OPERATION_ADD, isDelta(dirNameToModeStateMap, token));
                if (unverifiedLegacyTokens.contains(token)) {
                    // Zero flags keep the entry legacy.
                    tableNameMemory.putLong(tableNameMemory.getAppendOffset() - TABLE_NAME_ENTRY_RESERVED_LONGS * Long.BYTES, 0L);
                }
            }

            tableNameMemory.sync(false);
            final long newAppendOffset = tableNameMemory.getAppendOffset();
            tableNameMemory.close();

            // Readers switch to the next version as soon as the rename succeeds.
            LPSZ path2 = Path.getThreadLocal2(configuration.getDbRoot())
                    .concat(TABLE_REGISTRY_NAME_FILE).put('.').put(lastFileVersion + 1).$();
            // renameDurable, not rename: the fsyncDirDurable below is what publishes this new name, and it is a
            // no-op on a restricted (Windows) file system, where the durable rename is the barrier.
            if (ff.renameDurable(path.$(), path2) == Files.FILES_RENAME_OK) {
                lastFileVersion++;
                currentOffset = newAppendOffset;
                LOG.info().$("compacted tables file [path=").$(path2).I$();
                // The rename above and the unlink below are two namespace changes in one directory, and neither is
                // durable until the directory is fsynced, so a power loss between them may persist the unlink and
                // lose the new version's entry, leaving no registry file. Every name resolves through the registry,
                // and the directory-scan fallback cannot tell a dropped but unpurged table from a live one, so
                // dropped tables would come back. Fsync the db root first, so at least one version is durable.
                // Fail-stop (see TableUtils.fsyncDirDurable): without this barrier the unlink must not run.
                TableUtils.fsyncDirDurable(ff, path.trimTo(pathRootLen).$());
                // best effort to remove old files, but we don't care if it fails
                path.trimTo(pathRootLen).concat(TABLE_REGISTRY_NAME_FILE).putAscii('.').put(lastFileVersion - 1);
                ff.removeQuiet(path.$());
                return true;
            }
            // Not critical, if rename fails, compaction will be done next time
            LOG.error().$("could not rename tables file, tables file will not be compacted [from=").$(path)
                    .$(", to=").$(path2).I$();
            return false;
        } finally {
            // A failed write or sync must never leave subsequent DDL appending to .tmp.
            try {
                tableNameMemory.close(false);
            } finally {
                path.trimTo(pathRootLen).concat(TABLE_REGISTRY_NAME_FILE).putAscii('.').put(lastFileVersion);
                tableNameMemory.smallFile(ff, path.$(), MemoryTag.MMAP_DEFAULT);
                tableNameMemory.jumpTo(currentOffset);
            }
        }
    }

    private void dumpTableRegistry(int lastFileVersion) {
        MemoryMR memory = isLocked() ? tableNameMemory : tableNameRoMemory;
        long mapMem = memory.getLong(0);
        long currentOffset = Long.BYTES;

        LOG.advisoryW().$("dumping table registry [file=").$(TABLE_REGISTRY_NAME_FILE).$('.').$(lastFileVersion)
                .$(", size=").$(mapMem).I$();

        while (currentOffset < mapMem) {
            int operation = memory.getInt(currentOffset);
            currentOffset += Integer.BYTES;
            String tableName = Chars.toString(memory.getStrA(currentOffset));
            currentOffset += Vm.getStorageLength(tableName);
            String dirName = Chars.toString(memory.getStrA(currentOffset));
            currentOffset += Vm.getStorageLength(dirName);
            int tableId = memory.getInt(currentOffset);
            currentOffset += Integer.BYTES;
            int tableType = memory.getInt(currentOffset);
            currentOffset += Integer.BYTES;

            LOG.advisoryW().$("operation=").$(operation == OPERATION_ADD ? "add (" : "remove (").$(operation)
                    .$("), tableName=").$safe(tableName)
                    .$(", dirName=").$safe(dirName)
                    .$(", tableId=").$(tableId)
                    .$(", tableType=").$(tableType)
                    .$(']').$();

            if (operation == OPERATION_ADD) {
                currentOffset += TABLE_NAME_ENTRY_RESERVED_LONGS * Long.BYTES;
            }
        }
        LOG.advisoryW().$("table registry dump complete").$();
    }

    private int findLastTablesFileVersion(FilesFacade ff, Path path) {
        return findLastTablesFileVersion(ff, path, nameSink);
    }

    private boolean isDroppedDeltaTable(Path path, int plimit, CharSequence dirName, FilesFacade ff) {
        final long fd = ff.openRO(path.trimTo(plimit).concat(dirName).concat(SEQ_DIR).concat(TXNLOG_FILE_NAME).$());
        if (fd < 0) {
            return false;
        }
        try {
            return ff.readNonNegativeLong(fd, TableTransactionLogFile.PACK_START_TXN_OFFSET_64) > 0;
        } finally {
            ff.close(fd);
        }
    }

    // The low 32 bits hold the table ID; the high bits hold WAL and Delta flags.
    private long readTableIdAndFlags(Path path, CharSequence dirName, FilesFacade ff) {
        path.of(configuration.getDbRoot()).concat(dirName);
        int pathLen = path.size();
        path.concat(META_FILE_NAME);
        long fd = ff.openRO(path.$());
        if (fd < 1) {
            // check if it is a view
            path.trimTo(pathLen).concat(ViewDefinition.VIEW_DEFINITION_FILE_NAME);
            if (ff.exists(path.$())) {
                return Integer.toUnsignedLong(getTableIdFromTableDir(dirName)) | TABLE_ID_FLAG_WAL;
            }
            return 0;
        }

        try {
            int tableId = ff.readNonNegativeInt(fd, TableUtils.META_OFFSET_TABLE_ID);
            if (tableId < 0) {
                LOG.error().$("cannot read table id from metadata file [path=").$(path).I$();
                return 0;
            }
            byte isWal = (byte) (ff.readNonNegativeInt(fd, TableUtils.META_OFFSET_WAL_ENABLED) & 0xFF);
            int version = ff.readNonNegativeInt(fd, TableUtils.META_OFFSET_VERSION);
            boolean isDelta = version == META_FORMAT_VERSION_DELTA;
            if (isDelta) {
                if (ff.readNonNegativeInt(fd, META_OFFSET_WRITE_MODE) != TableWriteMode.DELTA_RUNS
                        || isWal == 0
                        || !PartitionBy.isPartitioned(ff.readNonNegativeInt(fd, META_OFFSET_PARTITION_BY))
                        || ff.readNonNegativeInt(fd, META_OFFSET_TIMESTAMP_INDEX) < 0) {
                    LOG.advisoryW().$("invalid Delta table metadata during registry scan, deferring refusal to table open [path=").$(path).I$();
                    isDelta = false;
                }
            } else if (version > ColumnType.MAX_STORAGE_VERSION || version < 0) {
                LOG.advisoryW().$("unknown metadata version during registry scan, deferring refusal to table open [path=").$(path)
                        .$(", version=").$(version).I$();
            }
            return tableId | (isWal != 0 ? TABLE_ID_FLAG_WAL : 0) | (isDelta ? TABLE_ID_FLAG_DELTA : 0);
        } finally {
            ff.close(fd);
        }
    }

    private void reloadFromRootDirectory(
            ConcurrentHashMap<TableToken> tableNameToTableTokenMap,
            ConcurrentHashMap<ReverseTableMapItem> dirNameToTableTokenMap,
            @Nullable ConcurrentHashMap<TableModeState> dirNameToModeStateMap
    ) {
        Path path = Path.getThreadLocal(configuration.getDbRoot());
        int plimit = path.size();
        FilesFacade ff = configuration.getFilesFacade();
        long findPtr = ff.findFirst(path.$());
        try {
            Utf8StringSink dirNameSink = Misc.getThreadLocalUtf8Sink();
            do {
                if (ff.isDirOrSoftLinkDirNoDots(path, plimit, ff.findName(findPtr), ff.findType(findPtr), dirNameSink)) {
                    String dirName = Utf8s.toString(dirNameSink);
                    if (
                            !dirNameToTableTokenMap.containsKey(dirName)
                                    && TableUtils.exists(ff, path, configuration.getDbRoot(), dirNameSink) == TableUtils.TABLE_EXISTS
                    ) {
                        int tableId;
                        boolean isWalTable;
                        boolean isDeltaTable;
                        String tableName;

                        try {
                            long tableIdAndFlags = readTableIdAndFlags(path, dirName, ff);
                            tableId = (int) tableIdAndFlags;
                            isWalTable = (tableIdAndFlags & TABLE_ID_FLAG_WAL) != 0;
                            isDeltaTable = (tableIdAndFlags & TABLE_ID_FLAG_DELTA) != 0;
                            tableName = TableUtils.readTableName(path.of(configuration.getDbRoot()).concat(dirNameSink), plimit, tableNameRoMemory, ff);
                        } catch (CairoException e) {
                            if (e.isFileCannotRead()) {
                                // table is being removed.
                                continue;
                            } else {
                                throw e;
                            }
                        } finally {
                            tableNameRoMemory.close();
                        }

                        if (tableName == null) {
                            LOG.info().$("could not read table name, table will use directory name [dirName=").$(dirNameSink).I$();
                            tableName = Chars.toString(TableUtils.getTableNameFromDirName(dirName));
                        }

                        if (tableId > -1L) {
                            boolean isProtected = tableFlagResolver.isProtected(tableName);
                            boolean isSystem = tableFlagResolver.isSystem(tableName);
                            boolean isPublic = tableFlagResolver.isPublic(tableName);
                            TableToken.Type type = isLiveViewDefinitionFileExists(configuration, path, dirName) ? TableToken.Type.LIVE_VIEW
                                    : isMatViewDefinitionFileExists(configuration, path, dirName) ? TableToken.Type.MAT_VIEW
                                      : isViewDefinitionFileExists(configuration, path, dirName) ? TableToken.Type.VIEW
                                        : TableToken.Type.TABLE;
                            boolean isWal = isWalTable || type.isImplicitlyWal();
                            String dbLogName = configuration.getDbLogName();
                            TableToken token = new TableToken(tableName, dirName, dbLogName, tableId, type, isWal, isSystem, isProtected, isPublic);
                            boolean isEffectiveDelta = false;
                            if (isDeltaTable) {
                                if (type == TableToken.Type.TABLE && isWal) {
                                    isEffectiveDelta = true;
                                } else {
                                    LOG.advisoryW().$("ignoring delta write mode on non-WAL or non-table entry [dirName=").$(dirNameSink)
                                            .$(", type=").$(type)
                                            .$(", isWal=").$(isWal).I$();
                                }
                            }
                            TableToken existingTableToken = tableNameToTableTokenMap.get(tableName);

                            if (existingTableToken != null) {
                                // One of the tables can be in pending drop state.
                                if (!resolveTableNameConflict(tableNameToTableTokenMap, dirNameToTableTokenMap, dirNameToModeStateMap, token, isEffectiveDelta, existingTableToken, ff, path, plimit)) {
                                    // evaluate before acquiring the log ring slot: conflict resolution may have
                                    // removed the mapping, and a throwing argument would leak the slot
                                    TableToken conflictingToken = tableNameToTableTokenMap.get(tableName);
                                    if (conflictingToken == null) {
                                        conflictingToken = existingTableToken;
                                    }
                                    LOG.critical().$("duplicate table name found, table will not be available [dirName=").$(dirNameSink)
                                            .$(", name=").$safe(tableName)
                                            .$(", existingTableDir=")
                                            .$(conflictingToken.getDirNameUtf8())
                                            .I$();
                                }
                                continue;
                            }

                            putModeState(dirNameToModeStateMap, dirName, isEffectiveDelta);
                            tableNameToTableTokenMap.put(tableName, token);
                            dirNameToTableTokenMap.put(dirName, ReverseTableMapItem.of(token));
                        }
                    }
                }
            } while (ff.findNext(findPtr) > 0);
        } finally {
            ff.findClose(findPtr);
            if (longBuffer != 0) {
                longBuffer = Unsafe.free(longBuffer, Long.BYTES, MemoryTag.NATIVE_DEFAULT);
            }
        }
    }

    private boolean reloadFromTablesFile(
            ConcurrentHashMap<TableToken> tableNameToTableTokenMap,
            ConcurrentHashMap<ReverseTableMapItem> dirNameToTableTokenMap,
            @Nullable ConcurrentHashMap<TableModeState> dirNameToModeStateMap,
            @Nullable ObjList<TableToken> convertedTables
    ) {
        int lastFileVersion;
        FilesFacade ff = configuration.getFilesFacade();
        Path path = Path.getThreadLocal(configuration.getDbRoot());
        int plimit = path.size();

        MemoryMR memory = isLocked() ? tableNameMemory : tableNameRoMemory;
        do {
            lastFileVersion = findLastTablesFileVersion(ff, path.trimTo(plimit));
            path.trimTo(plimit).concat(TABLE_REGISTRY_NAME_FILE).putAscii('.').put(lastFileVersion).$();
            try {
                memory.smallFile(ff, path.$(), MemoryTag.MMAP_DEFAULT);
                LOG.info()
                        .$("reloading tables file [path=").$(path)
                        .$(", threadId=").$(Thread.currentThread().threadId())
                        .I$();
                if (memory.size() >= 2 * Long.BYTES) {
                    break;
                }
            } catch (CairoException e) {
                if (!isLocked()) {
                    tableNameRoMemory.close();
                    if (e.isFileCannotRead()) {
                        if (lastFileVersion == 0) {
                            // This is RO mode and file and tables.d.0 does not exist.
                            return false;
                        } else {
                            // This is RO mode and file we want to read was just swapped to new one by the RW instance.
                            continue;
                        }
                    }
                }
                throw e;
            }
        } while (true);

        try {
            long mapMem = memory.getLong(0);
            long currentOffset = Long.BYTES;
            memory.extend(mapMem);
            int forceCompact = Integer.MAX_VALUE / 2;

            int tableToCompact = 0;
            ObjList<TableToken> legacyWalTokens = new ObjList<>();
            // Per-dirName mode seen in non-zero ADD flags: -1 (absent) unknown, 0 non-delta, 1 delta.
            CharSequenceIntHashMap tableModeByDirName = new CharSequenceIntHashMap();
            while (currentOffset < mapMem) {
                int operation = memory.getInt(currentOffset);
                currentOffset += Integer.BYTES;
                String tableName = Chars.toString(memory.getStrA(currentOffset));
                currentOffset += Vm.getStorageLength(tableName);
                String dirName = Chars.toString(memory.getStrA(currentOffset));
                currentOffset += Vm.getStorageLength(dirName);
                int tableId = memory.getInt(currentOffset);
                currentOffset += Integer.BYTES;
                int tableType = memory.getInt(currentOffset);
                currentOffset += Integer.BYTES;

                if (operation == OPERATION_REMOVE) {
                    // Release the logical name only if it still resolves to THIS dropped dir. A table rebase
                    // (ALTER TABLE ... REBASE WAL) logs DROP(oldDir) before ADD(newDir) under the SAME logical
                    // name (rebaseWalTable0 calls dropTable then registerName). A clean full replay therefore
                    // sees DROP(oldDir) while the name still maps to oldDir and releases it correctly; but if a
                    // reload observes the name already repointed to a different live dir (records split across an
                    // incremental reload, or a recreate under the same name), an unconditional remove(tableName)
                    // here would clobber that live dir's mapping and leave the forward/reverse maps inconsistent
                    // (reloadFromRootDirectory then skips the dir because it is already in the reverse map, so
                    // the name is never restored).
                    TableToken token = tableNameToTableTokenMap.get(tableName);
                    if (token != null && Chars.equals(token.getDirName(), dirName)) {
                        tableNameToTableTokenMap.remove(tableName);
                    } else {
                        token = null;
                    }
                    if (!ff.exists(path.trimTo(plimit).concat(dirName).$())) {
                        // table already fully removed
                        tableToCompact++;
                        dirNameToTableTokenMap.remove(dirName);
                        if (dirNameToModeStateMap != null) {
                            dirNameToModeStateMap.remove(dirName);
                        }
                    } else {
                        if (token == null) {
                            boolean isProtected = tableFlagResolver.isProtected(tableName);
                            boolean isSystem = tableFlagResolver.isSystem(tableName);
                            boolean isPublic = tableFlagResolver.isPublic(tableName);
                            TableToken.Type type = tableTypeOf(tableType);
                            boolean isWal = tableType == TABLE_TYPE_WAL || type.isImplicitlyWal();
                            String dbLogName = configuration.getDbLogName();
                            token = new TableToken(tableName, dirName, dbLogName, tableId, type, isWal, isSystem, isProtected, isPublic);
                        }
                        final int recordedMode = tableModeByDirName.get(dirName);
                        if (tableType == TABLE_TYPE_WAL
                                && token.isWal()
                                && token.getType() == TableToken.Type.TABLE
                                && (recordedMode == 1
                                || (recordedMode == CharSequenceIntHashMap.NO_ENTRY_VALUE && isDroppedDeltaTable(path, plimit, dirName, ff)))) {
                            putModeState(dirNameToModeStateMap, dirName, true);
                        }
                        dirNameToTableTokenMap.put(dirName, ReverseTableMapItem.ofDropped(token));
                    }
                } else {
                    assert operation == OPERATION_ADD;
                    long flags = memory.getLong(currentOffset);
                    if (flags != 0 && ((flags & ~TABLE_NAME_ENTRY_FLAG_DELTA) != TABLE_NAME_ENTRY_FLAGS_VERSION
                            || ((flags & TABLE_NAME_ENTRY_FLAG_DELTA) != 0 && tableType != TABLE_TYPE_WAL))) {
                        throw CairoException.critical(0).put("invalid table registry flags [table=").put(tableName).put(", flags=").put(flags).put(']');
                    }
                    final boolean isDelta = (flags & TABLE_NAME_ENTRY_FLAG_DELTA) != 0;
                    if (flags != 0) {
                        tableModeByDirName.put(dirName, isDelta ? 1 : 0);
                    }
                    if (TableUtils.exists(ff, path, configuration.getDbRoot(), dirName) != TABLE_EXISTS) {
                        // This can be BAU, remove record will follow
                        tableToCompact++;
                    } else {
                        final TableToken existing = tableNameToTableTokenMap.get(tableName);
                        if (existing != null) {
                            clearRegistryToReloadFromFileSystem(
                                    tableNameToTableTokenMap,
                                    dirNameToTableTokenMap,
                                    dirNameToModeStateMap,
                                    lastFileVersion,
                                    tableName,
                                    dirName,
                                    existing
                            );
                            return false;
                        }

                        boolean isProtected = tableFlagResolver.isProtected(tableName);
                        boolean isSystem = tableFlagResolver.isSystem(tableName);
                        boolean isPublic = tableFlagResolver.isPublic(tableName);
                        TableToken.Type type = tableTypeOf(tableType);
                        boolean isWal = tableType == TABLE_TYPE_WAL || type.isImplicitlyWal();
                        String dbLogName = configuration.getDbLogName();
                        TableToken token = new TableToken(tableName, dirName, dbLogName, tableId, type, isWal, isSystem, isProtected, isPublic);
                        if (flags == 0) {
                            if (tableType == TABLE_TYPE_WAL) {
                                legacyWalTokens.add(token);
                            }
                            tableToCompact = forceCompact;
                        }
                        putModeState(dirNameToModeStateMap, token.getDirName(), isDelta);
                        tableNameToTableTokenMap.put(tableName, token);
                        if (!Chars.startsWith(token.getDirName(), token.getTableName())) {
                            // This table is renamed, log system to real table name mapping
                            LOG.debug().$("table dir name does not match logical name [table=").$safe(tableName).$(", dirName=").$safe(dirName).I$();
                        }
                        dirNameToTableTokenMap.put(token.getDirName(), ReverseTableMapItem.of(token));
                    }
                    currentOffset += TABLE_NAME_ENTRY_RESERVED_LONGS * Long.BYTES;
                }
            }

            if (isLocked()) {
                tableNameMemory.jumpTo(currentOffset);
                if (convertedTables != null) {
                    for (int i = 0, n = convertedTables.size(); i < n; i++) {
                        final TableToken token = convertedTables.get(i);
                        final TableToken existing = tableNameToTableTokenMap.get(token.getTableName());

                        if (existing != null && !Chars.equals(existing.getDirName(), token.getDirName())) {
                            // Table with different directory already exists pointing to the same name
                            clearRegistryToReloadFromFileSystem(
                                    tableNameToTableTokenMap,
                                    dirNameToTableTokenMap,
                                    dirNameToModeStateMap,
                                    lastFileVersion,
                                    token.getTableName(),
                                    token.getDirName(),
                                    existing
                            );
                            return false;
                        }

                        if (token.isWal()) {
                            putModeState(dirNameToModeStateMap, token.getDirName(), false);
                            tableNameToTableTokenMap.put(token.getTableName(), token);
                            dirNameToTableTokenMap.put(token.getDirName(), ReverseTableMapItem.of(token));
                        } else {
                            tableNameToTableTokenMap.remove(token.getTableName());
                            dirNameToTableTokenMap.remove(token.getDirName());
                            if (dirNameToModeStateMap != null) {
                                dirNameToModeStateMap.remove(token.getDirName());
                            }
                        }

                        // Force the compaction
                        tableToCompact = forceCompact;
                    }
                }
            }

            // Legacy entries (including files compacted by older binaries) have no write mode.
            // Rebuild only live entries after replay: historical DROP records may have no _meta left.
            final ObjHashSet<TableToken> unverifiedLegacyTokens = new ObjHashSet<>();
            for (int i = 0, n = legacyWalTokens.size(); i < n; i++) {
                TableToken token = legacyWalTokens.getQuick(i);
                if (tableNameToTableTokenMap.get(token.getTableName()) == token) {
                    final long tableIdAndFlags;
                    try {
                        tableIdAndFlags = readTableIdAndFlags(path, token.getDirName(), ff);
                    } catch (CairoException e) {
                        // Unreadable or unknown-version _meta on a legacy entry must not take the whole
                        // server down on upgrade; keep the WAL mode and leave the entry unverified so a
                        // subsequent reload after _meta repair re-inspects the table.
                        unverifiedLegacyTokens.add(token);
                        LOG.advisoryW().$("cannot inspect legacy table metadata during registry reload, keeping WAL token [table=")
                                .$safe(token.getTableName()).$(", dirName=").$safe(token.getDirName())
                                .$(", error=").$safe(e.getFlyweightMessage()).I$();
                        continue;
                    }
                    final int tableId = (int) tableIdAndFlags;
                    if (tableId <= 0) {
                        // Missing, short, or zeroed _meta (e.g. crash during _meta swap or NOSYNC power loss):
                        // keep the legacy WAL mode and leave the entry unverified so next reload re-inspects _meta.
                        unverifiedLegacyTokens.add(token);
                        LOG.advisoryW().$("missing or unreadable legacy table metadata during registry reload, keeping WAL token [table=")
                                .$safe(token.getTableName()).$(", dirName=").$safe(token.getDirName()).I$();
                        continue;
                    }
                    if (tableId != token.getTableId()) {
                        // The _meta belongs to another table: keep the legacy WAL mode and leave the entry unverified, as above.
                        unverifiedLegacyTokens.add(token);
                        LOG.advisoryW().$("legacy table metadata table id mismatch during registry reload, keeping WAL token [table=")
                                .$safe(token.getTableName()).$(", dirName=").$safe(token.getDirName())
                                .$(", registryTableId=").$(token.getTableId()).$(", metaTableId=").$(tableId).I$();
                        continue;
                    }
                    // A legacy WAL-to-BYPASS conversion may already have changed the WAL bit;
                    // TableConverter reconciles that separately. Only recover the Delta mode here.
                    if ((tableIdAndFlags & TABLE_ID_FLAG_DELTA) != 0) {
                        putModeState(dirNameToModeStateMap, token.getDirName(), true);
                    }
                }
            }

            if (isLocked()) {
                final int tableRegistryCompactionThreshold = configuration.getTableRegistryCompactionThreshold();
                // Only the compaction saves a table's WAL conversion, so an unverified entry must not prevent that one.
                final boolean isCompactionAllowed = unverifiedLegacyTokens.size() == 0 || (convertedTables != null && convertedTables.size() > 0);
                if (isCompactionAllowed
                        && ((tableRegistryCompactionThreshold > -1 && tableToCompact > tableRegistryCompactionThreshold) || tableToCompact >= forceCompact)) {
                    path.trimTo(plimit);
                    LOG.info().$("compacting tables file").$();
                    compactTableNameFile(tableNameToTableTokenMap, dirNameToTableTokenMap, dirNameToModeStateMap, unverifiedLegacyTokens, lastFileVersion, ff, path);
                } else {
                    tableNameMemory.jumpTo(currentOffset);
                }
            }
            return true;
        } finally {
            if (!isLocked()) {
                tableNameRoMemory.close();
            }
        }
    }

    private boolean resolveTableNameConflict(
            ConcurrentHashMap<TableToken> tableNameToTableTokenMap,
            ConcurrentHashMap<ReverseTableMapItem> dirNameToTableTokenMap,
            @Nullable ConcurrentHashMap<TableModeState> dirNameToModeStateMap,
            TableToken newToken,
            boolean isNewDelta,
            TableToken existingTableToken,
            FilesFacade ff,
            Path path,
            int plimit
    ) {
        boolean existingDropped = false;
        boolean newDropped = false;

        if (existingTableToken.isWal()) {
            existingDropped = checkWalTableInPendingDropState(existingTableToken, ff, path, plimit);
        }

        if (!existingDropped) {
            // Check if new table is dropped
            if (newToken.isWal()) {
                newDropped = checkWalTableInPendingDropState(newToken, ff, path, plimit);
            }
        } else {
            // existing table token table is partially dropped
            tableNameToTableTokenMap.remove(existingTableToken.getTableName());
            dirNameToTableTokenMap.remove(existingTableToken.getDirName());

            // mark existing as pending dropped
            dirNameToTableTokenMap.put(existingTableToken.getDirName(), ReverseTableMapItem.ofDropped(existingTableToken));

            // add new table
            putModeState(dirNameToModeStateMap, newToken.getDirName(), isNewDelta);
            tableNameToTableTokenMap.put(newToken.getTableName(), newToken);
            dirNameToTableTokenMap.put(newToken.getDirName(), ReverseTableMapItem.of(newToken));

            return true;
        }

        // don't add new table to registry
        return newDropped;
    }
}
