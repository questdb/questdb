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

import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryMARW;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.str.Path;

import java.io.Closeable;

import static io.questdb.cairo.TableUtils.*;
import static io.questdb.cairo.wal.WalUtils.TABLE_REGISTRY_NAME_FILE;

public class GrowOnlyTableNameRegistryStore implements Closeable {
    public static final int OPERATION_ADD = 0;
    public static final int OPERATION_REMOVE = -1;
    protected static final long TABLE_NAME_ENTRY_FLAG_DELTA = 1;
    // A nonzero version marker distinguishes a known WAL mode from legacy reserved zeroes.
    // Older binaries can discard these flags during registry compaction, so zero must be rebuilt from _meta.
    protected static final long TABLE_NAME_ENTRY_FLAGS_VERSION = 0x5144420100000000L;
    protected final static long TABLE_NAME_ENTRY_RESERVED_LONGS = 8;
    protected final MemoryMARW tableNameMemory = Vm.getCMARWInstance();
    private final FilesFacade ff;

    public GrowOnlyTableNameRegistryStore(FilesFacade ff) {
        this.ff = ff;
    }

    @Override
    public void close() {
        tableNameMemory.close(false);
    }

    public synchronized void logAddTable(final TableToken tableToken) {
        logAddTable(tableToken, false);
    }

    public synchronized void logAddTable(final TableToken tableToken, boolean isDelta) {
        writeEntry(tableToken, OPERATION_ADD, isDelta);
        tableNameMemory.sync(false);
    }

    public synchronized void logDropTable(final TableToken tableToken) {
        writeEntry(tableToken, OPERATION_REMOVE, false);
        tableNameMemory.sync(false);
    }

    /**
     * Records a table swap: drops {@code oldToken} and registers {@code newToken} under the same name in one
     * durable step. The file length is published once, after both records, so neither a crash nor a failed write can
     * record the drop without the add. REMOVE is written first so replay folds it before the ADD, matching
     * {@code reloadFromTablesFile}'s same-name repoint order.
     */
    public synchronized void logSwapTable(final TableToken oldToken, final TableToken newToken) {
        logSwapTable(oldToken, newToken, false);
    }

    public synchronized void logSwapTable(final TableToken oldToken, final TableToken newToken, boolean isNewDelta) {
        final long appendOffset = tableNameMemory.getAppendOffset();
        try {
            appendEntry(oldToken, OPERATION_REMOVE, false);
            appendEntry(newToken, OPERATION_ADD, isNewDelta);
        } catch (Throwable th) {
            // The file length still ends before the first record. Append the next one there.
            if (tableNameMemory.isOpen()) {
                tableNameMemory.jumpTo(appendOffset);
            }
            throw th;
        }
        tableNameMemory.putLong(0L, tableNameMemory.getAppendOffset());
        tableNameMemory.sync(false);
    }

    public GrowOnlyTableNameRegistryStore of(Path rootPath, int version) {
        rootPath.concat(TABLE_REGISTRY_NAME_FILE).putAscii('.').put(version);
        tableNameMemory.smallFile(ff, rootPath.$(), MemoryTag.MMAP_DEFAULT);
        tableNameMemory.putLong(0);
        return this;
    }

    // Appends the record without publishing it: readers stop at the file length.
    protected void appendEntry(TableToken tableToken, int operation, boolean isDelta) {
        final int tableType =
                tableToken.isLiveView() ? TABLE_TYPE_LIVE_VIEW
                        : tableToken.isView() ? TABLE_TYPE_VIEW
                          : tableToken.isMatView() ? TABLE_TYPE_MAT
                            : tableToken.isWal() ? TABLE_TYPE_WAL
                              : TABLE_TYPE_NON_WAL;
        if (isDelta && tableType != TABLE_TYPE_WAL) {
            throw new IllegalArgumentException("Delta registry flag requires a regular WAL table [table=" + tableToken + ']');
        }
        tableNameMemory.putInt(operation);
        tableNameMemory.putStr(tableToken.getTableName());
        tableNameMemory.putStr(tableToken.getDirName());
        tableNameMemory.putInt(tableToken.getTableId());
        tableNameMemory.putInt(tableType);

        if (operation != OPERATION_REMOVE) {
            tableNameMemory.putLong(TABLE_NAME_ENTRY_FLAGS_VERSION | (isDelta ? TABLE_NAME_ENTRY_FLAG_DELTA : 0));
            for (int i = 1; i < TABLE_NAME_ENTRY_RESERVED_LONGS; i++) {
                tableNameMemory.putLong(0);
            }
        }
    }

    protected void writeEntry(TableToken tableToken, int operation) {
        writeEntry(tableToken, operation, false);
    }

    protected void writeEntry(TableToken tableToken, int operation, boolean isDelta) {
        appendEntry(tableToken, operation, isDelta);
        tableNameMemory.putLong(0L, tableNameMemory.getAppendOffset());
    }
}
