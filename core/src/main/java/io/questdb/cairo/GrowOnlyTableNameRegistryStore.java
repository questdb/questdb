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
        writeEntry(tableToken, OPERATION_ADD);
        tableNameMemory.sync(false);
    }

    public synchronized void logDropTable(final TableToken tableToken) {
        writeEntry(tableToken, OPERATION_REMOVE);
        tableNameMemory.sync(false);
    }

    /**
     * Records a table swap or rename: drops {@code oldToken} and registers {@code newToken} in one
     * durable step. Both records are pre-allocated and appended before offset 0 advances once, and
     * then made durable by one {@code sync}, so neither an {@code ENOSPC} failure nor a crash can
     * leave the drop recorded without the add. REMOVE is written first so replay folds it before
     * the ADD, matching {@code reloadFromTablesFile}'s same-name repoint order.
     */
    public synchronized void logSwapTable(final TableToken oldToken, final TableToken newToken) {
        writeSwapEntries(oldToken, newToken);
        tableNameMemory.sync(false);
    }

    public GrowOnlyTableNameRegistryStore of(Path rootPath, int version) {
        rootPath.concat(TABLE_REGISTRY_NAME_FILE).putAscii('.').put(version);
        tableNameMemory.smallFile(ff, rootPath.$(), MemoryTag.MMAP_DEFAULT);
        tableNameMemory.putLong(0);
        return this;
    }

    private static long entrySize(TableToken tableToken, int operation) {
        long size = 3L * Integer.BYTES
                + Vm.getStorageLength(tableToken.getTableName())
                + Vm.getStorageLength(tableToken.getDirName());
        if (operation != OPERATION_REMOVE) {
            size += TABLE_NAME_ENTRY_RESERVED_LONGS * Long.BYTES;
        }
        return size;
    }

    private void appendEntry(TableToken tableToken, int operation) {
        tableNameMemory.putInt(operation);
        tableNameMemory.putStr(tableToken.getTableName());
        tableNameMemory.putStr(tableToken.getDirName());
        tableNameMemory.putInt(tableToken.getTableId());
        final int tableType =
                tableToken.isLiveView() ? TABLE_TYPE_LIVE_VIEW
                        : tableToken.isView() ? TABLE_TYPE_VIEW
                          : tableToken.isMatView() ? TABLE_TYPE_MAT
                            : tableToken.isWal() ? TABLE_TYPE_WAL
                              : TABLE_TYPE_NON_WAL;
        tableNameMemory.putInt(tableType);

        if (operation != OPERATION_REMOVE) {
            for (int i = 0; i < TABLE_NAME_ENTRY_RESERVED_LONGS; i++) {
                tableNameMemory.putLong(0);
            }
        }
    }

    protected void checkLocked() {
    }

    protected void writeEntry(TableToken tableToken, int operation) {
        checkLocked();
        final long startOffset = tableNameMemory.getAppendOffset();
        final long size = entrySize(tableToken, operation);
        tableNameMemory.extend(startOffset + size);
        appendEntry(tableToken, operation);
        assert tableNameMemory.getAppendOffset() == startOffset + size;
        tableNameMemory.putLong(0L, tableNameMemory.getAppendOffset());
    }

    synchronized void sync() {
        tableNameMemory.sync(false);
    }

    synchronized void writeSwapEntries(final TableToken oldToken, final TableToken newToken) {
        checkLocked();
        final long startOffset = tableNameMemory.getAppendOffset();
        final long totalSize = entrySize(oldToken, OPERATION_REMOVE) + entrySize(newToken, OPERATION_ADD);
        tableNameMemory.extend(startOffset + totalSize);
        appendEntry(oldToken, OPERATION_REMOVE);
        appendEntry(newToken, OPERATION_ADD);
        assert tableNameMemory.getAppendOffset() == startOffset + totalSize;
        tableNameMemory.putLong(0L, tableNameMemory.getAppendOffset());
    }
}
