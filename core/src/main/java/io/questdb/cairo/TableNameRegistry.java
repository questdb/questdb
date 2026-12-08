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

import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.io.Closeable;

public interface TableNameRegistry extends Closeable {
    /**
     * Table token that is used to lock table name during table drop or rename operation. It is not a valid table token and the
     * calling code should treat it as table does not exist on queries, table already exists on "create" operations
     * and table does not exit on "drop" operations.
     */
    TableToken LOCKED_DROP_TOKEN = new TableToken("__locked_drop__", "__locked_drop__", null, Integer.MAX_VALUE - 1, false, false, false);
    /**
     * Table token that is used to lock table name during table creation. It is not a valid table token and the
     * calling code should treat it as table does not exist on queries, table retry on "create" operations
     * and table does not exit on "drop" operations.
     */
    TableToken LOCKED_TOKEN = new TableToken("__locked__", "__locked__", null, Integer.MAX_VALUE, false, false, false);

    static boolean isLocked(TableToken tableToken) {
        return tableToken == LOCKED_TOKEN || tableToken == LOCKED_DROP_TOKEN;
    }

    TableToken addTableAlias(String newName, TableToken tableToken);

    /**
     * Cleans the registry and releases all resources
     */
    void close();

    /**
     * Part of "drop table" workflow. Purges name from the registry to make the name available for new
     * tables. The method checks that table name and token both match the latest information held in
     * the registry. This is to avoid race condition on "drop" and "create" table by the same name.
     *
     * @param token table token of the same table as of the time of "drop"
     * @return true if table name was removed, false otherwise
     */
    boolean dropTable(TableToken token);

    /**
     * Returns the reverse-map entry for a directory name: the token plus whether the table it names
     * has been dropped. {@link #getTokenByDirName(CharSequence)} and
     * {@link #getTableTokenByDirName(CharSequence)} are both projections of this entry, so a caller
     * that needs the token AND the dropped flag resolves them here in ONE map read rather than
     * hashing the same key twice.
     *
     * @param dirName directory name
     * @return the entry, or null when the registry has no record of the directory
     */
    @Nullable ReverseTableMapItem getReverseMapItemByDirName(CharSequence dirName);

    /**
     * Returns table token by table name. If table does not exist, returns null.
     *
     * @param tableName table name
     * @return resolves table name to TableToken. If no token exists, returns null
     */
    TableToken getTableToken(CharSequence tableName);

    /**
     * Returns table token by directory name. If table does not exist, returns null.
     *
     * @param dirName directory name
     * @return resolves private table name to TableToken. If no token exists, returns null
     */
    @Nullable TableToken getTableTokenByDirName(CharSequence dirName);

    /**
     * Returns the token of a live table with this table id, or null when no live table has it. When several live
     * tables share the id, which only a damaged node allows, returns one of them.
     *
     * @param tableId table id
     * @return the token of a live table with the id, or null
     */
    @Nullable TableToken getTableTokenByTableId(int tableId);

    /**
     * Returns total count of table tokens. Among live tables it can count dropped tables which are not fully deleted yet.
     *
     * @param includeDropped if true, count dropped tables
     */
    int getTableTokenCount(boolean includeDropped);

    /**
     * Sets all table tokens to the target provided. Among live tables it can return dropped tables which are not fully deleted yet.
     *
     * @param target         target to set table tokens to
     * @param includeDropped if true, include dropped tables
     */
    void getTableTokens(ObjHashSet<TableToken> target, boolean includeDropped);

    /**
     * Returns Table Token by directory name.
     *
     * @param dirName directory name
     * @return If table does not exist, returns null otherwise returns TableToken
     */
    @Nullable TableToken getTokenByDirName(CharSequence dirName);

    /**
     * Checks that table token does not belong to a dropped table.
     *
     * @param tableToken table token to check
     * @return true if table id dropped, false otherwise
     */
    boolean isTableDropped(TableToken tableToken);

    /**
     * Checks that WAL table dir does not belong to a dropped table.
     *
     * @param tableDir table dir to check
     * @return true if table id dropped, false otherwise
     */
    boolean isWalTableDropped(CharSequence tableDir);

    /**
     * Locks table name for creation and returns table token.
     * {@link #registerName(TableToken)} must be called to complete table creation and release the lock.
     * or {@link #unlockTableName(TableToken)} must be called to release lock without completing table creation.
     *
     * @param tableName table name
     * @param dirName   private table name, e.g. the directory where the table files are stored
     * @param tableId   unique table id
     * @param isView    true if the table is a view
     * @param isMatView true if the table is a materialized view
     * @param isWal     true if table is WAL enabled
     * @return table token or null if table name with the same tableId, private name is already registered
     */
    TableToken lockTableName(String tableName, String dirName, int tableId, boolean isView, boolean isMatView, boolean isWal);

    TableToken lockTableName(String tableName, String dirName, int tableId, boolean isView, boolean isMatView, boolean isLiveView, boolean isWal);

    /**
     * Purges token from registry after table, and it's WAL segments have been removed on disk. This method is
     * part of async directory purging job.
     *
     * @param token table token to remove
     */
    void purgeToken(TableToken token);

    /**
     * Tests consistency of the internal data structures. This is test-only method
     */
    void reconcile();

    /**
     * Registers table name and releases lock. This method must be called after {@link #lockTableName(String, String, int, boolean, boolean, boolean)}.
     *
     * @param tableToken table token returned by {@link #lockTableName(String, String, int, boolean, boolean, boolean)}
     */
    void registerName(TableToken tableToken);

    /**
     * Replaces {@code oldToken} with a new token for the same name that points at
     * {@code newDirName}/{@code newTableId}, persisting the drop and the registration in one durable step
     * (see {@link GrowOnlyTableNameRegistryStore#logSwapTable}), so a crash cannot leave the old table dropped
     * and the new one unregistered. REBASE WAL uses it: the old and new tables share a name but live in
     * different directories. Reserves the name for the swap, like {@link #lockTableName}/{@link #registerName}.
     * <p>
     * {@code type} carries the table kind across the swap; pass {@code oldToken.getType()}. A swap repoints a
     * table at a new directory and never changes what the table is.
     *
     * @return the new live token, or {@code null} if the name is no longer bound to {@code oldToken}
     * (lost a concurrent race); the caller must abort the swap.
     */
    TableToken swapTable(TableToken oldToken, String tableName, String newDirName, int newTableId, TableToken.Type type, boolean isWal);

    /**
     * Reloads table name registry from storage.
     */
    default void reload() {
        reload(null);
    }

    /**
     * Reloads table name registry from storage, adjusted with converted tables.
     *
     * @param convertedTables - list of table tokens for tables that have just been converted from WAL to non-WAL or
     *                        other way around. This list can be null or empty if no tables have changes the layout.
     * @return true if reload did not find any inconsistencies, useful for tests
     */
    boolean reload(@Nullable ObjList<TableToken> convertedTables);

    void removeAlias(TableToken tableToken);

    /**
     * Updates table name in registry.
     *
     * @param oldName    old table  name
     * @param newName    new table name
     * @param tableToken table token to make sure intended table name is updated
     * @return updated table token
     */
    TableToken rename(CharSequence oldName, CharSequence newName, TableToken tableToken);

    /**
     * Completes a table rename in the registry, transitioning from {@code oldToken} to {@code newToken}.
     * Callers register WAL targets via {@link #addTableAlias(String, TableToken)} and lock non-WAL targets
     * via {@link #lockTableName} before invoking this method.
     *
     * @param oldToken previous table token
     * @param newToken replacement table token
     */
    void rename(TableToken oldToken, TableToken newToken);

    /**
     * Resets table name storage memory to initial value. Used to not false detect memory leaks in tests.
     */
    @TestOnly
    void resetMemory();

    /**
     * Unlocks table name. This method must be called after {@link #lockTableName(String, String, int, boolean, boolean, boolean)}.
     * If table name is not locked, does nothing.
     *
     * @param tableToken table token returned by {@link #lockTableName(String, String, int, boolean, boolean, boolean)}
     */
    void unlockTableName(TableToken tableToken);
}
