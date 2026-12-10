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

import io.questdb.std.Chars;
import io.questdb.std.ConcurrentHashMap;
import io.questdb.std.ConcurrentIntHashMap;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

public class TableNameRegistryRW extends AbstractTableNameRegistry {
    private volatile boolean hasSharedTableIds;

    public TableNameRegistryRW(CairoEngine engine, TableFlagResolver tableFlagResolver) {
        super(engine, tableFlagResolver);
        if (!nameStore.lock()) {
            if (!engine.getConfiguration().getAllowTableRegistrySharedWrite()) {
                throw CairoException.critical(0).put("cannot lock table name registry file [path=").put(engine.getConfiguration().getDbRoot()).put(']');
            }
        }
        this.tableNameToTableTokenMap = new ConcurrentHashMap<>(false);
        this.dirNameToTableTokenMap = new ConcurrentHashMap<>();
        this.tableIdToTableTokenMap = new ConcurrentIntHashMap<>();
    }

    @Override
    public TableToken addTableAlias(String newName, TableToken tableToken) {
        final TableToken newTableToken = tableToken.renamed(newName);
        final TableToken oldToken = tableNameToTableTokenMap.putIfAbsent(newName, newTableToken);
        return oldToken == null ? newTableToken : null;
    }

    @Override
    public boolean dropTable(TableToken token) {
        assert !TableNameRegistry.isLocked(token);
        final ReverseTableMapItem reverseMapItem = dirNameToTableTokenMap.get(token.getDirName());

        // we do not want to remove the token mapping and release the name of the table for another table create
        // before the change saved in the name store. This is why we lock the name here for dropping.
        if (reverseMapItem != null && tableNameToTableTokenMap.replace(token.getTableName(), token, LOCKED_DROP_TOKEN)) {
            if (token.isWal()) {
                synchronized (nameStore) {
                    nameStore.logDropTable(token);
                    if (dirNameToTableTokenMap.get(token.getDirName()) != null) {
                        dirNameToTableTokenMap.put(token.getDirName(), ReverseTableMapItem.ofDropped(token));
                    }
                }
            } else {
                dirNameToTableTokenMap.remove(token.getDirName(), reverseMapItem);
            }
            unindexTableId(token);
            // evict while this method holds the name: once it releases the name below, a new
            // table can take the same directory name
            engine.getTableDiskSizeCache().evict(token);
            // remove the token from the map and release the name.
            boolean removed = tableNameToTableTokenMap.remove(token.getTableName(), LOCKED_DROP_TOKEN);
            assert removed;

            try (MetadataCacheWriter metadataRW = engine.getMetadataCache().writeLock()) {
                metadataRW.dropTable(token);
            }

            return true;
        }
        return false;
    }

    @TestOnly
    public boolean hasSharedTableIds() {
        return hasSharedTableIds;
    }

    @Override
    public TableToken lockTableName(String tableName, String dirName, int tableId, boolean isView, boolean isMatView, boolean isWal) {
        return lockTableName(tableName, dirName, tableId, isView, isMatView, false, isWal);
    }

    @Override
    public TableToken lockTableName(String tableName, String dirName, int tableId, boolean isView, boolean isMatView, boolean isLiveView, boolean isWal) {
        final TableToken registeredRecord = tableNameToTableTokenMap.putIfAbsent(tableName, LOCKED_TOKEN);
        if (registeredRecord == null) {
            boolean isProtected = tableFlagResolver.isProtected(tableName);
            boolean isSystem = tableFlagResolver.isSystem(tableName);
            boolean isPublic = tableFlagResolver.isPublic(tableName);
            String dbLogName = engine.getConfiguration().getDbLogName();
            TableToken.Type type = isLiveView ? TableToken.Type.LIVE_VIEW
                    : isMatView ? TableToken.Type.MAT_VIEW
                      : isView ? TableToken.Type.VIEW
                        : TableToken.Type.TABLE;
            return new TableToken(tableName, dirName, dbLogName, tableId, type, isWal, isSystem, isProtected, isPublic);
        } else {
            return null;
        }
    }

    @Override
    public void purgeToken(TableToken token) {
        synchronized (nameStore) {
            dirNameToTableTokenMap.remove(token.getDirName());
        }
        unindexTableId(token);
        // WalPurgeJob also purges tables that only the sequencer reports dropped
        engine.getTableDiskSizeCache().evict(token);
    }

    @Override
    public void registerName(TableToken tableToken) {
        String tableName = tableToken.getTableName();
        if (tableNameToTableTokenMap.get(tableName) != LOCKED_TOKEN) {
            throw CairoException.critical(0).put("cannot register table, name is not locked [name=").put(tableName).put(']');
        }

        // This is most unsafe, can throw, run it first.
        if (!tableToken.isView()) {
            try (MetadataCacheWriter metadataRW = engine.getMetadataCache().writeLock()) {
                metadataRW.hydrateTable(tableToken);
            }
        }

        if (tableToken.isWal()) {
            nameStore.logAddTable(tableToken);
        }
        dirNameToTableTokenMap.put(tableToken.getDirName(), ReverseTableMapItem.of(tableToken));
        indexTableId(tableToken);

        // Finish the name registration, table is queryable from this moment.
        boolean stillLocked = tableNameToTableTokenMap.replace(tableName, LOCKED_TOKEN, tableToken);
        assert stillLocked;
    }

    @Override
    public TableToken swapTable(TableToken oldToken, String tableName, String newDirName, int newTableId, TableToken.Type type, boolean isWal) {
        // Reserve the (shared) logical name for the whole swap so no concurrent create/drop can grab it
        // while the old dir is repointed to the new one. Fails if the name is no longer bound to oldToken.
        final ReverseTableMapItem oldReverse = dirNameToTableTokenMap.get(oldToken.getDirName());
        if (oldReverse == null || !tableNameToTableTokenMap.replace(tableName, oldToken, LOCKED_DROP_TOKEN)) {
            return null;
        }
        boolean published = false;
        boolean metadataCacheSwapped = false;
        boolean durablyCommitted = false;
        TableToken newToken = null;
        try {
            // Build the authoritative new token, mirroring lockTableName's flag resolution.
            final boolean isProtected = tableFlagResolver.isProtected(tableName);
            final boolean isSystem = tableFlagResolver.isSystem(tableName);
            final boolean isPublic = tableFlagResolver.isPublic(tableName);
            final String dbLogName = engine.getConfiguration().getDbLogName();
            newToken = new TableToken(tableName, newDirName, dbLogName, newTableId, type, isWal, isSystem, isProtected, isPublic);

            // Metadata cache first (unsafe, can throw), in registerName's order.
            try (MetadataCacheWriter metadataRW = engine.getMetadataCache().writeLock()) {
                metadataRW.dropTable(oldToken);
                metadataCacheSwapped = true;
                if (!newToken.isView()) {
                    metadataRW.hydrateTable(newToken);
                }
            }

            // Single durable step: DROP old + ADD new (see GrowOnlyTableNameRegistryStore.logSwapTable).
            nameStore.logSwapTable(oldToken, newToken);
            durablyCommitted = true;

            // Reverse map: old dir marked dropped so the purge job reclaims it; new dir is live.
            dirNameToTableTokenMap.put(oldToken.getDirName(), ReverseTableMapItem.ofDropped(oldToken));
            dirNameToTableTokenMap.put(newDirName, ReverseTableMapItem.of(newToken));
            if (oldToken.getTableId() == newToken.getTableId()) {
                replaceTableId(oldToken, newToken);
            } else {
                unindexTableId(oldToken);
                indexTableId(newToken);
            }

            // Publish: from here the name resolves to the new dir and the table is queryable.
            published = tableNameToTableTokenMap.replace(tableName, LOCKED_DROP_TOKEN, newToken);
            assert published;
            return newToken;
        } finally {
            if (!published && !durablyCommitted) {
                // A failure before the durable commit: the registry on disk still describes the old table, so
                // undo every in-memory effect, newest first. dropTable(oldToken) has run by the time
                // hydrateTable(newToken) can throw, so the metadata cache is rolled back too. That rollback is
                // best-effort and must not mask the original failure: the name restore below keeps the table
                // resolvable, and a missing cache entry re-hydrates on next access.
                if (metadataCacheSwapped) {
                    try (MetadataCacheWriter metadataRW = engine.getMetadataCache().writeLock()) {
                        if (newToken != null) {
                            metadataRW.dropTable(newToken);
                        }
                        if (!oldToken.isView()) {
                            metadataRW.hydrateTable(oldToken);
                        }
                    } catch (Throwable ignored) {
                        // Rollback is advisory; the authoritative state is the name restored below.
                    }
                }
                // Restore the name to the old table so it is not stranded as LOCKED_DROP_TOKEN
                // (mirrors registerName's finally-unlock intent).
                tableNameToTableTokenMap.replace(tableName, LOCKED_DROP_TOKEN, oldToken);
            }
            // A failure after logSwapTable is not rolled back: the durable registry already reads "old
            // dropped, new registered", and restoring the old name in memory would contradict what the next
            // reload() produces. Only the publish replace() remains, and it cannot fail while
            // this thread holds LOCKED_DROP_TOKEN.
        }
    }

    @Override
    public synchronized boolean reload(@Nullable ObjList<TableToken> convertedTables) {
        tableNameToTableTokenMap.clear();
        dirNameToTableTokenMap.clear();
        if (!nameStore.isLocked()) {
            nameStore.lock();
        }
        final boolean isConsistent = nameStore.reload(tableNameToTableTokenMap, dirNameToTableTokenMap, convertedTables);
        hasSharedTableIds = indexTableIds(dirNameToTableTokenMap, tableIdToTableTokenMap);
        engine.getTableDiskSizeCache().evictDroppedTables();
        return isConsistent;
    }

    @Override
    public void removeAlias(TableToken tableToken) {
        tableNameToTableTokenMap.remove(tableToken.getTableName());
    }

    @Override
    public TableToken rename(CharSequence oldName, CharSequence newName, TableToken tableToken) {
        String newTableNameStr = Chars.toString(newName);
        TableToken renamedTableToken = tableToken.renamed(newTableNameStr);

        if (tableNameToTableTokenMap.putIfAbsent(newTableNameStr, renamedTableToken) == null) {
            if (renameToNew(tableToken, renamedTableToken)) {
                return renamedTableToken;
            } else {
                // Already renamed by another thread. Revert new name reservation.
                tableNameToTableTokenMap.remove(newTableNameStr, renamedTableToken);
                throw CairoException.tableDoesNotExist(oldName);
            }
        } else {
            throw CairoException.nonCritical().put("table '").put(newName).put("' already exists");
        }
    }

    @Override
    public void rename(TableToken oldToken, TableToken newToken) {
        if (oldToken.isWal()) {
            renameToNew(oldToken, newToken);
        } else {
            renameNonWal(oldToken, newToken);
        }
    }

    @Override
    public void unlockTableName(TableToken tableToken) {
        tableNameToTableTokenMap.remove(tableToken.getTableName(), LOCKED_TOKEN);
    }

    protected void onBeforeSharedTableIdReplace(TableToken candidate) {
    }

    protected void onSharedTableIdDetected(TableToken token) {
    }

    private @Nullable TableToken findLiveTokenByTableId(int tableId) {
        for (ReverseTableMapItem item : dirNameToTableTokenMap.values()) {
            if (!item.isDropped() && item.getToken().getTableId() == tableId) {
                return item.getToken();
            }
        }
        return null;
    }

    private void indexTableId(TableToken token) {
        final int tableId = token.getTableId();
        final TableToken indexedToken = tableIdToTableTokenMap.putIfAbsent(tableId, token);
        if (indexedToken != null && !indexedToken.getDirName().equals(token.getDirName())) {
            onSharedTableIdDetected(token);
            hasSharedTableIds = true;
            // Re-attempt insert after publishing hasSharedTableIds so a concurrent drop of
            // indexedToken either runs after this bin-locked check (and observes hasSharedTableIds)
            // or already removed indexedToken (so this call inserts token).
            tableIdToTableTokenMap.putIfAbsent(tableId, token);
        }
    }

    private void reconcileReplacedTableId(int tableId, TableToken newToken) {
        TableToken indexed = newToken;
        for (; ; ) {
            final ReverseTableMapItem after = dirNameToTableTokenMap.get(indexed.getDirName());
            if (after == null || after.isDropped()) {
                unindexTableId(indexed);
                return;
            }
            final TableToken currentToken = after.getToken();
            if (currentToken.equals(indexed)) {
                return;
            }
            if (!tableIdToTableTokenMap.replace(tableId, indexed, currentToken)) {
                return;
            }
            indexed = currentToken;
        }
    }

    private void reindexSharedTableId(int tableId, @Nullable TableToken published) {
        for (; ; ) {
            if (published == null) {
                published = findLiveTokenByTableId(tableId);
                if (published == null || tableIdToTableTokenMap.putIfAbsent(tableId, published) != null) {
                    return;
                }
            }
            final ReverseTableMapItem current = dirNameToTableTokenMap.get(published.getDirName());
            if (current != null && !current.isDropped() && current.getToken().getTableId() == tableId) {
                final TableToken currentToken = current.getToken();
                if (currentToken.equals(published)) {
                    return;
                }
                // A concurrent WAL rename updated the token under the same dirName.
                // Replace the index entry in place without a null window, then re-verify.
                if (!tableIdToTableTokenMap.replace(tableId, published, currentToken)) {
                    return;
                }
                published = currentToken;
                continue;
            }
            if (!tableIdToTableTokenMap.remove(tableId, published)) {
                return;
            }
            published = null;
        }
    }

    private void renameNonWal(TableToken oldToken, TableToken newToken) {
        final String newTableName = newToken.getTableName();
        if (tableNameToTableTokenMap.get(newTableName) != LOCKED_TOKEN) {
            throw CairoException.critical(0).put("cannot register table, name is not locked [name=").put(newTableName).put(']');
        }

        final ReverseTableMapItem oldReverse = dirNameToTableTokenMap.get(oldToken.getDirName());
        if (oldReverse == null || !tableNameToTableTokenMap.replace(oldToken.getTableName(), oldToken, LOCKED_DROP_TOKEN)) {
            throw CairoException.tableDoesNotExist(oldToken.getTableName());
        }

        boolean isPublished = false;
        try {
            // Hydrate before updating the registry maps because metadata hydration reads from disk and can throw.
            try (MetadataCacheWriter metadataRW = engine.getMetadataCache().writeLock()) {
                if (!newToken.isView()) {
                    metadataRW.hydrateTable(newToken);
                }
                metadataRW.dropTable(oldToken);
            }

            dirNameToTableTokenMap.put(newToken.getDirName(), ReverseTableMapItem.of(newToken));
            dirNameToTableTokenMap.remove(oldToken.getDirName(), oldReverse);
            replaceTableId(oldToken, newToken);

            // Evict while holding LOCKED_DROP_TOKEN on the old name, before releasing it for reuse.
            engine.getTableDiskSizeCache().evict(oldToken);

            // Publish the new name and release the old name.
            isPublished = tableNameToTableTokenMap.replace(newTableName, LOCKED_TOKEN, newToken);
            assert isPublished;
            boolean isRemoved = tableNameToTableTokenMap.remove(oldToken.getTableName(), LOCKED_DROP_TOKEN);
            assert isRemoved;
        } finally {
            if (!isPublished) {
                tableNameToTableTokenMap.replace(oldToken.getTableName(), LOCKED_DROP_TOKEN, oldToken);
            }
        }
    }

    private boolean renameToNew(TableToken oldToken, TableToken newToken) {
        // Mark the old name as about to be released, do not release the new name in
        // the map before it is logged in name store file.
        if (tableNameToTableTokenMap.replace(oldToken.getTableName(), oldToken, LOCKED_DROP_TOKEN)) {
            final boolean isLive;
            boolean loggedDrop = false;
            try {
                synchronized (nameStore) {
                    final ReverseTableMapItem current = dirNameToTableTokenMap.get(newToken.getDirName());
                    if (current != null && !current.isDropped()) {
                        // Log the change in the name store file.
                        nameStore.logDropTable(oldToken);
                        loggedDrop = true;
                        nameStore.logAddTable(newToken);
                        // Update the reverse map.
                        dirNameToTableTokenMap.put(newToken.getDirName(), ReverseTableMapItem.of(newToken));
                        isLive = true;
                    } else {
                        // Concurrently dropped or purged via the new alias during WAL rename I/O:
                        // log DROP for oldToken so tables.d also releases oldToken's logical name on reload
                        // (dropTable(newToken) only logged DROP for newToken's name), without logging ADD
                        // or resurrecting dirNameToTableTokenMap / tableIdToTableTokenMap.
                        nameStore.logDropTable(oldToken);
                        loggedDrop = true;
                        isLive = false;
                    }
                }
                if (isLive) {
                    replaceTableId(oldToken, newToken);
                } else {
                    // Ensure no stale entry for this directory survives in tableIdToTableTokenMap.
                    unindexTableId(newToken);
                }

                // Update MetadataCache before releasing LOCKED_DROP_TOKEN on oldToken's name so a
                // concurrent CREATE TABLE reusing the old name cannot hydrate before oldToken is
                // renamed or evicted.
                try (MetadataCacheWriter metadataRW = engine.getMetadataCache().writeLock()) {
                    final ReverseTableMapItem current = isLive ? dirNameToTableTokenMap.get(newToken.getDirName()) : null;
                    if (current != null && !current.isDropped()) {
                        // Save the new name in the table dir.
                        metadataRW.renameTable(oldToken, current.getToken());
                    } else {
                        metadataRW.dropTable(oldToken);
                    }
                }
                return isLive;
            } finally {
                if (loggedDrop) {
                    // Release the old name in the map.
                    boolean removed = tableNameToTableTokenMap.remove(oldToken.getTableName(), LOCKED_DROP_TOKEN);
                    assert removed;
                } else {
                    tableNameToTableTokenMap.replace(oldToken.getTableName(), LOCKED_DROP_TOKEN, oldToken);
                }
            }
        }
        return false;
    }

    private void replaceTableId(TableToken oldToken, TableToken newToken) {
        final int tableId = newToken.getTableId();
        assert oldToken.getTableId() == tableId;
        for (; ; ) {
            final ReverseTableMapItem current = dirNameToTableTokenMap.get(newToken.getDirName());
            if (current == null || current.isDropped() || !current.getToken().equals(newToken)) {
                // Concurrently dropped, purged, or superseded by a newer rename.
                return;
            }
            final TableToken indexedToken = tableIdToTableTokenMap.putIfAbsent(tableId, newToken);
            if (indexedToken == null) {
                reconcileReplacedTableId(tableId, newToken);
                return;
            }
            if (indexedToken.getDirName().equals(oldToken.getDirName())) {
                if (tableIdToTableTokenMap.replace(tableId, indexedToken, newToken)) {
                    reconcileReplacedTableId(tableId, newToken);
                    return;
                }
                continue;
            }
            // Another live table with a different dirName owns this tableId entry.
            hasSharedTableIds = true;
            if (tableIdToTableTokenMap.putIfAbsent(tableId, newToken) == null) {
                reconcileReplacedTableId(tableId, newToken);
            }
            return;
        }
    }

    private void unindexTableId(TableToken token) {
        final int tableId = token.getTableId();
        final String dirName = token.getDirName();
        for (; ; ) {
            final TableToken indexedToken = tableIdToTableTokenMap.get(tableId);
            if (indexedToken == null || !indexedToken.getDirName().equals(dirName)) {
                return;
            }
            if (hasSharedTableIds) {
                final TableToken replacement = findLiveTokenByTableId(tableId);
                if (replacement != null && !replacement.getDirName().equals(dirName)) {
                    onBeforeSharedTableIdReplace(replacement);
                    if (tableIdToTableTokenMap.replace(tableId, indexedToken, replacement)) {
                        reindexSharedTableId(tableId, replacement);
                        return;
                    }
                    continue;
                }
            }
            if (tableIdToTableTokenMap.remove(tableId, indexedToken)) {
                if (hasSharedTableIds) {
                    reindexSharedTableId(tableId, null);
                }
                return;
            }
        }
    }
}
