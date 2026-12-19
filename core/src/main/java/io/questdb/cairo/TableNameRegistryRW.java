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
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

public class TableNameRegistryRW extends AbstractTableNameRegistry {

    public TableNameRegistryRW(CairoEngine engine, TableFlagResolver tableFlagResolver) {
        super(engine, tableFlagResolver);
        if (!nameStore.lock()) {
            if (!engine.getConfiguration().getAllowTableRegistrySharedWrite()) {
                throw CairoException.critical(0).put("cannot lock table name registry file [path=").put(engine.getConfiguration().getDbRoot()).put(']');
            }
        }
        this.tableNameToTableTokenMap = new ConcurrentHashMap<>(false);
        this.dirNameToTableTokenMap = new ConcurrentHashMap<>();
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
        boolean dropped;
        synchronized (this) {
            final ReverseTableMapItem reverseMapItem = dirNameToTableTokenMap.get(token.getDirName());

            // we do not want to remove the token mapping and release the name of the table for another table create
            // before the change saved in the name store. This is why we lock the name here for dropping.
            dropped = reverseMapItem != null && tableNameToTableTokenMap.replace(token.getTableName(), token, LOCKED_DROP_TOKEN);
            if (dropped) {
                final TableToken liveToken = reverseMapItem.getToken();
                if (liveToken.isWal()) {
                    nameStore.logDropTable(liveToken);
                    dirNameToTableTokenMap.put(liveToken.getDirName(), ReverseTableMapItem.ofDropped(liveToken));
                } else {
                    dirNameToTableTokenMap.remove(liveToken.getDirName(), reverseMapItem);
                }
                // evict while this method holds the name: once it releases the name below, a new
                // table can take the same directory name
                engine.getTableDiskSizeCache().evict(liveToken);
                // remove the token from the map and release the name.
                boolean removed = tableNameToTableTokenMap.remove(liveToken.getTableName(), LOCKED_DROP_TOKEN);
                assert removed;
            }
        }
        if (dropped) {
            try (MetadataCacheWriter metadataRW = engine.getMetadataCache().writeLock()) {
                metadataRW.dropTable(token);
            }
            return true;
        }
        return false;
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
        dirNameToTableTokenMap.remove(token.getDirName());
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

        // Finish the name registration, table is queryable from this moment.
        boolean stillLocked = tableNameToTableTokenMap.replace(tableName, LOCKED_TOKEN, tableToken);
        assert stillLocked;
    }

    @Override
    public TableToken swapTable(TableToken oldToken, String tableName, String newDirName, int newTableId, TableToken.Type type, boolean isWal) {
        // Reserve the (shared) logical name for the whole swap so no concurrent create/drop can grab it
        // while the old dir is repointed to the new one. Fails if the name is no longer bound to oldToken.
        final TableToken effectiveOld;
        synchronized (this) {
            final ReverseTableMapItem oldReverse = dirNameToTableTokenMap.get(oldToken.getDirName());
            final TableToken current = tableNameToTableTokenMap.get(tableName);
            if (oldReverse == null || current == null || !current.equals(oldToken)
                    || !tableNameToTableTokenMap.replace(tableName, current, LOCKED_DROP_TOKEN)) {
                return null;
            }
            effectiveOld = current;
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
                metadataRW.dropTable(effectiveOld);
                metadataCacheSwapped = true;
                if (!newToken.isView()) {
                    metadataRW.hydrateTable(newToken);
                }
            }

            synchronized (this) {
                // Single durable step: DROP old + ADD new (see GrowOnlyTableNameRegistryStore.logSwapTable).
                nameStore.logSwapTable(effectiveOld, newToken);
                durablyCommitted = true;

                // Reverse map: old dir marked dropped so the purge job reclaims it; new dir is live.
                dirNameToTableTokenMap.put(effectiveOld.getDirName(), ReverseTableMapItem.ofDropped(effectiveOld));
                dirNameToTableTokenMap.put(newDirName, ReverseTableMapItem.of(newToken));

                // Publish: from here the name resolves to the new dir and the table is queryable.
                published = tableNameToTableTokenMap.replace(tableName, LOCKED_DROP_TOKEN, newToken);
                assert published;
            }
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
                        if (!effectiveOld.isView()) {
                            metadataRW.hydrateTable(effectiveOld);
                        }
                    } catch (Throwable ignored) {
                        // Rollback is advisory; the authoritative state is the name restored below.
                    }
                }
                // Restore the name to the old table so it is not stranded as LOCKED_DROP_TOKEN
                // (mirrors registerName's finally-unlock intent).
                synchronized (this) {
                    tableNameToTableTokenMap.replace(tableName, LOCKED_DROP_TOKEN, effectiveOld);
                }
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
        engine.getTableDiskSizeCache().evictDroppedTables();
        return isConsistent;
    }

    @Override
    public void removeAlias(TableToken tableToken) {
        tableNameToTableTokenMap.remove(tableToken.getTableName());
    }

    @Override
    public synchronized @Nullable TableToken replaceTableToken(TableToken tableToken) {
        final ReverseTableMapItem reverse = dirNameToTableTokenMap.get(tableToken.getDirName());
        if (reverse == null || reverse.isDropped()) {
            return null;
        }
        final TableToken live = reverse.getToken();
        if (live.getTableId() != tableToken.getTableId()) {
            return null;
        }
        final TableToken replacement = tableToken.isDelta() && !live.isDelta() ? live.withDelta() : live;
        if (replacement == live) {
            return live;
        }
        final TableToken current = tableNameToTableTokenMap.get(live.getTableName());
        if (current == null || current.getTableId() != live.getTableId()) {
            return null;
        }
        nameStore.replaceTableToken(replacement);
        if (!tableNameToTableTokenMap.replace(live.getTableName(), current, replacement)) {
            return null;
        }
        dirNameToTableTokenMap.put(replacement.getDirName(), ReverseTableMapItem.of(replacement));
        return replacement;
    }

    @Override
    public TableToken rename(CharSequence oldName, CharSequence newName, TableToken tableToken) {
        String newTableNameStr = Chars.toString(newName);
        TableToken renamedTableToken = tableToken.renamed(newTableNameStr);

        if (tableNameToTableTokenMap.putIfAbsent(newTableNameStr, renamedTableToken) == null) {
            TableToken effectiveNew = renameToNew(tableToken, renamedTableToken);
            if (effectiveNew != null) {
                return effectiveNew;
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
        renameToNew(oldToken, newToken);
    }

    @Override
    public void unlockTableName(TableToken tableToken) {
        tableNameToTableTokenMap.remove(tableToken.getTableName(), LOCKED_TOKEN);
    }

    private @Nullable TableToken renameToNew(TableToken oldToken, TableToken newToken) {
        TableToken effectiveOld = oldToken;
        TableToken effectiveNew = newToken;
        boolean renamed = false;
        synchronized (this) {
            final TableToken current = tableNameToTableTokenMap.get(oldToken.getTableName());
            if (current != null && current.equals(oldToken)) {
                effectiveOld = current;
                if (current.isDelta() && !newToken.isDelta()) {
                    effectiveNew = newToken.withDelta();
                }
                // Mark the old name as about to be released, do not release the new name in
                // the map before it is logged in name store file.
                renamed = tableNameToTableTokenMap.replace(oldToken.getTableName(), current, LOCKED_DROP_TOKEN);
                if (renamed) {
                    if (effectiveNew != newToken) {
                        tableNameToTableTokenMap.replace(effectiveNew.getTableName(), newToken, effectiveNew);
                    }
                    // Log the change in the name store file.
                    nameStore.logDropTable(effectiveOld);
                    nameStore.logAddTable(effectiveNew);

                    // Update the reverse map.
                    dirNameToTableTokenMap.put(effectiveNew.getDirName(), ReverseTableMapItem.of(effectiveNew));

                    // Release the old name in the map.
                    boolean removed = tableNameToTableTokenMap.remove(oldToken.getTableName(), LOCKED_DROP_TOKEN);
                    assert removed;
                }
            }
        }
        if (renamed) {
            try (MetadataCacheWriter metadataRW = engine.getMetadataCache().writeLock()) {
                // Re-read the live token under the cache write lock so a concurrent Delta switch
                // that already replaced this table token is never overwritten with a stale non-Delta one.
                final TableToken latest = tableNameToTableTokenMap.get(effectiveNew.getTableName());
                if (latest != null && latest.equals(effectiveNew) && latest.isDelta() && !effectiveNew.isDelta()) {
                    effectiveNew = latest;
                }
                // Save the new name in the table dir.
                metadataRW.renameTable(effectiveOld, effectiveNew);
            }
            return effectiveNew;
        }
        return null;
    }
}
