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

package io.questdb.griffin.plan.logical;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.pool.ex.EntryLockedException;
import io.questdb.cairo.sql.StorageOrderOverride;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.RetainedCapacity;
import org.jetbrains.annotations.TestOnly;

/**
 * The tables a statement's plan reads: one {@link PlanTable} per bound table and metadata version, copied when the
 * binder binds the scan, so the binder, the optimiser and the code generator read the same metadata version of each
 * table. A reader serves a table only while this container copies its facts, so it holds no reader between copies.
 */
public final class PlanTables implements Mutable {
    private static final int MIN_RETAINED_TABLES = 8;
    private final RetainedCapacity retainedCapacity = new RetainedCapacity(MIN_RETAINED_TABLES);
    private PlanTables borrowed;
    private final ObjList<PlanTable> tables = new ObjList<>();
    private int peakTableCount;
    private int tableCount;

    /**
     * The table at its current metadata version, copied once per compilation; the scan records the version of the
     * metadata it returns. A table the engine cannot open is a statement error at {@code position}.
     */
    public PlanTable acquire(TableToken token, int position, SqlExecutionContext executionContext) throws SqlException {
        return acquire(token, TableUtils.ANY_TABLE_VERSION, position, executionContext);
    }

    /**
     * The table at {@code metadataVersion}, copied once per compilation; the UPDATE target binds against the write
     * metadata of that version and generates the scan of its rows from this copy.
     */
    public PlanTable acquire(TableToken token, long metadataVersion, int position, SqlExecutionContext executionContext) throws SqlException {
        final int index = indexOf(token, metadataVersion);
        if (index > -1) {
            return tables.getQuick(index);
        }
        if (tableCount == tables.size()) {
            tables.add(new PlanTable());
        }
        final PlanTable table = tables.getQuick(tableCount);
        try (TableReader reader = getReader(token, metadataVersion, position, executionContext)) {
            table.of(token, position, reader);
            final StorageOrderOverride override = executionContext.getCairoEngine().getStorageOrderOverride();
            if (override != null) {
                table.overrideStorageOrder(override);
            }
        } catch (Throwable th) {
            table.reset();
            throw th;
        }
        tableCount++;
        return table;
    }

    public PlanTables detach() {
        peakTableCount = Math.max(peakTableCount, tableCount);
        final PlanTables copy = new PlanTables();
        for (int i = 0; i < tableCount; i++) {
            copy.tables.add(tables.getQuick(i));
        }
        copy.tableCount = tableCount;
        if (tableCount > 0) {
            tables.remove(0, tableCount - 1);
            tableCount = 0;
        }
        return copy;
    }

    public void collectTableTokens(ObjList<TableToken> out) {
        for (int i = 0; i < tableCount; i++) {
            out.add(tables.getQuick(i).getTableToken());
        }
    }

    @Override
    public void clear() {
        reset();
        final int retained = retainedCapacity.endUse(peakTableCount);
        peakTableCount = 0;
        if (tables.size() > retained) {
            tables.remove(retained, tables.size() - 1);
        }
        for (int i = 0, n = tables.size(); i < n; i++) {
            tables.getQuick(i).clear();
        }
    }

    @TestOnly
    public int getMaxTableColumnCapacity() {
        int max = 0;
        for (int i = 0, n = tables.size(); i < n; i++) {
            max = Math.max(max, tables.getQuick(i).getColumnCapacity());
        }
        return max;
    }

    public PlanTable getQuick(int index) {
        return tables.getQuick(index);
    }

    @TestOnly
    public int getTableCapacity() {
        return tables.size();
    }

    /**
     * The number of tables the statement binds, those only a sub-query whose values binding keeps reads included.
     */
    public int getTableCount() {
        return tableCount;
    }

    /**
     * The table the scan was bound from, found by its bound token and metadata version rather than by name; the
     * factories keep the bound token, so cursor open rejects a name that has moved to another table.
     */
    public PlanTable of(ScanPlan scan) {
        if (borrowed != null) {
            return borrowed.of(scan);
        }
        final int index = indexOf(scan.getTableToken(), scan.getMetadataVersion());
        if (index < 0) {
            throw new IllegalStateException("scan reads a table the binder did not acquire");
        }
        return tables.getQuick(index);
    }

    /**
     * Re-reads the access facts of every table the plan reads at its latest transaction, or at the one the execution
     * context pins, before the plan is generated, and rejects the plan when a table's metadata changed since binding
     * read it, or when another table or no table holds its name, so the compiler binds it again. A table only a
     * sub-query whose values binding keeps read, such as a PIVOT IN sub-query, is read no more: the sub-query ran, and
     * the plan holds its values.
     */
    public void refresh(SqlExecutionContext executionContext) throws SqlException {
        for (int i = 0; i < tableCount; i++) {
            final PlanTable table = tables.getQuick(i);
            if (!table.isReadByPlan()) {
                continue;
            }
            final TableToken boundToken = table.getTableToken();
            // A table that took the name of the bound one, even at the same metadata version, has columns the plan
            // does not know of, and a name no table holds any more names nothing the plan can read: binding again
            // finds what the name names now, and reports a missing table at its position in the statement. A table
            // renamed later stays the bound table: its factories keep the bound token, so the cursor rejects the
            // moved name.
            final TableToken nameToken = executionContext.getTableTokenIfExists(boundToken.getTableName());
            if (nameToken == null) {
                throw TableReferenceOutOfDateException.of(boundToken);
            }
            if (nameToken.getTableId() != boundToken.getTableId()) {
                throw TableReferenceOutOfDateException.ofReplacedTable(nameToken, boundToken.getTableId(), nameToken.getTableId());
            }
            try (TableReader reader = getReader(nameToken, table.getMetadataVersion(), table.getPosition(), executionContext)) {
                table.readFacts(reader);
            }
        }
    }

    /**
     * Resets the tables acquired so far without ending the statement's retention window.
     */
    public void reset() {
        peakTableCount = Math.max(peakTableCount, tableCount);
        for (int i = 0; i < tableCount; i++) {
            tables.getQuick(i).reset();
        }
        tableCount = 0;
    }

    private static TableReader getReader(TableToken token, long metadataVersion, int position, SqlExecutionContext executionContext) throws SqlException {
        try {
            return metadataVersion == TableUtils.ANY_TABLE_VERSION
                    ? executionContext.getReader(token) : executionContext.getReader(token, metadataVersion);
        } catch (EntryLockedException e) {
            throw SqlException.position(position).put("table is locked: ").put(token.getTableName()).setTableLocked(true);
        } catch (CairoException e) {
            // a cancelled or timed-out statement has to stay one, so that its caller stops rather than reading the
            // failure as a fault of the SQL
            if (e.isOutOfMemory() || e.isTableDoesNotExist() || e.isInterruption() || e.isCancellation()) {
                throw e;
            }
            throw SqlException.position(position).put(e).setTableBusy(e instanceof EntryUnavailableException);
        }
    }

    public void useBoundTables(PlanTables tables) {
        borrowed = tables;
    }

    private int indexOf(TableToken token, long metadataVersion) {
        for (int i = 0; i < tableCount; i++) {
            final PlanTable table = tables.getQuick(i);
            if ((metadataVersion == TableUtils.ANY_TABLE_VERSION || table.getMetadataVersion() == metadataVersion) && table.getTableToken().equals(token)) {
                return i;
            }
        }
        return -1;
    }
}
