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

/**
 * Listener for DDL (Data Definition Language) events. The enterprise implementation
 * uses these callbacks to maintain permission metadata in sync with schema changes.
 * <p>
 * The callbacks that report a change fire only when the DDL actually takes effect. No-op statements
 * (e.g. {@code DROP TABLE IF EXISTS} for a non-existent table, or
 * {@code ADD COLUMN} for a duplicate column caught by ILP) do not trigger them. The pair of calls
 * around a {@code DROP} statement, see {@link #onTableOrViewOrMatViewDropStarted(CharSequence)},
 * fires whether the statement drops anything or not, except for a live view: the engine calls the pair
 * around the teardown of a live view that exists, once it has stopped the refresh of the view, see
 * {@link CairoEngine#dropLiveView(CharSequence, SecurityContext)}.
 * <p>
 * These {@code CREATE} statements drop the object they have created when they fail after that:
 * {@code CREATE TABLE AS SELECT} when the copy of the rows fails, and {@code CREATE VIEW},
 * {@code CREATE MATERIALIZED VIEW}, or {@code CREATE LIVE VIEW} when setup fails or the engine refuses
 * to register the view, as it refuses a view that would close a dependency loop. The listener hears of
 * such a rollback through {@link #onTableOrViewOrMatViewCreateRolledBack(SecurityContext, TableToken)},
 * between the pair of calls of a {@code DROP} statement when the creation had already registered the
 * name, and without the pair when the name remained locked ({@code CREATE LIVE VIEW} and {@code onCreated()}
 * failures).
 */
public interface DdlListener {

    default void clear() {
    }

    /**
     * Called when a column is added to a table. The enterprise implementation grants
     * owner permissions on the new column to the principal that created it.
     *
     * @param securityContext the security context of the user adding the column
     * @param tableToken      the table token of the table the column is added to
     * @param columnName      the name of the new column
     */
    void onColumnAdded(SecurityContext securityContext, TableToken tableToken, CharSequence columnName);

    /**
     * Called when a column is dropped from a table.
     *
     * @param tableToken the table token of the table the column is dropped from
     * @param columnName the name of the dropped column
     */
    void onColumnDropped(TableToken tableToken, CharSequence columnName);

    /**
     * Called when a column is renamed. The enterprise implementation transfers all existing
     * permissions from the old column name to the new one.
     *
     * @param tableToken    the table token of the table containing the column
     * @param oldColumnName the original column name
     * @param newColumnName the new column name
     */
    void onColumnRenamed(TableToken tableToken, CharSequence oldColumnName, CharSequence newColumnName);

    /**
     * Called when a {@code CREATE} statement drops the table, view or materialized view it has created, and reported
     * through {@link #onTableOrViewOrMatViewCreated(SecurityContext, TableToken, int)}, because it failed after that,
     * see {@link DdlListener}; also when the creation fails right after it has reported it. The drop of a
     * {@code CREATE} statement that registered the name comes between the pair of calls of a {@code DROP} statement,
     * see {@link #onTableOrViewOrMatViewDropStarted(CharSequence)}.
     * <p>
     * Unlike {@link #onTableOrViewOrMatViewDropped(TableToken)}, which reports a {@code DROP} statement, this undoes
     * the creation: a listener takes back what it did when it heard of the creation, and keeps the state that
     * predates the creation, such as permissions granted under the name ahead of it, which a {@code DROP} statement
     * removes. The default treats the drop as that of a {@code DROP} statement.
     *
     * @param securityContext the security context the creation passed to
     *                        {@link #onTableOrViewOrMatViewCreated(SecurityContext, TableToken, int)}
     * @param tableToken      the table token of the dropped table, view or materialized view
     */
    default void onTableOrViewOrMatViewCreateRolledBack(SecurityContext securityContext, TableToken tableToken) {
        onTableOrViewOrMatViewDropped(tableToken);
    }

    /**
     * Called when a table, view or materialized view is created.
     *
     * @param securityContext the security context
     * @param tableToken      the table token
     * @param tableKind       the kind of table being created. See {@link TableUtils#TABLE_KIND_REGULAR_TABLE} for regular data tables
     *                        and {@link TableUtils#TABLE_KIND_TEMP_PARQUET_EXPORT} for parquet export tables. The parquet export
     *                        table kind is primarily used to allow table creation in read-only mode for parquet exports.
     *                        This table kind will be removed in the future when parquet export uses pure in-memory mode
     *                        instead of temporary tables.
     */
    void onTableOrViewOrMatViewCreated(SecurityContext securityContext, TableToken tableToken, int tableKind);

    /**
     * Called once a {@code DROP} statement is done with the name that
     * {@link #onTableOrViewOrMatViewDropStarted(CharSequence)} received: it has dropped the object and called
     * {@link #onTableOrViewOrMatViewDropped(TableToken)}, or it has failed, or found nothing to drop. Likewise
     * once a failed {@code CREATE} statement has dropped the object it created, see {@link DdlListener}.
     *
     * @param name the name that {@link #onTableOrViewOrMatViewDropStarted(CharSequence)} received
     */
    default void onTableOrViewOrMatViewDropFinished(CharSequence name) {
    }

    /**
     * Called before a {@code DROP} statement drops the table, view or materialized view of the name, and
     * always followed by {@link #onTableOrViewOrMatViewDropFinished(CharSequence)}, unless it throws.
     * {@code DROP ALL} calls the pair around the drop of each object, and a failed {@code CREATE} statement
     * around the drop of the object it created, see {@link DdlListener}.
     * <p>
     * The drop frees the name before it calls {@link #onTableOrViewOrMatViewDropped(TableToken)}, so another
     * session can create an object under the name in between, which
     * {@link #onTableOrViewOrMatViewCreated(SecurityContext, TableToken, int)} reports first. A listener that
     * keeps its state by name can hold such a creation back until the pair ends.
     * <p>
     * The drop of a live view, by {@code DROP LIVE VIEW} or {@code DROP ALL}, calls the pair only once no
     * refresh turn of the view runs, see {@link CairoEngine#dropLiveView(CharSequence, SecurityContext)}: a
     * turn commits under the role-switch read lock, which it takes afresh, and a pending role switch holds
     * such a taker back, so a listener that took that lock here, and kept it, would otherwise make the drop
     * wait for the turn while the turn waits for the role switch, and the role switch for the drop.
     *
     * @param name the name of the table, view or materialized view, as the statement spells it
     */
    default void onTableOrViewOrMatViewDropStarted(CharSequence name) {
    }

    /**
     * Called when a table, view or materialized view is dropped. A failed {@code CREATE} statement that drops the
     * object it created calls {@link #onTableOrViewOrMatViewCreateRolledBack(SecurityContext, TableToken)} instead,
     * see {@link DdlListener}.
     * <p>
     * {@code DROP ALL} also calls this method once per successfully dropped entity, skipping
     * system tables and tables that could not be locked. Tables that fail to drop are collected
     * and reported in a single {@code CairoException} after the loop completes.
     *
     * @param tableToken table token of the dropped table, view or materialized view
     */
    void onTableOrViewOrMatViewDropped(TableToken tableToken);

    /**
     * Called when a table is renamed. The enterprise implementation transfers all existing
     * permissions from the old table name to the new one.
     *
     * @param oldTableToken the table token before the rename
     * @param newTableToken the table token after the rename
     */
    void onTableRenamed(TableToken oldTableToken, TableToken newTableToken);
}
