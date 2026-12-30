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

import io.questdb.cairo.lv.LiveViewDefinition;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.std.IntList;
import io.questdb.cairo.view.ViewDefinition;
import org.jetbrains.annotations.NotNull;

public interface TableStructure {

    int getColumnCount();

    CharSequence getColumnName(int columnIndex);

    int getColumnType(int columnIndex);

    /**
     * Returns the dedup mode of the table, {@link TableUtils#DEDUP_MODE_UPSERT} (default) or
     * {@link TableUtils#DEDUP_MODE_SKIP}. It applies only when the table has dedup keys.
     */
    default int getDedupMode() {
        return TableUtils.DEDUP_MODE_UPSERT;
    }

    /**
     * Returns the dedup version ({@link TableUtils#META_OFFSET_DEDUP_VERSION}),
     * preserved across {@code SET TYPE WAL} and sequencer metadata replication.
     */
    default long getDedupVersion() {
        return 0;
    }

    int getIndexBlockCapacity(int columnIndex);

    default int getParquetEncodingConfig(int columnIndex) {
        return 0;
    }

    default LiveViewDefinition getLiveViewDefinition() {
        return null;
    }

    default MatViewDefinition getMatViewDefinition() {
        return null;
    }

    int getMaxUncommittedRows();

    long getO3MaxLag();

    int getPartitionBy();

    boolean getSymbolCacheFlag(int columnIndex);

    int getSymbolCapacity(int columnIndex);

    /**
     * Returns the default storage format for new partitions.
     * {@link TableUtils#TABLE_FORMAT_NATIVE} (default) or
     * {@link TableUtils#TABLE_FORMAT_PARQUET}.
     */
    default int getTableFormat() {
        return TableUtils.TABLE_FORMAT_NATIVE;
    }

    CharSequence getTableName();

    int getTimestampIndex();

    /**
     * Returns the time-to-live (TTL) of the data in this table:
     * if positive, it's in hours;
     * if negative, it's in months (and the actual value is positive);
     * zero means "no TTL".
     */
    default int getTtlHoursOrMonths() {
        return 0; // TTL disabled by default
    }

    /**
     * Returns the row-expiry predicate (raw SQL text) for this table, or {@code null} when no
     * row-expiry policy is configured.
     */
    default String getExpiryPredicate() {
        return null;
    }

    /**
     * Returns the row-expiry cleanup interval in microseconds, or {@code 0} when unset.
     */
    default long getExpiryCleanupIntervalMicros() {
        return 0;
    }

    default ViewDefinition getViewDefinition() {
        return null;
    }

    default boolean hasParquetPartitions() {
        return false;
    }

    default void init(TableToken tableToken) {
    }

    /**
     * Returns the index type for the column.
     *
     * @param columnIndex the column index
     * @return the index type (see {@link IndexType})
     */
    byte getIndexType(int columnIndex);

    default IntList getCoveringColumnIndices(int columnIndex) {
        return null;
    }

    default boolean isCovering(int columnIndex) {
        IntList indices = getCoveringColumnIndices(columnIndex);
        return indices != null && indices.size() > 0;
    }

    boolean isDedupKey(int columnIndex);

    default boolean isIndexed(int columnIndex) {
        return IndexType.isIndexed(getIndexType(columnIndex));
    }

    default boolean isLiveView() {
        return false;
    }

    default boolean isMatView() {
        return false;
    }

    default boolean isView() {
        return false;
    }

    boolean isWalEnabled();

    default void onCreated(@NotNull CairoEngine engine, @NotNull TableToken tableToken) {
    }
}
