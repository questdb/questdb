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

package io.questdb.cairo.sql;

import io.questdb.cairo.TableToken;
import io.questdb.griffin.Plannable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.Sinkable;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.Closeable;

/**
 * A factory interface for partition frame cursors.
 */
public interface PartitionFrameCursorFactory extends Sinkable, Closeable, Plannable {

    // Any order means that algorithm is able to work with frames in any order.
    // In this case frame order will be driven by the optimiser.
    // Any order is not returned by the factory
    int ORDER_ANY = 2;
    int ORDER_ASC = 0;
    int ORDER_DESC = 1;

    static CharSequence nameOf(int order) {
        return switch (order) {
            case ORDER_ASC -> "forward";
            case ORDER_DESC -> "backward";
            default -> "any";
        };
    }

    static int reverse(int order) {
        return switch (order) {
            case ORDER_ASC -> ORDER_DESC;
            case ORDER_DESC -> ORDER_ASC;
            default -> ORDER_ANY;
        };
    }

    /**
     * Checks that the context may read what the scan references, as opening a cursor does, for a read of the table
     * that binding proved empty and that opens no cursor.
     */
    void authorizeSelect(SqlExecutionContext executionContext) throws SqlException;

    /**
     * Whether this scan can yield frames with rows at or after {@code minTimestamp}.
     * Fail-safe: returns {@code true} unless deterministic interval bounds prove otherwise.
     */
    default boolean canReachTimestamp(long minTimestamp, SqlExecutionContext executionContext) throws SqlException {
        return true;
    }

    @Override
    void close();

    PartitionFrameCursor getCursor(SqlExecutionContext executionContext, IntList columnIndexes, int order) throws SqlException;

    /**
     * Order of records in the partition frame in regard to timestamp.
     *
     * @return 0 for ascending and 1 for descending
     */
    int getOrder();

    @Nullable
    ObjList<PushdownFilterCondition> getPushdownFilterConditions();

    /**
     * Fail-safe determinism contract mirroring {@code RecordCursorFactory#isNonDeterministic()}:
     * returns {@code true} unless the factory can prove that two cursor opens see the same
     * partition frames (for example an interval factory whose interval model is stable).
     */
    default boolean isNonDeterministic() {
        return true;
    }

    /**
     * The partition frames' part of {@link RecordCursorFactory#isLegacyStableWithinExecution()}.
     */
    default boolean isLegacyStableWithinExecution() {
        return !isNonDeterministic();
    }

    /**
     * The table the factory reads, at the metadata version of its scan; a column index is a position among its columns.
     */
    TableDescriptor getTableDescriptor();

    TableToken getTableToken();

    /**
     * Returns {@code true} when the factory restricts the scan to a set of
     * designated-timestamp intervals (i.e. an {@code IntervalPartitionFrameCursorFactory}).
     * The interval predicate lives in the frame cursor and never surfaces as a residual
     * {@code Function}, so the live view refresh path cannot see it. Live view
     * validation relies on this to reject such factories.
     */
    default boolean isIntervalScan() {
        return false;
    }

    /**
     * Sets the table indexes, in reporting order, of the columns the query references; opening a cursor checks the
     * SELECT permission on them as well as on the columns the cursor reads.
     */
    void setAuthorizedColumnIndexes(IntList columnIndexes);

    void setPushdownFilterCondition(
            long partitionTableVersion,
            @Nullable ObjList<PushdownFilterCondition> pushdownFilterConditions
    );

    /**
     * Sets the probe each cursor open reports the row count of the table to, for an operator that makes a choice from
     * that row count again at each execution, see {@link TableRowCountProbe}; null for none.
     */
    void setRowCountProbe(@Nullable TableRowCountProbe rowCountProbe);

    /**
     * Sets the row counts of the table outside which a choice the plan made from the table's row count no longer holds:
     * opening a cursor over a table with another row count throws {@link TableReferenceOutOfDateException}, so the
     * holder of the factory compiles the statement again, unless the execution context
     * {@link SqlExecutionContext#isTableRowCountChangeTolerated() tolerates} row count changes.
     */
    void setRowCountRange(long minRowCount, long maxRowCount);

    boolean supportsTableRowId(TableToken tableToken);

    /**
     * @param sink to print partition frame cursor to
     */
    default void toSink(@NotNull CharSink<?> sink) {
        throw new UnsupportedOperationException();
    }
}
