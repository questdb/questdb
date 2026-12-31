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

import io.questdb.griffin.Plannable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

public interface RowCursorFactory extends Plannable, QuietCloseable {

    static @Nullable Throwable cursorClosedBestEffort(
            @Nullable Throwable failure,
            @Nullable ObjList<? extends RowCursorFactory> factories
    ) {
        if (factories != null) {
            for (int i = 0, n = factories.size(); i < n; i++) {
                final RowCursorFactory factory = factories.getQuick(i);
                if (factory != null) {
                    failure = factory.cursorClosed(failure);
                }
            }
        }
        return failure;
    }

    static void init(
            ObjList<? extends RowCursorFactory> factories,
            PageFrameCursor pageFrameCursor,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        for (int i = 0, n = factories.size(); i < n; i++) {
            factories.getQuick(i).init(pageFrameCursor, sqlExecutionContext);
        }
    }

    static void prepareCursor(ObjList<? extends RowCursorFactory> factories, PageFrameCursor pageFrameCursor) {
        for (int i = 0, n = factories.size(); i < n; i++) {
            factories.getQuick(i).prepareCursor(pageFrameCursor);
        }
    }

    @Override
    default void close() {
    }

    default @Nullable Throwable cursorClosed(@Nullable Throwable failure) {
        return failure;
    }

    RowCursor getCursor(PageFrame pageFrame, PageFrameMemory pageFrameMemory);

    default void init(PageFrameCursor pageFrameCursor, SqlExecutionContext sqlExecutionContext) throws SqlException {
        // no-op
    }

    boolean isEntity();

    /**
     * Indicates whether the returned RowCursor yields frame rows in ascending
     * row-index order. The parquet decode clamp in
     * {@code PageFrameRecordCursorImpl.skipRows} treats {@code isEntity() &&
     * isForwardScan()} as permission to decode only the leading rows of a frame,
     * so a factory whose cursor visits rows in any other order MUST override
     * this to return false: with the unsafe default it would read undecoded
     * memory under a clamped LIMIT scan.
     */
    default boolean isForwardScan() {
        return true;
    }

    /**
     * The row cursor's part of {@link RecordCursorFactory#isLegacyStableWithinExecution()}. An unknown row cursor
     * reports false.
     */
    default boolean isLegacyStableWithinExecution() {
        return false;
    }

    /**
     * Fail-safe determinism contract mirroring {@link RecordCursorFactory#isNonDeterministic()}:
     * returns {@code true} unless the row cursor can prove that two opens over the same snapshot
     * select the same rows.
     */
    default boolean isNonDeterministic() {
        return true;
    }

    /**
     * The row cursor's part of {@link RecordCursorFactory#isStableAcrossRewinds()}: whether every pass over the
     * frames of one open cursor selects the same rows. The record cursor prepares the row cursor factory once when it
     * opens, so only what the row cursor evaluates for each row can change between passes. An unknown row cursor
     * reports false.
     */
    default boolean isStableAcrossRewinds() {
        return false;
    }

    /**
     * Indicates if the factory uses index
     *
     * @return true if the returned RowCursor is using an index, false otherwise
     */
    default boolean isUsingIndex() {
        return false;
    }

    default void prepareCursor(PageFrameCursor pageFrameCursor) {
        // no-op
    }
}
