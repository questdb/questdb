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

package io.questdb.legacy.griffin.engine.table;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.RowCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.PageFrameRecordCursorFactory;
import io.questdb.legacy.cairo.sql.TailWindowCursor;
import io.questdb.legacy.cairo.sql.TailWindowSource;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import static io.questdb.cairo.sql.PartitionFrameCursorFactory.*;

/**
 * The page frame scan the legacy planner builds: the shared factory, which a LIMIT over joins can arm to read the
 * scan's last frames first, through a {@link PageFrameTailWindowRecordCursor}.
 */
public class TailWindowPageFrameRecordCursorFactory extends PageFrameRecordCursorFactory implements TailWindowSource {
    private final CairoConfiguration configuration;
    private final boolean isReverseScanSupported;
    private boolean isTailWindowArmed;
    private PageFrameTailWindowRecordCursor openedTailWindowCursor;
    private PageFrameTailWindowRecordCursor tailWindowCursor;

    public TailWindowPageFrameRecordCursorFactory(
            @NotNull CairoConfiguration configuration,
            RecordMetadata metadata,
            PartitionFrameCursorFactory partitionFrameCursorFactory,
            RowCursorFactory rowCursorFactory,
            boolean followsOrderByAdvice,
            // filter included here only for lifecycle management of the latter
            @Nullable Function filter,
            boolean framingSupported,
            @NotNull IntList columnIndexes,
            @NotNull IntList columnSizeShifts,
            boolean supportsRandomAccess,
            boolean singleRowFactory
    ) {
        super(
                configuration,
                metadata,
                partitionFrameCursorFactory,
                rowCursorFactory,
                followsOrderByAdvice,
                filter,
                framingSupported,
                columnIndexes,
                columnSizeShifts,
                supportsRandomAccess,
                isTimeFrameScan(metadata, partitionFrameCursorFactory, rowCursorFactory, framingSupported, columnIndexes, supportsRandomAccess, filter),
                singleRowFactory
        );
        this.configuration = configuration;
        this.isReverseScanSupported = framingSupported
                && !singleRowFactory
                && rowCursorFactory.isEntity()
                && !rowCursorFactory.isUsingIndex()
                && filter == null;
    }

    @Override
    public void armTailWindow(long need) {
        this.isTailWindowArmed = true;
        this.openedTailWindowCursor = null;
    }

    @Override
    public @Nullable TailWindowCursor consumeOpenedTailWindowCursor() {
        final TailWindowCursor opened = this.openedTailWindowCursor;
        this.openedTailWindowCursor = null;
        return opened;
    }

    @Override
    public void disarmTailWindow() {
        this.isTailWindowArmed = false;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        if (isTailWindowArmed) {
            final PageFrameTailWindowRecordCursor twCursor = getTailWindowCursor();
            final int baseOrder = getScanDirection() == SCAN_DIRECTION_BACKWARD ? ORDER_DESC : ORDER_ASC;
            final PageFrameCursor frameCursor = getPageFrameCursor(executionContext, reverse(baseOrder));
            try {
                twCursor.of(frameCursor, executionContext);
                openedTailWindowCursor = twCursor;
                return twCursor;
            } catch (Throwable th) {
                twCursor.close();
                throw th;
            }
        }
        return super.getCursor(executionContext);
    }

    @Override
    public boolean supportsReversePageFrameCursor() {
        return isReverseScanSupported;
    }

    @Override
    public boolean supportsTailWindow() {
        return isReverseScanSupported;
    }

    @Override
    protected void _close() {
        final PageFrameTailWindowRecordCursor tailWindowCursor = this.tailWindowCursor;
        this.tailWindowCursor = null;
        this.openedTailWindowCursor = null;
        this.isTailWindowArmed = false;
        Throwable failure = null;
        try {
            super._close();
        } catch (Throwable th) {
            failure = th;
        }
        failure = Misc.freeBestEffort(failure, tailWindowCursor);
        CairoException.rethrowCleanupFailure(failure);
    }

    void cancelOpenedTailWindow() {
        this.isTailWindowArmed = false;
        this.openedTailWindowCursor = null;
    }

    private PageFrameTailWindowRecordCursor getTailWindowCursor() {
        if (tailWindowCursor == null) {
            tailWindowCursor = new PageFrameTailWindowRecordCursor(configuration, getMetadata(), getScanDirection(), this);
        }
        return tailWindowCursor;
    }
}
