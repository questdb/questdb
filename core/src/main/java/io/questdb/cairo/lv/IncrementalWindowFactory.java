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

package io.questdb.cairo.lv;

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * A compiled window stage. Its functions retain their partition state across refreshes.
 */
public interface IncrementalWindowFactory extends RecordCursorFactory {
    @Nullable ObjList<WindowFunction> getAnchorableWindowFunctions();

    default @Nullable BatchLiveViewWindow getBatchWindow() {
        return null;
    }

    @Nullable LiveViewCheckpointKeyProjector getCheckpointKeyProjector();

    @Nullable LiveViewCheckpointRangePlan getCheckpointRangePlan();

    @Nullable LiveViewCheckpointRowsPlan getCheckpointRowsPlan();

    @Nullable LiveViewWindowStatePlan getCheckpointWindowStatePlan();

    ObjList<Function> getFunctions();

    default RecordCursor getIncrementalCursor(RecordCursor source, SqlExecutionContext context) throws SqlException {
        return getIncrementalCursor(source, context, Long.MAX_VALUE);
    }

    RecordCursor getIncrementalCursor(RecordCursor source, SqlExecutionContext context, long rowBudget) throws SqlException;

    @Nullable LiveViewAnchor getLiveViewAnchor();

    ObjList<WindowFunction> getWindowFunctions();

    /**
     * Whether a window function advanced during this open, even if a later function on the same row failed.
     */
    boolean hasAdvancedWindowState();

    void openForLiveViewRestore(SqlExecutionContext context);

    /**
     * Whether the window functions of this factory can adopt {@link LiveViewWindow}'s fused runtime map.
     * A factory backed by batch window kernels keeps partition state in its own kernel arenas and returns false,
     * while preserving the compiled {@link LiveViewWindowStatePlan} for durable checkpoint layout parity.
     */
    default boolean supportsWindowStateFusion() {
        return true;
    }
}
