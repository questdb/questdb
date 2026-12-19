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

package io.questdb.legacy.griffin.engine.functions;

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.legacy.griffin.model.IQueryModel;
import org.jetbrains.annotations.Nullable;

/**
 * The sub-query function the legacy planner builds. Like master's {@link CursorFunction}, it is stable within an
 * execution only when its factory is, so the legacy planner's interval pruning, filters and streaming GROUP BY
 * decline a sub-query that can yield another value on each open. The shared {@link CursorFunction} leaves that
 * answer to the new planner, which derives it from the bound plan.
 */
public class LegacyCursorFunction extends CursorFunction {
    private final boolean ownsFactory;
    private final @Nullable IQueryModel queryModel;
    private boolean isShareableWithWorkers;

    public LegacyCursorFunction(RecordCursorFactory factory, boolean isRuntimeConstant) {
        this(factory, isRuntimeConstant, null, true);
    }

    public LegacyCursorFunction(RecordCursorFactory factory, @Nullable IQueryModel queryModel) {
        this(factory, false, queryModel, true);
    }

    private LegacyCursorFunction(
            RecordCursorFactory factory,
            boolean isRuntimeConstant,
            @Nullable IQueryModel queryModel,
            boolean ownsFactory
    ) {
        super(factory, isRuntimeConstant);
        this.queryModel = queryModel;
        this.ownsFactory = ownsFactory;
    }

    /**
     * Wraps a sub-query factory that the query's owner function owns, so a per-worker clone passes the compile-time
     * metadata and type checks without compiling the sub-query again and without closing the factory twice. Only for a
     * consumer that takes the evaluated state from the owner through {@link Function#offerStateTo(Function)} before
     * its worker clones initialize, so that no clone executes the factory.
     */
    public static LegacyCursorFunction borrowed(RecordCursorFactory factory, @Nullable IQueryModel queryModel) {
        return new LegacyCursorFunction(factory, false, queryModel, false);
    }

    @Override
    public void close() {
        if (ownsFactory) {
            super.close();
        }
    }

    public @Nullable IQueryModel getQueryModel() {
        return queryModel;
    }

    public boolean isShareableWithWorkers() {
        return isShareableWithWorkers && queryModel != null;
    }

    @Override
    public boolean isStableWithinExecution() {
        return getRecordCursorFactory().isLegacyStableWithinExecution();
    }

    @Override
    public void markShareableWithWorkers() {
        isShareableWithWorkers = true;
    }
}
