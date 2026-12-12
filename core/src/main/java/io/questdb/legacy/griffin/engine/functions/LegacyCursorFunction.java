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

import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.engine.functions.CursorFunction;

/**
 * The sub-query function the legacy planner builds. Like master's {@link CursorFunction}, it is stable within an
 * execution only when its factory is, so the legacy planner's interval pruning, filters and streaming GROUP BY
 * decline a sub-query that can yield another value on each open. The shared {@link CursorFunction} leaves that
 * answer to the new planner, which derives it from the bound plan.
 */
public class LegacyCursorFunction extends CursorFunction {

    public LegacyCursorFunction(RecordCursorFactory factory) {
        super(factory);
    }

    public LegacyCursorFunction(RecordCursorFactory factory, boolean isRuntimeConstant) {
        super(factory, isRuntimeConstant);
    }

    @Override
    public boolean isStableWithinExecution() {
        return getRecordCursorFactory().isLegacyStableWithinExecution();
    }
}
