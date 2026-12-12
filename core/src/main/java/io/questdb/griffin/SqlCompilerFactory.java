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

package io.questdb.griffin;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.legacy.griffin.LegacyPlannerImpl;
import io.questdb.std.Misc;

public interface SqlCompilerFactory {

    /**
     * Creates the engine's legacy planner through {@code factory}, and refuses a planner that is not a
     * {@link LegacyPlannerImpl}: legacy classes find the planner's function cache and compiler pool through the
     * engine, so no other {@link LegacyPlanner} can serve them. The engine calls this rather than
     * {@link #newLegacyPlanner(CairoEngine)}, so that only this class names the legacy planner.
     */
    static LegacyPlanner createLegacyPlanner(SqlCompilerFactory factory, CairoEngine engine) {
        final LegacyPlanner planner = factory.newLegacyPlanner(engine);
        if (planner instanceof LegacyPlannerImpl) {
            return planner;
        }
        final CairoException failure = CairoException.critical(0)
                .put("legacy planner must be ").put(LegacyPlannerImpl.class.getName())
                .put(" [factory=").put(factory.getClass().getName())
                .put(", planner=").put(planner != null ? planner.getClass().getName() : "null")
                .put(']');
        Misc.free(planner, failure);
        throw failure;
    }

    SqlCompilerImpl getInstance(CairoEngine engine);

    /**
     * Creates the engine's legacy planner, whose compilers match the ones {@link #getInstance(CairoEngine)} creates.
     * It must be a {@link LegacyPlannerImpl}; to change the legacy compilers, pass {@link LegacyPlannerImpl} a
     * compiler factory of its own.
     */
    default LegacyPlanner newLegacyPlanner(CairoEngine engine) {
        return new LegacyPlannerImpl(engine);
    }
}
