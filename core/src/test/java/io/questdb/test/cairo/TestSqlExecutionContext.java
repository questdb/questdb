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

package io.questdb.test.cairo;

import io.questdb.cairo.CairoEngine;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlExecutionContextImpl;

/**
 * Test-only {@link SqlExecutionContextImpl} that detects explicit {@link #setQueryEngine(QueryEngine)} calls made
 * by test code (in any package) so {@link TestExecutionMode} stops randomizing the query engine for the remainder
 * of that test. Production code that temporarily switches and restores the context engine (such as
 * {@code SqlCompilerImpl} for {@code query_engine(...)} hints, {@code ExplainPlanFactory}, {@code QueryProgress},
 * {@code PGConnectionContext}, or {@code JsonQueryProcessor}) does not trigger pinning.
 */
public class TestSqlExecutionContext extends SqlExecutionContextImpl {
    private static final StackWalker CALLER_WALKER = StackWalker.getInstance();

    public TestSqlExecutionContext(CairoEngine engine, int sharedWorkerCount) {
        super(engine, sharedWorkerCount);
    }

    @Override
    public void setQueryEngine(QueryEngine queryEngine) {
        super.setQueryEngine(queryEngine);
        if (TestExecutionMode.isRandomEngine() && !TestExecutionMode.isEnginePinnedOrObserved()) {
            if (isCalledFromTestCode()) {
                TestExecutionMode.pinEngine();
            }
        }
    }

    public void setQueryEngineUnpinned(QueryEngine queryEngine) {
        super.setQueryEngine(queryEngine);
    }

    private static boolean isCalledFromTestCode() {
        return CALLER_WALKER.walk(frames -> frames
                .skip(2)
                .findFirst()
                .map(frame -> !isProductionOrHarnessCaller(frame.getClassName()))
                .orElse(false));
    }

    private static boolean isProductionOrHarnessCaller(String className) {
        return className.startsWith("io.questdb.griffin.")
                || className.startsWith("io.questdb.cutlass.")
                || className.startsWith("io.questdb.cairo.")
                || className.startsWith("io.questdb.mp.")
                || className.equals("io.questdb.test.cairo.TestSqlExecutionContext")
                || className.equals("io.questdb.test.QueryAssertion")
                || className.equals("io.questdb.test.AbstractCairoTest");
    }
}
