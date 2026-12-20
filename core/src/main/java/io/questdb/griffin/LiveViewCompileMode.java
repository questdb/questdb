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

/**
 * The compile of a live view's SELECT that a context runs, see {@link SqlExecutionContext#getLiveViewCompileMode()}.
 * The code that starts the compile sets it for the whole compile, and resets it to {@link #NONE} once the compile ends.
 */
public enum LiveViewCompileMode {
    /**
     * No live view compile: the context compiles an ordinary statement.
     */
    NONE,
    /**
     * {@code CairoEngine.createLiveView} compiles the SELECT that CREATE LIVE VIEW stores. The rules on the window
     * calls of the SELECT and on the shape of its plan apply, and so do the checks of what the view stores: the parser
     * refuses a bind variable, and the compiler checks that the principal may read what the plan reads.
     */
    CREATE,
    /**
     * EXPLAIN CREATE LIVE VIEW plans the SELECT the statement defines. The rules on the window calls of the SELECT and
     * on the shape of its plan apply, as they do for CREATE; the statement stores nothing.
     */
    EXPLAIN,
    /**
     * {@code LiveViewRefreshJob} compiles the SELECT that CREATE accepted, which none of the rules checks again, on the
     * refresh context, see {@link SqlExecutionContext#isLiveViewRefresh()}, the only context that runs this compile.
     */
    REFRESH
}
