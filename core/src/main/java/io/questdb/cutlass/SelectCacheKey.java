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

package io.questdb.cutlass;

import io.questdb.cairo.SecurityContext;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * The key of a statement in the server-wide select and insert caches, which share compiled statements across
 * connections. It holds the select cache scope of the principal the statement runs for, see
 * {@link SecurityContext#getSelectCacheScope()}, the planner whose plans the key reaches (updated on compile via
 * {@link #ofCompiled(CompiledQuery)} so the statement returns to the key of its own planner even when a reload flips
 * the switch in between), the {@link QueryEngine}, and whether the consumer reads the page frames of its scan, see
 * {@link SqlExecutionContext#isPageFrameRead()}.
 * <p>
 * The logical-plan planner with {@link QueryEngine#LEGACY} and non-page-frame reads keys the shared {@code null} scope
 * by the SQL text itself, unless the client declared variables outside the text, see
 * {@link SqlExecutionContext#getQueryVariables()}, parameter type OIDs are attached, or the text starts with a NUL or
 * a SOH, as an HTTP client can send one. Every other key goes to the sink: a NUL, or a SOH for the legacy planner;
 * then, for a non-legacy engine, 'E' and the engine name after its length; then, for page-frame reads, 'F'; then, for
 * parameter type OIDs, 'P' and the OIDs after their count; then, for variables, 'V' and the variables after their
 * length; then the scope after its length, or a '-', which no length starts with, for the shared scope; then the SQL
 * text. So no planner, engine, page-frame flag, parameter types, variables, scope and text spell the key of another.
 */
public final class SelectCacheKey implements Mutable {
    private static final char LEGACY_PLANNER_MARKER = '\u0001';
    private static final char PLANNER_MARKER = '\u0000';
    private final StringSink sink = new StringSink();
    // the key the last key() or insertKey() call returned, or null once any component changed since
    private @Nullable CharSequence builtKey;
    private boolean isLegacyPlanner;
    private boolean isPageFrameRead;
    private @NotNull QueryEngine queryEngine = QueryEngine.LEGACY;
    private @Nullable CharSequence scope;

    public static CharSequence of(
            @NotNull QueryEngine engine,
            @Nullable CharSequence scope,
            @NotNull CharSequence sqlText,
            @NotNull StringSink sink
    ) {
        return of(engine, scope, sqlText, false, sink);
    }

    /**
     * The key of a plan compiled for a consumer that reads the page frames of its scan when {@code isPageFrameRead},
     * see {@link SqlExecutionContext#isPageFrameRead()}, which a plan compiled for rows does not serve, nor it such a
     * plan.
     */
    public static CharSequence of(
            @NotNull QueryEngine engine,
            @Nullable CharSequence scope,
            @NotNull CharSequence sqlText,
            boolean isPageFrameRead,
            @NotNull StringSink sink
    ) {
        return build(engine, scope, isPageFrameRead, false, sqlText, "", null, sink);
    }

    /**
     * Returns the key the last {@link #key} or {@link #insertKey} call returned, or null when none did since the key
     * took its scope, planner, engine and page-frame mode, or since a compile changed the planner. The key stays valid
     * while the SQL text and the variables it was built from stay unchanged.
     */
    public @Nullable CharSequence builtKey() {
        return builtKey;
    }

    @Override
    public void clear() {
        scope = null;
        isLegacyPlanner = false;
        isPageFrameRead = false;
        queryEngine = QueryEngine.LEGACY;
        builtKey = null;
    }

    /**
     * Holds the scope, planner, engine and page-frame mode of another key, for a statement that shares the plan of the
     * other's.
     */
    public void copyOf(@NotNull SelectCacheKey other) {
        scope = other.scope;
        isLegacyPlanner = other.isLegacyPlanner;
        isPageFrameRead = other.isPageFrameRead;
        queryEngine = other.queryEngine;
        builtKey = null;
    }

    public @NotNull QueryEngine getQueryEngine() {
        return queryEngine;
    }

    /**
     * Returns the insert cache key of the SQL text for the planner and engine this key holds. The insert caches share a
     * statement across principals, so the key carries no scope.
     */
    public CharSequence insertKey(@NotNull CharSequence sqlText) {
        return builtKey = build(queryEngine, null, false, isLegacyPlanner, sqlText, "", null, sink);
    }

    /**
     * Returns the select cache key of the SQL text in the scope and for the planner, engine and page-frame mode this
     * key holds.
     */
    public CharSequence key(@NotNull CharSequence sqlText) {
        return builtKey = build(queryEngine, scope, isPageFrameRead, isLegacyPlanner, sqlText, "", null, sink);
    }

    /**
     * Returns the select cache key of the SQL text compiled with the variables the client declared outside it, see
     * {@link SqlExecutionContext#getQueryVariables()}, in the scope and for the planner, engine and page-frame mode
     * this key holds. The compiled statement holds the values of the variables, so the same text with other values
     * takes another key. Without variables, the key is the one {@link #key(CharSequence)} returns.
     */
    public CharSequence key(@NotNull CharSequence sqlText, @NotNull CharSequence variables) {
        return builtKey = build(queryEngine, scope, isPageFrameRead, isLegacyPlanner, sqlText, variables, null, sink);
    }

    /**
     * Returns the select cache key of the SQL text qualified by explicit parameter type OIDs (e.g. PGWire batch plans
     * compiled against client-specified parameter types).
     */
    public CharSequence key(@NotNull CharSequence sqlText, @Nullable IntList parameterTypeOIDs) {
        return builtKey = build(queryEngine, scope, isPageFrameRead, isLegacyPlanner, sqlText, "", parameterTypeOIDs, sink);
    }

    /**
     * Starts the lookup of a statement the context runs: holds the engine, select cache scope of the context's
     * principal, planner the server names now, and page-frame read mode.
     */
    public SelectCacheKey of(@NotNull SqlExecutionContext executionContext) {
        return of(executionContext, executionContext.isPageFrameRead());
    }

    /**
     * Starts the lookup of a statement the context runs, overriding whether the consumer reads the page frames of its
     * scan.
     */
    public SelectCacheKey of(@NotNull SqlExecutionContext executionContext, boolean isPageFrameRead) {
        return of(
                executionContext.getQueryEngine(),
                executionContext.getSecurityContext().getSelectCacheScope(),
                executionContext.getCairoEngine().getConfiguration().isSqlLegacyPlannerEnabled(),
                isPageFrameRead
        );
    }

    /**
     * Holds the scope, which must be immutable, see {@link SecurityContext#getSelectCacheScope()}, and the planner.
     */
    public SelectCacheKey of(@Nullable CharSequence scope, boolean isLegacyPlanner) {
        return of(QueryEngine.LEGACY, scope, isLegacyPlanner, false);
    }

    /**
     * Holds the engine, immutable scope, planner and page-frame read mode.
     */
    public SelectCacheKey of(
            @NotNull QueryEngine queryEngine,
            @Nullable CharSequence scope,
            boolean isLegacyPlanner,
            boolean isPageFrameRead
    ) {
        this.queryEngine = queryEngine;
        this.scope = scope;
        this.isLegacyPlanner = isLegacyPlanner;
        this.isPageFrameRead = isPageFrameRead;
        builtKey = null;
        return this;
    }

    /**
     * Holds the planner that compiled the query, the one whose key the statement returns to. When it differs from the
     * planner the key held, a key built before reaches the plans of the other planner, and {@link #builtKey()} drops
     * it.
     */
    public void ofCompiled(@NotNull CompiledQuery compiledQuery) {
        final boolean isCompiledByLegacyPlanner = !compiledQuery.isCompiledByLogicalPlanner();
        if (isCompiledByLegacyPlanner != isLegacyPlanner) {
            isLegacyPlanner = isCompiledByLegacyPlanner;
            builtKey = null;
        }
    }

    private static CharSequence build(
            @NotNull QueryEngine queryEngine,
            @Nullable CharSequence scope,
            boolean isPageFrameRead,
            boolean isLegacyPlanner,
            @NotNull CharSequence sqlText,
            @NotNull CharSequence variables,
            @Nullable IntList parameterTypeOIDs,
            @NotNull StringSink sink
    ) {
        final boolean hasParamTypes = parameterTypeOIDs != null && parameterTypeOIDs.size() > 0;
        if (scope == null
                && !isLegacyPlanner
                && queryEngine == QueryEngine.LEGACY
                && !isPageFrameRead
                && !hasParamTypes
                && variables.length() == 0
                && !startsWithMarker(sqlText)) {
            return sqlText;
        }
        sink.clear();
        sink.put(isLegacyPlanner ? LEGACY_PLANNER_MARKER : PLANNER_MARKER);
        if (queryEngine != QueryEngine.LEGACY) {
            final String engineName = queryEngine.getName();
            sink.put('E').put(engineName.length()).put(':').put(engineName);
        }
        if (isPageFrameRead) {
            sink.put('F');
        }
        if (hasParamTypes) {
            final int n = parameterTypeOIDs.size();
            sink.put('P').put(n).put(':');
            for (int i = 0; i < n; i++) {
                sink.put(parameterTypeOIDs.getQuick(i)).put(':');
            }
        }
        if (variables.length() > 0) {
            sink.put('V').put(variables.length()).put(':').put(variables);
        }
        if (scope == null) {
            sink.put('-');
        } else {
            sink.put(scope.length()).put(':').put(scope);
        }
        sink.put(sqlText);
        return sink;
    }

    private static boolean startsWithMarker(@NotNull CharSequence sqlText) {
        if (sqlText.length() == 0) {
            return false;
        }
        final char c = sqlText.charAt(0);
        return c == PLANNER_MARKER || c == LEGACY_PLANNER_MARKER;
    }
}
