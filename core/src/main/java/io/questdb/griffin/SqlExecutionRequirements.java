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

import io.questdb.cairo.CairoException;
import io.questdb.griffin.batch.expr.HostFunctionFactory;
import io.questdb.griffin.plan.logical.BottomUpPlanVisitor;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.PlanExpressionVisitor;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.RequirementFact;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.std.Chars;
import io.questdb.std.FiberLocal;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

public final class SqlExecutionRequirements implements Mutable {
    /**
     * The function lists database objects, or reads their metadata, as far as the security context
     * of the caller allows: it returns only the objects the caller may see (see
     * {@link io.questdb.cairo.SecurityContext#isTableVisible(io.questdb.cairo.TableToken)}), or it
     * lists them to admins only. The SHOW statements that list objects or read their metadata count
     * as such functions, see {@link FunctionResolver#addStatementRequirements}.
     * <p>
     * A materialized or live view refreshes detached from any caller, under a context that sees
     * every object, protected ones included. Every reader of the view reads what the refresh saw, and
     * SELECT on the view is the only control over who does. So a materialized or live view may use
     * such a function only where a SYSTEM ADMIN writes it, in the view's own SQL: CREATE requires
     * SYSTEM ADMIN, and CREATE and the refresh alike reject the function when it comes from a regular
     * view that the SQL reads, because anyone who may alter that view can change what it reads after
     * CREATE. The refresh compiles the stored SQL and its views anew, so it is where that rule holds.
     * A system view counts as the view's own SQL: no user may alter, replace or drop it, so what it
     * reads is fixed when the SYSTEM ADMIN creates the materialized or live view.
     */
    public static final int DISCLOSES_OBJECTS = 1 << 2;
    public static final int NONE = 0;
    /**
     * The function needs the Enterprise security context of the caller, which the refresh of a
     * materialized or live view does not have, or it has side effects. Materialized and live views
     * reject such a function, at CREATE and at refresh alike.
     */
    public static final int REQUIRES_ENTERPRISE_SECURITY_CONTEXT = 1 << 1;
    public static final int REQUIRES_LIVE_WAL_PROGRESS = 1;

    private static final int IS_SOURCE = 1 << 29;
    private static final int IS_STATEMENT = 1 << 30;
    private static final int IS_VIEW_ALTERABLE = 1 << 28;
    private static final ExpressionVisitor ROW_DEPENDENCY = SqlExecutionRequirements::visitRowDependency;
    private static final ExpressionVisitor ROW_OR_SUBQUERY_DEPENDENCY = SqlExecutionRequirements::visitRowOrSubqueryDependency;
    private static final int STORED_VIEW_REQUIREMENTS = DISCLOSES_OBJECTS | REQUIRES_ENTERPRISE_SECURITY_CONTEXT;
    private static final ExpressionVisitor WAL_DEPENDENCY = SqlExecutionRequirements::visitWalDependency;
    private static final FiberLocal<AdministrativeCallVisitor> tlAdminCallVisitor = new FiberLocal<>(AdministrativeCallVisitor::new);
    private static final FiberLocal<ObservedCallPlanVisitor> tlObservedCallPlanVisitor = new FiberLocal<>(ObservedCallPlanVisitor::new);
    private static final FiberLocal<ObservedPlanVisitor> tlObservedPlanVisitor = new FiberLocal<>(ObservedPlanVisitor::new);
    private static final FiberLocal<ObservedSubqueryCallPlanVisitor> tlObservedSubqueryCallPlanVisitor = new FiberLocal<>(ObservedSubqueryCallPlanVisitor::new);
    private static final FiberLocal<ObservedSubqueryPlanVisitor> tlObservedSubqueryPlanVisitor = new FiberLocal<>(ObservedSubqueryPlanVisitor::new);
    private static final FiberLocal<WalReadVisitor> tlWalReadVisitor = new FiberLocal<>(WalReadVisitor::new);
    // the requirements of each deferred function or SHOW statement, with the IS_* facts about it
    private final IntList deferred = new IntList();
    private final ObjList<String> deferredNames = new ObjList<>();
    private final IntList deferredPositions = new IntList();
    private final ObjList<String> deferredViewNames = new ObjList<>();
    private int liveWalProgressPosition = -1;

    /**
     * Throws when a materialized or live view may not store the result of a function, or a SHOW
     * statement, with the given requirements, see {@link #DISCLOSES_OBJECTS} and
     * {@link #REQUIRES_ENTERPRISE_SECURITY_CONTEXT}. The context compiles the SQL of the view, at
     * CREATE or at refresh.
     *
     * @param requirements     the requirements of the function or statement
     * @param position         where the requirements surface in the compiled SQL
     * @param name             the name of the function, or the SHOW statement
     * @param isStatement      whether name is a SHOW statement rather than a function
     * @param view             the view that the function or statement is written in, or null when the
     *                         compiled SQL itself writes it; a system view counts as the compiled SQL
     * @param executionContext the context compiling the SQL of the materialized or live view
     * @throws SqlException when the view may not store the result
     */
    public static void checkStoredView(
            int requirements,
            int position,
            CharSequence name,
            boolean isStatement,
            @Nullable SqlExecutionContext.TableFunctionView view,
            SqlExecutionContext executionContext
    ) throws SqlException {
        checkStoredView(requirements, position, name, isStatement, viewNameOf(view), isAlterable(view), executionContext);
    }

    /**
     * Throws when a PIVOT IN subquery that derives an ordinary view's metadata may not use the function, or the
     * SHOW statement, the fact records: one that needs the Enterprise security context of the caller, see
     * {@link #REQUIRES_ENTERPRISE_SECURITY_CONTEXT}. The view compiler runs that subquery again, detached from
     * any caller, whenever it recompiles the view. No fact, or a fact of another requirement, passes. Binding
     * checks the calls and SHOW statements of the subquery itself as it admits them, see
     * {@link FunctionResolver}. A sub-query nested in that subquery runs only the calls, table functions and
     * SHOW statements its generated plan keeps, so code generation checks those where it adopts, builds or takes
     * them, see {@link FunctionInstantiator} and {@link TableFunctionSources}, and the batch engine checks the calls
     * of a plan before it generates it, see {@link #checkViewMetadataPlan}.
     *
     * @param fact the call or statement, or null
     * @throws SqlException when the subquery may not use the function or statement
     */
    public static void checkViewMetadataSubquery(@Nullable RequirementFact fact) throws SqlException {
        if (fact != null && fact.isAdministrative()) {
            throw administrativeCallRejected(fact.getPosition(), fact.isStatement()).put("view PIVOT IN subquery: ").put(fact.getName());
        }
    }

    /**
     * Throws at the first call of {@code plan}, bottom up, that a PIVOT IN subquery may not use where it derives an
     * ordinary view's metadata, see {@link #checkViewMetadataSubquery}. The walk does not enter a sub-query, whose plan
     * is checked as it generates.
     */
    public static void checkViewMetadataPlan(LogicalPlan plan) throws SqlException {
        final AdministrativeCallVisitor visitor = tlAdminCallVisitor.get();
        final RequirementFact previous = visitor.first;
        visitor.first = null;
        final RequirementFact found;
        try {
            plan.walkBottomUp(visitor);
            found = visitor.first;
        } finally {
            visitor.first = previous;
        }
        checkViewMetadataSubquery(found);
    }

    /**
     * Whether the batch engine may compute the expression for a batch of rows before whatever reads its values: it draws
     * no random value, and no one can tell when it runs, see {@link #isObserved}.
     */
    public static boolean isComputedAhead(BoundExpression expression) {
        return (expression.getFunctionFlags() & BoundExpression.RANDOM) == 0 && !isObserved(expression);
    }

    /**
     * Whether the expression may evaluate for other rows, more often or at another time than the query has it: it keeps
     * its value for a row while the execution lasts, and no one can tell when it runs, see
     * {@link #isObservedIncludingSubqueries(BoundExpression)}.
     */
    public static boolean isMovable(BoundExpression expression) {
        return LogicalPlans.isStableWithinExecution(expression) && !isObservedIncludingSubqueries(expression);
    }

    public static boolean isMovable(ObjList<? extends BoundExpression> expressions) {
        for (int i = 0, n = expressions.size(); i < n; i++) {
            if (!isMovable(expressions.getQuick(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the expression calls a function of an extension whose calls have an effect, so that others can count them,
     * see {@link HostFunctionFactory#canReadAhead}.
     */
    public static boolean hasObservedCall(BoundExpression expression) {
        return !expression.walk(ROW_DEPENDENCY);
    }

    /**
     * Whether any expression read by {@code plan} or its subtree calls an observed host function, see
     * {@link #hasObservedCall(BoundExpression)}.
     */
    public static boolean hasObservedCall(LogicalPlan plan) {
        return tlObservedCallPlanVisitor.get().matches(plan);
    }

    /**
     * Whether {@code expression} calls an observed host function directly or inside any nested subquery (including
     * uncorrelated scalar subqueries). Used by elimination and deduplication passes that must not drop or merge
     * subqueries whose execution has observable host side effects.
     */
    public static boolean hasObservedCallIncludingSubqueries(BoundExpression expression) {
        return !expression.walk(ROW_OR_SUBQUERY_DEPENDENCY);
    }

    /**
     * Whether any expression read by {@code plan} or its subtree (including nested subqueries) calls an observed
     * host function.
     */
    public static boolean hasObservedCallIncludingSubqueries(LogicalPlan plan) {
        return tlObservedSubqueryCallPlanVisitor.get().matches(plan);
    }

    /**
     * Whether others can tell when, and for which rows, the expression evaluates: it waits for WAL progress, or has an
     * observed call, see {@link #hasObservedCall}. Uncorrelated subqueries evaluate once per execution and do not make
     * their enclosing row expression row-observed; use {@link #isObservedIncludingSubqueries(BoundExpression)} where
     * dropping or merging an uncorrelated subquery must still be prevented.
     */
    public static boolean isObserved(BoundExpression expression) {
        return requiresLiveWalProgress(expression) || hasObservedCall(expression);
    }

    /**
     * Whether any expression read by {@code plan} or its subtree is observed, see {@link #isObserved(BoundExpression)}.
     */
    public static boolean isObserved(LogicalPlan plan) {
        return tlObservedPlanVisitor.get().matches(plan);
    }

    /**
     * Whether {@code expression} waits for WAL progress or calls an observed host function, including inside any
     * nested uncorrelated subquery.
     */
    public static boolean isObservedIncludingSubqueries(BoundExpression expression) {
        return requiresLiveWalProgress(expression) || hasObservedCallIncludingSubqueries(expression);
    }

    /**
     * Whether any expression read by {@code plan} or its subtree (including nested uncorrelated subqueries) waits for
     * WAL progress or calls an observed host function.
     */
    public static boolean isObservedIncludingSubqueries(LogicalPlan plan) {
        return tlObservedSubqueryPlanVisitor.get().matches(plan);
    }

    /**
     * Whether {@code call} itself (not descending into its arguments) waits for WAL progress or is an observed host
     * function call.
     */
    public static boolean isObservedCall(FunctionExpression call) {
        return (call.getOverload().getFactory().getExecutionRequirements() & REQUIRES_LIVE_WAL_PROGRESS) != 0
                || call.getOverload().getImplementation() instanceof HostFunctionFactory function && !function.canReadAhead();
    }

    public static boolean requiresLiveWalProgress(BoundExpression expression) {
        return !expression.walk(WAL_DEPENDENCY);
    }

    public static boolean requiresLiveWalProgress(LogicalPlan plan) {
        return tlWalReadVisitor.get().matches(plan);
    }

    private static TreeWalk visitRowDependency(BoundExpression expression) {
        if (expression instanceof FunctionExpression call
                && call.getOverload().getImplementation() instanceof HostFunctionFactory function
                && !function.canReadAhead()) {
            return TreeWalk.STOP;
        }
        // Only a correlated subquery executes per outer row; an uncorrelated scalar subquery runs once per execution
        // and shares its value across workers, so it does not make the enclosing row expression row-observed.
        if (expression instanceof CursorExpression cursor
                && cursor.getSubquery().isCorrelated()
                && hasObservedCallIncludingSubqueries(cursor.getPlan())) {
            return TreeWalk.STOP;
        }
        return TreeWalk.CONTINUE;
    }

    private static TreeWalk visitRowOrSubqueryDependency(BoundExpression expression) {
        if (expression instanceof FunctionExpression call
                && call.getOverload().getImplementation() instanceof HostFunctionFactory function
                && !function.canReadAhead()) {
            return TreeWalk.STOP;
        }
        if (expression instanceof CursorExpression cursor && hasObservedCallIncludingSubqueries(cursor.getPlan())) {
            return TreeWalk.STOP;
        }
        return TreeWalk.CONTINUE;
    }

    private static TreeWalk visitWalDependency(BoundExpression expression) {
        if (expression instanceof FunctionExpression call
                && (call.getOverload().getFactory().getExecutionRequirements() & REQUIRES_LIVE_WAL_PROGRESS) != 0) {
            return TreeWalk.STOP;
        }
        if (expression instanceof CursorExpression cursor && requiresLiveWalProgress(cursor.getPlan())) {
            return TreeWalk.STOP;
        }
        return TreeWalk.CONTINUE;
    }

    public void add(int requirements, int position) {
        if ((requirements & REQUIRES_LIVE_WAL_PROGRESS) != 0 && liveWalProgressPosition < 0) {
            liveWalProgressPosition = position;
        }
    }

    /**
     * Decides the functions and SHOW statements {@link #defer} recorded while CREATE MATERIALIZED VIEW bound its SQL,
     * in the order the materialized view rejects them: of the table functions and SHOW statements, an administrative
     * one first, then a catalogue one from a view users may alter, then any other catalogue one; then the first
     * other function the view may not store, in the order binding created them, unless binding created a
     * non-deterministic function before it, which the materialized view rejects instead.
     *
     * @param nonDeterministicCallIndex the number of functions and SHOW statements recorded before binding created
     *                                  its first non-deterministic function, or -1 when it created none
     * @param nonDeterministicCall      the fact of that non-deterministic function, or null when binding created none
     * @throws SqlException when the materialized view may not store the result of a recorded function or statement
     */
    public void checkDeferred(
            int nonDeterministicCallIndex,
            @Nullable RequirementFact nonDeterministicCall,
            SqlExecutionContext executionContext
    ) throws SqlException {
        int alterableSource = -1;
        int catalogueSource = -1;
        for (int i = 0, n = deferred.size(); i < n; i++) {
            final int requirements = deferred.getQuick(i);
            if ((requirements & IS_SOURCE) != 0) {
                if ((requirements & REQUIRES_ENTERPRISE_SECURITY_CONTEXT) != 0) {
                    checkDeferredAt(i, executionContext);
                }
                if (catalogueSource < 0) {
                    catalogueSource = i;
                }
                if (alterableSource < 0 && (requirements & IS_VIEW_ALTERABLE) != 0) {
                    alterableSource = i;
                }
            }
        }
        if (catalogueSource > -1) {
            checkDeferredAt(alterableSource > -1 ? alterableSource : catalogueSource, executionContext);
        }
        for (int i = 0, n = deferred.size(); i < n; i++) {
            if ((deferred.getQuick(i) & IS_SOURCE) == 0) {
                try {
                    checkDeferredAt(i, executionContext);
                } catch (SqlException e) {
                    if (nonDeterministicCall != null && nonDeterministicCallIndex <= i) {
                        throw SqlException.nonDeterministicColumn(nonDeterministicCall.getPosition(), nonDeterministicCall.getName(),
                                objectKind(executionContext));
                    }
                    throw e;
                }
            }
        }
    }

    @Override
    public void clear() {
        deferred.clear();
        deferredNames.clear();
        deferredPositions.clear();
        deferredViewNames.clear();
        liveWalProgressPosition = -1;
    }

    /**
     * Records a function, or a SHOW statement, the materialized view may not store, for
     * {@link #checkDeferred} to decide once binding finished.
     *
     * @param view the view that the function or statement is written in, or null when the compiled
     *             SQL itself writes it; a system view counts as the compiled SQL
     */
    public void defer(
            int requirements,
            int position,
            CharSequence name,
            boolean isStatement,
            @Nullable SqlExecutionContext.TableFunctionView view
    ) {
        if ((requirements & STORED_VIEW_REQUIREMENTS) == 0) {
            return;
        }
        deferred.add((requirements & STORED_VIEW_REQUIREMENTS) | (isStatement ? IS_STATEMENT | IS_SOURCE : 0) | (isAlterable(view) ? IS_VIEW_ALTERABLE : 0));
        deferredNames.add(Chars.toString(name));
        deferredPositions.add(position);
        deferredViewNames.add(viewNameOf(view));
    }

    /**
     * The number of functions and SHOW statements deferred so far, to pass to {@link #markSources(int)}.
     */
    public int getDeferredCount() {
        return deferred.size();
    }

    /**
     * The position of the first function that requires {@link #REQUIRES_LIVE_WAL_PROGRESS}, or -1.
     */
    public int getLiveWalProgressPosition() {
        return liveWalProgressPosition;
    }

    /**
     * Marks the functions and SHOW statements deferred since {@code deferredCount} as parts of a table function or a
     * SHOW statement, which the materialized view decides before any other function.
     */
    public void markSources(int deferredCount) {
        for (int i = deferredCount, n = deferred.size(); i < n; i++) {
            deferred.setQuick(i, deferred.getQuick(i) | IS_SOURCE);
        }
    }

    private static SqlException administrativeCallRejected(int position, boolean isStatement) {
        return SqlException.functionNotAllowed(position)
                .put(isStatement ? "administrative statement" : "administrative function")
                .put(" cannot be used in ");
    }

    private static void checkStoredView(
            int requirements,
            int position,
            CharSequence name,
            boolean isStatement,
            @Nullable CharSequence viewName,
            boolean isViewAlterable,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final CharSequence objectKind = objectKind(executionContext);
        if ((requirements & REQUIRES_ENTERPRISE_SECURITY_CONTEXT) != 0) {
            throw administrativeCallRejected(position, isStatement).put(objectKind).put(": ").put(name);
        }
        if ((requirements & DISCLOSES_OBJECTS) == 0) {
            return;
        }
        final CharSequence what = isStatement ? "catalogue statement" : "catalogue function";
        if (isViewAlterable) {
            // The definition of a regular view may change after CREATE, by anyone who may alter it,
            // and the refresh would store what the changed definition lists, see DISCLOSES_OBJECTS.
            throw SqlException.functionNotAllowed(position)
                    .put(what)
                    .put(" from view ")
                    .put(viewName)
                    .put(" cannot be used in ")
                    .put(objectKind)
                    .put(": ")
                    .put(name);
        }
        if (executionContext.isMatViewRefresh() || executionContext.isLiveViewRefresh()) {
            // the refresh compiles what CREATE accepted, it has no caller to authorize
            return;
        }
        try {
            // Not isSystemAdmin(): the built-in admin stays one after it assumes a service account,
            // whose permissions decide from then on.
            executionContext.getSecurityContext().authorizeSystemAdmin();
        } catch (CairoException e) {
            if (!e.isAuthorizationError()) {
                throw e;
            }
            final SqlException exception = SqlException.functionNotAllowed(position).put(what);
            if (viewName != null) {
                // a system view, whose SQL the principal did not write
                exception.put(" from view ").put(viewName);
            }
            throw exception
                    .put(" cannot be used in ")
                    .put(objectKind)
                    .put(" without SYSTEM ADMIN: ")
                    .put(name);
        }
    }

    // Whether users may alter the view that the function or statement is written in, and so change what it reads
    // after CREATE. No user may alter, replace or drop a system view, see DISCLOSES_OBJECTS.
    private static boolean isAlterable(@Nullable SqlExecutionContext.TableFunctionView view) {
        return view != null && !view.definition().getViewToken().isSystem();
    }

    private static CharSequence objectKind(SqlExecutionContext executionContext) {
        return executionContext.isLiveViewCompile() ? "live view" : "materialized view";
    }

    private static @Nullable String viewNameOf(@Nullable SqlExecutionContext.TableFunctionView view) {
        return view != null ? view.definition().getViewToken().getTableName() : null;
    }

    private void checkDeferredAt(int index, SqlExecutionContext executionContext) throws SqlException {
        final int requirements = deferred.getQuick(index);
        checkStoredView(requirements, deferredPositions.getQuick(index), deferredNames.getQuick(index),
                (requirements & IS_STATEMENT) != 0, deferredViewNames.getQuick(index), (requirements & IS_VIEW_ALTERABLE) != 0,
                executionContext);
    }

    private static final class AdministrativeCallVisitor implements BottomUpPlanVisitor, PlanExpressionVisitor {
        private @Nullable RequirementFact first;

        @Override
        public boolean visit(LogicalPlan plan) {
            plan.visitReads(this);
            return first == null;
        }

        @Override
        public int visitColumnId(int columnId, int position) {
            return columnId;
        }

        @Override
        public BoundExpression visitExpression(BoundExpression expression) {
            if (first == null) {
                first = RequirementFact.firstAdministrative(expression);
            }
            return expression;
        }
    }

    /**
     * Base plan visitor that shares a visited set across recursive subquery walks so nested subqueries
     * and shared CTE DAGs traverse in O(V + E) rather than O(2^D).
     */
    private abstract static class DeduplicatingPlanVisitor implements PlanVisitor, PlanExpressionVisitor {
        private final ObjHashSet<LogicalPlan> visited = new ObjHashSet<>();
        private int depth;
        private boolean isFound;

        @Override
        public final TreeWalk visit(LogicalPlan plan) {
            if (!visited.add(plan)) {
                return TreeWalk.SKIP_CHILDREN;
            }
            plan.visitReads(this);
            return isFound ? TreeWalk.STOP : TreeWalk.CONTINUE;
        }

        @Override
        public final int visitColumnId(int columnId, int position) {
            return columnId;
        }

        @Override
        public final BoundExpression visitExpression(BoundExpression expression) {
            if (!isFound && matchesExpression(expression)) {
                isFound = true;
            }
            return expression;
        }

        final boolean matches(LogicalPlan plan) {
            if (visited.contains(plan)) {
                return false;
            }
            final boolean previousFound = isFound;
            isFound = false;
            depth++;
            try {
                return !plan.walkTopDown(this);
            } finally {
                depth--;
                isFound = previousFound;
                if (depth == 0) {
                    visited.clear();
                }
            }
        }

        abstract boolean matchesExpression(BoundExpression expression);
    }

    private static final class ObservedCallPlanVisitor extends DeduplicatingPlanVisitor {
        @Override
        boolean matchesExpression(BoundExpression expression) {
            return hasObservedCall(expression);
        }
    }

    private static final class ObservedPlanVisitor extends DeduplicatingPlanVisitor {
        @Override
        boolean matchesExpression(BoundExpression expression) {
            return isObserved(expression);
        }
    }

    private static final class ObservedSubqueryCallPlanVisitor extends DeduplicatingPlanVisitor {
        @Override
        boolean matchesExpression(BoundExpression expression) {
            return hasObservedCallIncludingSubqueries(expression);
        }
    }

    private static final class ObservedSubqueryPlanVisitor extends DeduplicatingPlanVisitor {
        @Override
        boolean matchesExpression(BoundExpression expression) {
            return isObservedIncludingSubqueries(expression);
        }
    }

    private static final class WalReadVisitor extends DeduplicatingPlanVisitor {
        @Override
        boolean matchesExpression(BoundExpression expression) {
            return requiresLiveWalProgress(expression);
        }
    }
}
