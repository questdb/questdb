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

package io.questdb.griffin.optimiser;

import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LeafPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OuterColumnExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanRewriter;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.UnaryPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.Chars;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Merges column projections into their consumers and moves sorts across the projections that keep
 * their keys. On request of {@link AggregateRewrite}, also moves a LIMIT below a projection over
 * an aggregate, on request of {@link ColumnPruning}, lets an aggregate read past the column
 * projections pruning finds beneath it, and on request of {@link LateralBodySimplification}, merges
 * the projections of the derived tables in a LATERAL body.
 */
final class ProjectionMerge implements OptimiserPass {
    private final OptimiserContext context;
    private final IntHashSet tmpIds;
    private final PlanRewriter columnProjectCollapses = this::collapseColumnProject;
    private ProjectPlan checkedProject;
    private final ExpressionVisitor passedColumnCheck = expression -> {
        if (expression instanceof ColumnExpression column) {
            final int index = checkedProject.getOutput().getColumnIndexById(column.getColumnId());
            return index >= 0 && checkedProject.getExpressions().getQuick(index) instanceof ColumnExpression passed
                    && passed.getDataType() == column.getDataType() ? TreeWalk.CONTINUE : TreeWalk.STOP;
        }
        return expression instanceof CursorExpression ? TreeWalk.STOP : TreeWalk.CONTINUE;
    };

    ProjectionMerge(OptimiserContext context, IntHashSet tmpIds) {
        this.context = context;
        this.tmpIds = tmpIds;
    }

    @Override
    public void clear() {
        checkedProject = null;
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        return plan.rewriteBottomUp(columnProjectCollapses);
    }

    @Override
    public String getName() {
        return "projection merge";
    }

    /**
     * A column projection that only selects uncast columns without qualifiers or a timestamp declaration.
     * When {@code isRenameAllowed} is true, accepts renamed columns only directly over a scan or filtered scan.
     */
    private static ProjectPlan absorbableProject(LogicalPlan input, boolean isRenameAllowed) {
        if (!(input instanceof ProjectPlan inner) || !LogicalPlans.isColumnProjection(inner) || inner.hasTimestampDeclaration()) {
            return null;
        }
        final OutputSchema innerInput = inner.getChild().getOutput();
        if (innerInput.hasColumnQualifiers()) {
            return null;
        }
        boolean isRenamed = false;
        for (int i = 0, n = inner.getExpressions().size(); i < n; i++) {
            final ColumnExpression column = (ColumnExpression) inner.getExpressions().getQuick(i);
            final int index = innerInput.getColumnIndexById(column.getColumnId());
            if (column.isCast() || index < 0) {
                return null;
            }
            if (!Chars.equals(inner.getOutput().getColumnName(i), innerInput.getColumnName(index))) {
                if (!isRenameAllowed) {
                    return null;
                }
                isRenamed = true;
            }
        }
        return !isRenamed || LogicalPlans.scanThroughFilter(inner.getChild()) != null ? inner : null;
    }

    /**
     * The projection that now reads a sort moved beneath it designates the column carrying the sort's designated
     * timestamp, the sort's first key.
     */
    private static void designateSortTimestamp(ProjectPlan project, SortPlan sort) {
        if (sort.getOutput().getTimestampIndex() >= 0) {
            project.getOutput().setTimestampIndex(LogicalPlans.projectedColumnIndex(project, sort.getOutput().getTimestampColumnId()));
        }
    }

    /**
     * The plan under the filters and sorts over it.
     */
    private static LogicalPlan filteredSource(LogicalPlan plan) {
        while (plan instanceof FilterPlan || plan instanceof SortPlan) {
            plan = plan.inputAt(0);
        }
        return plan;
    }

    /**
     * The column that an equality compares with an outer column; null for any other conjunct.
     */
    private static @Nullable ColumnExpression equatedColumn(BoundExpression conjunct) {
        if (!(conjunct instanceof FunctionExpression call) || !call.isEquality()) {
            return null;
        }
        final BoundExpression left = call.argumentAt(0);
        final BoundExpression right = call.argumentAt(1);
        return left instanceof ColumnExpression column && right instanceof OuterColumnExpression ? column
                : right instanceof ColumnExpression other && left instanceof OuterColumnExpression ? other : null;
    }

    private static boolean hasUnequatedOuterColumn(BoundExpression predicate) {
        if (predicate instanceof FunctionExpression call && call.isAnd()) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                if (hasUnequatedOuterColumn(call.argumentAt(i))) {
                    return true;
                }
            }
            return false;
        }
        return LogicalPlans.hasOuterColumn(predicate) && equatedColumn(predicate) == null;
    }

    private static boolean isCompleteColumnPermutation(ProjectPlan project, IntHashSet columnIds) {
        final OutputSchema input = project.getChild().getOutput();
        final int count = project.getExpressions().size();
        if (project.hasTimestampDeclaration() || count != input.getColumnCount() || !LogicalPlans.isColumnProjection(project)
                || LogicalPlans.hasRepeatedColumn(project, columnIds)) {
            return false;
        }
        for (int i = 0; i < count; i++) {
            final ColumnExpression column = (ColumnExpression) project.getExpressions().getQuick(i);
            final int index = input.getColumnIndexById(column.getColumnId());
            if (index < 0 || column.getDataType() != input.getColumnType(index)
                    || !Chars.equals(project.getOutput().getColumnName(i), input.getColumnName(index))) {
                return false;
            }
        }
        return true;
    }

    private static boolean isKeyedOnComputedValue(BoundExpression predicate, ProjectPlan project) {
        if (predicate instanceof FunctionExpression call && call.isAnd()) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                if (isKeyedOnComputedValue(call.argumentAt(i), project)) {
                    return true;
                }
            }
            return false;
        }
        final ColumnExpression column = equatedColumn(predicate);
        final int index = column != null ? project.getOutput().getColumnIndexById(column.getColumnId()) : -1;
        return index > -1 && !(project.getExpressions().getQuick(index) instanceof ColumnExpression);
    }

    /**
     * The sort orders a column projection of grouped rows by columns the projection passes through
     * unchanged, so it can order the grouped rows instead and let a column projection above it merge
     * with this one.
     */
    private static boolean isSortableBelow(ProjectPlan project, SortPlan sort, IntHashSet columnIds) {
        final LogicalPlan input = project.getChild();
        if (!(input instanceof AggregatePlan || input instanceof FillPlan)
                || sort.isMarkoutHorizon() || project.hasTimestampDeclaration() || !LogicalPlans.isColumnProjection(project)
                || LogicalPlans.hasRepeatedColumn(project, columnIds)) {
            return false;
        }
        final IntList ids = sort.getColumnIds();
        for (int i = 0, n = ids.size(); i < n; i++) {
            final int index = project.getOutput().getColumnIndexById(ids.getQuick(i));
            if (index < 0 || !(project.getExpressions().getQuick(index) instanceof ColumnExpression column) || column.isCast()) {
                return false;
            }
        }
        return true;
    }

    /**
     * Every sort key is an aggregate output the projection selects unchanged.
     */
    private static boolean isSortedBySelectedAggregateOutputs(SortPlan sort, ProjectPlan project, AggregatePlan aggregate) {
        final IntList ids = sort.getColumnIds();
        for (int i = 0, n = ids.size(); i < n; i++) {
            final int index = project.getOutput().getColumnIndexById(ids.getQuick(i));
            if (index < 0 || !(project.getExpressions().getQuick(index) instanceof ColumnExpression column) || column.isCast()
                    || aggregate.getOutput().getColumnIndexById(column.getColumnId()) < 0) {
                return false;
            }
        }
        return true;
    }

    /**
     * The expression reads only columns the projection passes through unchanged.
     */
    private boolean readsPassedColumns(BoundExpression expression, ProjectPlan project) {
        checkedProject = project;
        try {
            return expression.walk(passedColumnCheck);
        } finally {
            checkedProject = null;
        }
    }

    private static LogicalPlan skipSorts(LogicalPlan plan) {
        while (plan instanceof SortPlan sort) {
            plan = sort.getChild();
        }
        return plan;
    }

    private static LogicalPlan sortBelowProject(SortPlan sort, ProjectPlan project) {
        final IntList ids = sort.getColumnIds();
        for (int i = 0, n = ids.size(); i < n; i++) {
            ids.setQuick(i, ((ColumnExpression) project.getExpressions().getQuick(project.getOutput().getColumnIndexById(ids.getQuick(i)))).getColumnId());
        }
        sort.replaceInput(0, project.getChild());
        project.replaceInput(0, sort);
        designateSortTimestamp(project, sort);
        return project;
    }

    /**
     * A computing projection reads the input of a column projection beneath it directly.
     */
    private void absorbColumnProject(ProjectPlan project) {
        if (project.hasUpdateConversions()) {
            return;
        }
        final ProjectPlan inner = absorbableProject(project.getChild(), false);
        if (inner == null) {
            return;
        }
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            if (!LogicalPlans.readsOnly(project.getExpressions().getQuick(i), inner.getOutput())) {
                return;
            }
        }
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            project.getExpressions().setQuick(i, context.getRewriter().remapColumns(project.getExpressions().getQuick(i), inner));
        }
        project.replaceInput(0, inner.getChild());
    }

    /**
     * A grouping reads the input of a column projection beneath it directly, including scan/filter projections that
     * rename columns.
     */
    private void absorbColumnProject(GroupingPlan grouping) {
        final ProjectPlan inner = absorbableProject(grouping.getChild(), true);
        // The binder never groups by one column twice, and grouping sets roll each of two such keys up alone.
        // Restrict SampleByPlan absorption to scan/filter inputs so non-scan wrappers (e.g. LatestByPlan subqueries)
        // keep their boundary untouched.
        if (inner == null
                || grouping instanceof SampleByPlan && LogicalPlans.scanThroughFilter(inner.getChild()) == null
                || LogicalPlans.hasRepeatedColumn(inner, tmpIds)) {
            return;
        }
        final ObjList<BoundExpression> keys = grouping.getGroupingExpressions();
        final ObjList<FunctionExpression> calls = grouping.getAggregates();
        // A sub-query binds in a scope of its own, so it reads no column of the projection.
        for (int i = 0, n = keys.size(); i < n; i++) {
            if ((LogicalPlans.columnReads(keys.getQuick(i), inner.getOutput()) & LogicalPlans.READS_OTHER_COLUMN) != 0) {
                return;
            }
        }
        for (int i = 0, n = calls.size(); i < n; i++) {
            if ((LogicalPlans.columnReads(calls.getQuick(i), inner.getOutput()) & LogicalPlans.READS_OTHER_COLUMN) != 0) {
                return;
            }
        }
        if (grouping instanceof SampleByPlan sample && sample.getBucket() != null
                && (LogicalPlans.columnReads(sample.getBucket(), inner.getOutput()) & LogicalPlans.READS_OTHER_COLUMN) != 0) {
            return;
        }
        absorbColumnProject(grouping, inner, null);
    }

    /**
     * The filters and sorts of {@code plan} read the input of the column projection beneath them directly, and the
     * filters become part of the filter beneath the projection, if there is one; returns what replaces {@code plan}.
     */
    private LogicalPlan absorbColumnProject(LogicalPlan plan, ProjectPlan inner) throws SqlException {
        if (plan == inner) {
            return inner.getChild();
        }
        final LogicalPlan input = absorbColumnProject(plan.inputAt(0), inner);
        if (plan instanceof SortPlan sort) {
            final IntList ids = sort.getColumnIds();
            for (int i = 0, n = ids.size(); i < n; i++) {
                ids.setQuick(i, ((ColumnExpression) inner.getExpressions().getQuick(inner.getOutput().getColumnIndexById(ids.getQuick(i)))).getColumnId());
            }
            sort.replaceInput(0, input);
            return sort;
        }
        final FilterPlan filter = (FilterPlan) plan;
        return filterOver(input, filter, context.getRewriter().remapColumns(filter.getPredicate(), inner));
    }

    private LogicalPlan collapseColumnProject(LogicalPlan plan) throws SqlException {
        if (plan instanceof GroupingPlan grouping) {
            absorbColumnProject(grouping);
            return plan;
        }
        if (!(plan instanceof ProjectPlan project)) {
            return plan;
        }
        if (!LogicalPlans.isColumnProjection(project)) {
            absorbColumnProject(project);
            if (project.getChild() instanceof SortPlan sort
                    && !project.hasTimestampDeclaration()
                    && sort.getChild() instanceof JoinPlan
                    && !sort.isMarkoutHorizon()
                    && LogicalPlans.projectsSortKeys(project, sort)) {
                return sortOverProject(project, sort);
            }
            return plan;
        }
        if (project.getChild() instanceof SortPlan sort) {
            LogicalPlan input = sort.getChild();
            while (input instanceof ProjectPlan permutation && isCompleteColumnPermutation(permutation, tmpIds)) {
                input = permutation.getChild();
            }
            if (isCompleteColumnPermutation(project, tmpIds) && input instanceof AggregatePlan aggregate
                    && aggregate.getGroupingExpressions().size() > 0
                    || (input instanceof JoinPlan || sort.getChild() instanceof WindowPlan)
                    && !sort.isMarkoutHorizon() && LogicalPlans.projectsSortKeys(project, sort)) {
                return sortOverProject(project, sort);
            }
            if (sort.getChild() instanceof ProjectPlan grouped && isSortableBelow(grouped, sort, tmpIds)) {
                project.replaceInput(0, sortBelowProject(sort, grouped));
            }
        }
        while (true) {
            LogicalPlan input = project.getChild();
            // LIMIT observes rows and order, not a pure column mapping. Preserve
            // its position while composing projections on either side of it.
            LimitPlan boundary = null;
            while (input instanceof LimitPlan limit) {
                boundary = limit;
                input = limit.getChild();
            }
            if (!(input instanceof ProjectPlan inner) || !LogicalPlans.isColumnProjection(inner)) {
                return project;
            }
            // Generation elides an identity declaration over an undesignated input, which
            // leaves the result undesignated. Merging would designate it.
            if (project.hasTimestampDeclaration() && inner.getOutput().getTimestampIndex() < 0) {
                return project;
            }
            if (boundary != null) {
                boolean isIdentity = project.getExpressions().size() == inner.getExpressions().size()
                        && project.getOutput().getTimestampIndex() == inner.getOutput().getTimestampIndex();
                boolean hasComputedReference = false;
                for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
                    final ColumnExpression column = (ColumnExpression) project.getExpressions().getQuick(i);
                    isIdentity = isIdentity && column.getColumnId() == inner.getOutput().getColumnId(i)
                            && Chars.equals(project.getOutput().getColumnName(i), inner.getOutput().getColumnName(i));
                    if (!column.isDirectReference()) {
                        hasComputedReference = true;
                        for (int k = 0; k < i; k++) {
                            if (((ColumnExpression) project.getExpressions().getQuick(k)).getColumnId() == column.getColumnId()) {
                                return project;
                            }
                        }
                    }
                }
                // Identity projections disappear during generation. Moving their alias
                // mapping through LIMIT would instead move the surviving factory.
                if (isIdentity && hasComputedReference) {
                    return project;
                }
            }
            for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
                project.getExpressions().setQuick(i, context.getRewriter().remapColumns(project.getExpressions().getQuick(i), inner));
            }
            if (inner.hasTimestampDeclaration() && project.getOutput().getTimestampIndex() >= 0) {
                project.markTimestampDeclaration();
            }
            // Pruning already resolved duplicate timestamp aliases. Keep the outer
            // schema exactly. The rewrites a declaration boundary stops have run, so
            // the boundary can now merge without changing its observable metadata.
            if (boundary == null) {
                project.replaceInput(0, inner.getChild());
            } else {
                boundary.replaceInput(0, inner.getChild());
                LogicalPlans.deriveLimits(project.getChild());
            }
        }
    }

    /**
     * The plan under the predicate: the filter beneath its sorts takes the predicate, or {@code filter} does when there
     * is none.
     */
    private LogicalPlan filterOver(LogicalPlan plan, FilterPlan filter, BoundExpression predicate) throws SqlException {
        final LogicalPlan below = skipSorts(plan);
        if (below instanceof FilterPlan merged) {
            merged.of(merged.getChild(), context.getRewriter().combineConjunction(merged.getPredicate(), predicate, merged.getPosition()), merged.getPosition());
            return plan;
        }
        return filter.of(plan, predicate, filter.getPosition());
    }

    /**
     * The computing projection {@code inner} merges into the one over it, which selects each value {@code inner} computes
     * at most once, unchanged, and computes its own values only from columns {@code inner} passes through. A value it
     * does not select is one no other value of {@code inner} reads.
     */
    private boolean isComputingProjectMergeable(ProjectPlan project, ProjectPlan inner) {
        if (project.hasUpdateConversions() || project.hasTimestampDeclaration()
                || inner.hasUpdateConversions() || inner.hasTimestampDeclaration()) {
            return false;
        }
        final ObjList<BoundExpression> expressions = project.getExpressions();
        final ObjList<BoundExpression> innerExpressions = inner.getExpressions();
        final OutputSchema innerOutput = inner.getOutput();
        tmpIds.clear();
        for (int i = 0, n = expressions.size(); i < n; i++) {
            final BoundExpression expression = expressions.getQuick(i);
            if (expression instanceof ColumnExpression column) {
                final int index = innerOutput.getColumnIndexById(column.getColumnId());
                if (index < 0 || !(innerExpressions.getQuick(index) instanceof ColumnExpression)
                        && (column.isCast() || column.getDataType() != innerExpressions.getQuick(index).getDataType() || !tmpIds.add(column.getColumnId()))) {
                    return false;
                }
            } else if (!readsPassedColumns(expression, inner)) {
                return false;
            }
        }
        int computedCount = 0;
        for (int i = 0, n = innerExpressions.size(); i < n; i++) {
            if (!(innerExpressions.getQuick(i) instanceof ColumnExpression)) {
                computedCount++;
            }
        }
        if (tmpIds.size() < computedCount) {
            final OutputSchema input = inner.getChild().getOutput();
            for (int i = 0, n = innerExpressions.size(); i < n; i++) {
                if (!LogicalPlans.readsOnly(innerExpressions.getQuick(i), input)) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * The projection and the filters and sorts between it and {@code inner} read only columns {@code inner} passes
     * through unchanged.
     */
    private boolean isReadingPassedColumns(ProjectPlan project, ProjectPlan inner) {
        final ObjList<BoundExpression> expressions = project.getExpressions();
        for (int i = 0, n = expressions.size(); i < n; i++) {
            if (!readsPassedColumns(expressions.getQuick(i), inner)) {
                return false;
            }
        }
        for (LogicalPlan plan = project.getChild(); plan != inner; plan = plan.inputAt(0)) {
            if (plan instanceof FilterPlan filter) {
                if (!readsPassedColumns(filter.getPredicate(), inner)) {
                    return false;
                }
            } else {
                final IntList ids = ((SortPlan) plan).getColumnIds();
                for (int i = 0, n = ids.size(); i < n; i++) {
                    if (((ColumnExpression) inner.getExpressions().getQuick(inner.getOutput().getColumnIndexById(ids.getQuick(i)))).isCast()) {
                        return false;
                    }
                }
            }
        }
        return true;
    }

    private LogicalPlan sortOverProject(ProjectPlan project, SortPlan sort) throws SqlException {
        for (int i = 0, n = sort.getColumnIds().size(); i < n; i++) {
            sort.getColumnIds().setQuick(i, project.getOutput().getColumnId(LogicalPlans.projectedUncastColumnIndex(project, sort.getColumnIds().getQuick(i))));
        }
        project.replaceInput(0, sort.getChild());
        sort.replaceInput(0, collapseColumnProject(project));
        return sort;
    }

    /**
     * The aggregate reads the input of a column projection beneath it directly: the keys and the aggregate calls map
     * through the projection, which leaves the plan. {@code boundary} is the LIMIT the projection sits under, the last
     * of a chain of LIMITs between the aggregate and the projection, or null when the aggregate reads the projection
     * itself.
     */
    void absorbColumnProject(GroupingPlan grouping, ProjectPlan project, @Nullable UnaryPlan boundary) {
        final ObjList<BoundExpression> keys = grouping.getGroupingExpressions();
        final ObjList<FunctionExpression> calls = grouping.getAggregates();
        for (int i = 0, n = keys.size(); i < n; i++) {
            keys.setQuick(i, context.getRewriter().remapColumns(keys.getQuick(i), project));
        }
        for (int i = 0, n = calls.size(); i < n; i++) {
            calls.setQuick(i, (FunctionExpression) context.getRewriter().remapColumns(calls.getQuick(i), project));
        }
        if (grouping instanceof SampleByPlan sample && sample.getBucket() != null) {
            sample.setBucket(context.getRewriter().remapColumns(sample.getBucket(), project));
        }
        final int timestampIndex = project.getOutput().getColumnIndexById(grouping.getTimestampColumnId());
        if (timestampIndex >= 0) {
            grouping.setTimestampColumnId(((ColumnExpression) project.getExpressions().getQuick(timestampIndex)).getColumnId());
        }
        if (boundary == null) {
            grouping.replaceInput(0, project.getChild());
        } else {
            boundary.replaceInput(0, project.getChild());
            LogicalPlans.deriveLimits(grouping.getChild());
        }
    }

    /**
     * Moves a LIMIT, with the sort beneath it, below a projection over an aggregate, so the
     * projection computes only the rows the LIMIT keeps. A sort moves only when its keys are aggregate
     * outputs the projection selects.
     */
    LogicalPlan limitBelowProjection(LimitPlan limit, SortPlan sort, ProjectPlan project, AggregatePlan aggregate) {
        if (sort != null && !isSortedBySelectedAggregateOutputs(sort, project, aggregate)) {
            return limit;
        }
        final LogicalPlan below = sort == null ? aggregate : sort;
        if (sort != null) {
            final IntList ids = sort.getColumnIds();
            for (int i = 0, n = ids.size(); i < n; i++) {
                ids.setQuick(i, ((ColumnExpression) project.getExpressions().getQuick(project.getOutput().getColumnIndexById(ids.getQuick(i)))).getColumnId());
            }
            sort.replaceInput(0, aggregate);
        }
        limit.replaceInput(0, below);
        project.replaceInput(0, limit);
        if (sort != null) {
            designateSortTimestamp(project, sort);
        }
        return project;
    }

    /**
     * A computing projection over another computing projection reads the inner one's input directly
     * when it selects each value the inner one computes at most once, unchanged, and computes its own
     * values only from columns the inner one passes through.
     */
    void mergeComputingProject(ProjectPlan project, ProjectPlan inner) {
        if (!isComputingProjectMergeable(project, inner)) {
            return;
        }
        final ObjList<BoundExpression> expressions = project.getExpressions();
        final ObjList<BoundExpression> innerExpressions = inner.getExpressions();
        final OutputSchema innerOutput = inner.getOutput();
        for (int i = 0, n = expressions.size(); i < n; i++) {
            final BoundExpression expression = expressions.getQuick(i);
            final int index = expression instanceof ColumnExpression column ? innerOutput.getColumnIndexById(column.getColumnId()) : -1;
            expressions.setQuick(i, index >= 0 && !(innerExpressions.getQuick(index) instanceof ColumnExpression)
                    ? innerExpressions.getQuick(index) : context.getRewriter().remapColumns(expression, inner));
        }
        project.replaceInput(0, inner.getChild());
    }

    /**
     * Moves the filters between the projection and the computing one, {@code inner}, beneath {@code inner} when a filter
     * there reads an outer column that no equality satisfies: the decorrelation lifts such a filter out of the body only
     * when {@code inner} merges into the projection. The filters then compute the values they read of {@code inner}
     * themselves, so a filter that keys the body on such a value stays.
     */
    private void moveFiltersBelow(ProjectPlan project, ProjectPlan inner) throws SqlException {
        if (!(skipSorts(inner.getChild()) instanceof FilterPlan correlated) || !hasUnequatedOuterColumn(correlated.getPredicate())
                || !isComputingProjectMergeable(project, inner)) {
            return;
        }
        BoundExpression predicate = null;
        for (LogicalPlan plan = project.getChild(); plan != inner; plan = plan.inputAt(0)) {
            if (!(plan instanceof FilterPlan filter) || !LogicalPlans.isOrderIndependent(filter.getPredicate())
                    || isKeyedOnComputedValue(filter.getPredicate(), inner)) {
                return;
            }
            final BoundExpression substituted = context.getRewriter().trySubstituteProjection(filter.getPredicate(), inner);
            if (substituted == null || !LogicalPlans.isOrderIndependent(substituted)
                    || !LogicalPlans.readsOnly(substituted, inner.getChild().getOutput())) {
                return;
            }
            predicate = context.getRewriter().combineConjunction(substituted, predicate, substituted.getPosition());
        }
        inner.replaceInput(0, filterOver(inner.getChild(), (FilterPlan) project.getChild(), predicate));
        project.replaceInput(0, inner);
    }

    /**
     * Merges into the projection the one that a derived table nests beneath it, which first merges the one nested beneath
     * itself. A projection merges when nothing is between the two, a computing one as {@link #mergeComputingProject}
     * does, see also {@link #moveFiltersBelow}. One of plain columns over the rows of a table read or a join also moves
     * out from under the filters and sorts over it, whose filters join the filter beneath it. Returns whether only
     * projections, filters and sorts are between the projection and a table read or a join.
     */
    boolean mergeNestedProjections(ProjectPlan project) throws SqlException {
        final LogicalPlan source = filteredSource(project.getChild());
        if (!(source instanceof ProjectPlan inner)) {
            return source instanceof LeafPlan || source instanceof JoinPlan;
        }
        final boolean isOverSourceRows = mergeNestedProjections(inner);
        if (project.hasUpdateConversions() || project.hasTimestampDeclaration() || inner.hasTimestampDeclaration()
                || !isOverSourceRows && project.getChild() != inner) {
            return isOverSourceRows;
        }
        if (!LogicalPlans.isColumnProjection(inner)) {
            if (project.getChild() != inner) {
                moveFiltersBelow(project, inner);
            }
            if (project.getChild() == inner) {
                mergeComputingProject(project, inner);
            }
        } else if (isReadingPassedColumns(project, inner)) {
            final ObjList<BoundExpression> expressions = project.getExpressions();
            for (int i = 0, n = expressions.size(); i < n; i++) {
                expressions.setQuick(i, context.getRewriter().remapColumns(expressions.getQuick(i), inner));
            }
            project.replaceInput(0, absorbColumnProject(project.getChild(), inner));
        }
        return isOverSourceRows;
    }
}
