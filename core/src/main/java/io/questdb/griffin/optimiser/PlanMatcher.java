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

import io.questdb.cairo.view.ViewRead;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.TableFunctionSources;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanHints;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.Subquery;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.Chars;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Tells whether two plans of a statement, which it states twice, compute the same rows: they read the same tables
 * under the same conditions and compute the same columns, whatever the names and the ids of the columns and the order
 * of the conditions. It pairs each column of the second plan with its twin of the first one. A plan of a kind that it
 * does not compare is the same as no other plan, and neither is an expression that an outer row decides, or that has
 * another value each time it evaluates.
 */
final class PlanMatcher implements Mutable {
    private static final int TWIN_ABSENT = Integer.MIN_VALUE;
    private final ObjList<BoundExpression> conjuncts = new ObjList<>();
    private final EqualColumns equalColumns;
    private final TableFunctionSources functionSources;
    private final ObjList<JoinInput> joinSteps = new ObjList<>();
    // nested snapshots for mark/commit/rollback: quadruples of (scansSize, joinStepsSize, twinLogSize, matchedSubqueriesSize)
    private final IntList marks = new IntList();
    private final ObjList<Subquery> matchedSubqueries = new ObjList<>();
    /**
     * The steps of the second plans whose build side a hint names, each the same as the one of {@link #joinSteps}.
     */
    private final ObjList<JoinInput> otherJoinSteps = new ObjList<>();
    private final ObjList<Subquery> otherMatchedSubqueries = new ObjList<>();
    private final ObjList<ScanPlan> otherScans = new ObjList<>();
    /**
     * The column of the output of a projection that passes each column of its input on, by column id.
     */
    private final IntIntHashMap passedIds = new IntIntHashMap();
    private final PlanHints planHints;
    private final ObjList<ScanPlan> scans = new ObjList<>();
    /**
     * The twin of each column of the second plans, by column id.
     */
    private final IntIntHashMap twinIds = new IntIntHashMap();
    // undo log for twinIds while a mark is active: pairs of (otherColumnId, previousTwinId or TWIN_ABSENT)
    private final IntList twinLog = new IntList();
    private boolean isVolatileAllowed;

    /**
     * {@code equalColumns}: the columns of the first plans that hold the same values, any of which stands for the
     * others.
     */
    PlanMatcher(TableFunctionSources functionSources, PlanHints planHints, EqualColumns equalColumns) {
        this.functionSources = functionSources;
        this.planHints = planHints;
        this.equalColumns = equalColumns;
    }

    /**
     * Forgets the pairs of columns.
     */
    @Override
    public void clear() {
        conjuncts.clear();
        joinSteps.clear();
        marks.clear();
        matchedSubqueries.clear();
        otherJoinSteps.clear();
        otherMatchedSubqueries.clear();
        otherScans.clear();
        passedIds.clear();
        scans.clear();
        twinIds.clear();
        twinLog.clear();
        isVolatileAllowed = false;
    }

    private static boolean isSameSets(ObjList<IntList> sets, ObjList<IntList> otherSets) {
        if (sets.size() != otherSets.size()) {
            return false;
        }
        for (int i = 0, n = sets.size(); i < n; i++) {
            if (!sets.getQuick(i).equals(otherSets.getQuick(i))) {
                return false;
            }
        }
        return true;
    }

    private static boolean isSameView(@Nullable ViewRead view, @Nullable ViewRead other) {
        return view == other || view != null && other != null && view.getDefinition() == other.getDefinition() && view.getDefinition() != null
                && !view.isReadOverridden() && !other.isReadOverridden();
    }

    /**
     * Whether the plan is a projection that passes columns of its input on as they are.
     */
    private static boolean isSelection(LogicalPlan plan) {
        return plan instanceof ProjectPlan project && !project.hasTimestampDeclaration() && LogicalPlans.isPlainColumnProjection(project);
    }

    /**
     * Whether the columns are twins, each of the column at the same place.
     */
    private boolean areTwins(IntList columnIds, IntList otherIds) {
        final int count = columnIds.size();
        int same = 0;
        while (count == otherIds.size() && same < count && isTwin(columnIds.getQuick(same), otherIds.getQuick(same))) {
            same++;
        }
        return same == count;
    }

    /**
     * Whether each column of {@code other} reads a column of the source that {@code plan} reads too; pairs them.
     */
    private boolean isPaired(LogicalPlan plan, IntList sourceIndexes, LogicalPlan other, IntList otherIndexes) {
        for (int i = 0, n = otherIndexes.size(); i < n; i++) {
            // the two plans list the columns alike unless a rewrite dropped some of them
            final int sourceIndex = otherIndexes.getQuick(i);
            final int index = i < sourceIndexes.size() && sourceIndexes.getQuick(i) == sourceIndex ? i
                    : sourceIndexes.indexOf(sourceIndex, 0, sourceIndexes.size());
            if (index < 0) {
                return false;
            }
            pair(plan, index, other, i);
        }
        return true;
    }

    private boolean isSameAggregate(AggregatePlan aggregate, AggregatePlan other) {
        return aggregate.getReaderCount() == 0 && other.getReaderCount() == 0
                && isSameSets(aggregate.getGroupingSets(), other.getGroupingSets()) && isSameGrouping(aggregate, other);
    }

    /**
     * Whether each conjunct of one predicate is one of the other, where null is the predicate that holds for every row.
     */
    private boolean isSameConjunction(@Nullable BoundExpression predicate, @Nullable BoundExpression other) {
        if (predicate == null || other == null) {
            return predicate == other;
        }
        final int base = conjuncts.size();
        LogicalPlans.collectConjuncts(predicate, conjuncts);
        final int otherBase = conjuncts.size();
        LogicalPlans.collectConjuncts(other, conjuncts);
        final int end = conjuncts.size();
        boolean isSame = otherBase - base == end - otherBase;
        for (int i = otherBase; i < end && isSame; i++) {
            // copies of a sub-query mostly have their conditions in one order
            final int preferred = base + i - otherBase;
            int index = preferred;
            if (!isSameNullable(conjuncts.getQuick(index), conjuncts.getQuick(i))) {
                index = base;
                while (index < otherBase && (index == preferred || !isSameNullable(conjuncts.getQuick(index), conjuncts.getQuick(i)))) {
                    index++;
                }
            }
            isSame = index < otherBase;
            if (isSame) {
                conjuncts.setQuick(index, null);
            }
        }
        conjuncts.set(base, end, null);
        conjuncts.setPos(base);
        return isSame;
    }

    /**
     * Whether the inputs hold the same rows, each of the same columns: a column more tells more rows apart.
     */
    private boolean isSameDistinct(LogicalPlan input, LogicalPlan other) {
        final OutputSchema output = input.getOutput();
        final OutputSchema otherOutput = other.getOutput();
        if (output.getColumnCount() != otherOutput.getColumnCount() || !isSame(input, other)) {
            return false;
        }
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            if (!isTwin(output.getColumnId(i), otherOutput.getColumnId(i))) {
                return false;
            }
        }
        return true;
    }

    private boolean isSameFill(FillPlan fill, FillPlan other) {
        if (!isSame(fill.getChild(), other.getChild()) || fill.getStride() != other.getStride() || fill.getPeriodUnit() != other.getPeriodUnit()
                || !isTwin(fill.getTimestampColumnId(), other.getTimestampColumnId())
                || !isSameNullable(fill.getFrom(), other.getFrom()) || !isSameNullable(fill.getTo(), other.getTo())
                || !isSameNullable(fill.getOffset(), other.getOffset()) || !isSameNullable(fill.getTimezone(), other.getTimezone())
                || !fill.getModes().equals(other.getModes()) || !areTwins(fill.getTargetColumnIds(), other.getTargetColumnIds())) {
            return false;
        }
        for (int i = 0, n = fill.getModes().size(); i < n; i++) {
            final boolean isSameValue = switch (fill.getModes().getQuick(i)) {
                case PREV_COLUMN ->
                        isTwin(fill.getSourceColumnIds().getQuick(i), other.getSourceColumnIds().getQuick(i));
                case VALUE -> isSameNullable(fill.getValues().getQuick(i), other.getValues().getQuick(i));
                default -> true;
            };
            if (!isSameValue) {
                return false;
            }
        }
        return true;
    }

    private boolean isSameFunctionSource(FunctionSourcePlan source, FunctionSourcePlan other) {
        final IntList indexes = source.getSourceColumnIndexes();
        final IntList otherIndexes = other.getSourceColumnIndexes();
        return source.getRecordName() == null && other.getRecordName() == null
                && isSameReadMode(source.getBindingAlias(), source.getQbName(), other.getBindingAlias(), other.getQbName())
                && functionSources.isSameSource(source, other)
                && isPaired(source, indexes, other, otherIndexes);
    }

    private boolean isSameReadMode(
            @Nullable CharSequence bindingAlias,
            @Nullable CharSequence qbName,
            @Nullable CharSequence otherBindingAlias,
            @Nullable CharSequence otherQbName
    ) {
        if (!planHints.hasReadModeRules()) {
            return true;
        }
        return planHints.matchReadModeRule(bindingAlias, qbName) == planHints.matchReadModeRule(otherBindingAlias, otherQbName);
    }

    /**
     * Whether the two groupings share the grid of a SAMPLE BY, or stem from none.
     */
    private boolean isSameGrid(GroupingPlan grouping, GroupingPlan other) {
        return grouping.getBucketKeyIndex() == other.getBucketKeyIndex()
                && grouping.getStride() == other.getStride()
                && grouping.getPeriodUnit() == other.getPeriodUnit()
                && grouping.hasSampleByFill() == other.hasSampleByFill()
                && grouping.hasSampleByRange() == other.hasSampleByRange()
                && (grouping.getTimestampColumnId() < 0 ? other.getTimestampColumnId() < 0
                : isTwin(grouping.getTimestampColumnId(), other.getTimestampColumnId()))
                && isSameNullable(grouping.getOffset(), other.getOffset())
                && isSameNullable(grouping.getTimezone(), other.getTimezone());
    }

    private boolean isSameGrouping(GroupingPlan grouping, GroupingPlan other) {
        final ObjList<BoundExpression> keys = grouping.getGroupingExpressions();
        final ObjList<BoundExpression> otherKeys = other.getGroupingExpressions();
        if (keys.size() != otherKeys.size() || !isSame(grouping.getChild(), other.getChild()) || !isSameGrid(grouping, other)) {
            return false;
        }
        for (int i = 0, n = keys.size(); i < n; i++) {
            if (!isSame(keys.getQuick(i), otherKeys.getQuick(i))) {
                return false;
            }
            pair(grouping, i, other, i);
        }
        for (int i = 0, n = other.getAggregates().size(); i < n; i++) {
            final int index = indexOf(grouping.getAggregates(), other.getAggregates().getQuick(i));
            if (index < 0) {
                return false;
            }
            pair(grouping, keys.size() + index, other, keys.size() + i);
        }
        return true;
    }

    /**
     * Whether the joins return the same rows, and no two hints ask them to build different sides.
     */
    private boolean isSameJoin(JoinPlan join, JoinPlan other) {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        final ObjList<JoinInput> otherSteps = other.getOrderedInputs();
        if (steps.size() != otherSteps.size()) {
            return false;
        }
        for (int i = 0, n = steps.size(); i < n; i++) {
            final JoinInput step = steps.getQuick(i);
            final JoinInput otherStep = otherSteps.getQuick(i);
            if (step.getJoinType() != otherStep.getJoinType() || !step.getJoinType().isRelational()
                    || step.getNullExtension() != otherStep.getNullExtension()
                    || step.getHintedBuildSide() != null && otherStep.getHintedBuildSide() != null && step.getHintedBuildSide() != otherStep.getHintedBuildSide()
                    || !isSame(step.getInput(), otherStep.getInput()) || !isSameKeys(step.getKeys(), otherStep.getKeys())
                    || !isSameConjunction(step.getOnResidual(), otherStep.getOnResidual())
                    || !isSameConjunction(step.getPostJoinFilter(), otherStep.getPostJoinFilter())) {
                return false;
            }
            if (otherStep.getHintedBuildSide() != null) {
                joinSteps.add(step);
                otherJoinSteps.add(otherStep);
            }
        }
        return true;
    }

    /**
     * Whether each key of one join is one of the other.
     */
    private boolean isSameKeys(ObjList<JoinKey> keys, ObjList<JoinKey> otherKeys) {
        final int count = keys.size();
        final int otherCount = otherKeys.size();
        for (int i = 0; i < count; i++) {
            int index = 0;
            while (index < otherCount && !isTwin(keys.getQuick(i), otherKeys.getQuick(index))) {
                index++;
            }
            if (index == otherCount) {
                return false;
            }
        }
        for (int i = 0; i < otherCount; i++) {
            int index = 0;
            while (index < count && !isTwin(keys.getQuick(index), otherKeys.getQuick(i))) {
                index++;
            }
            if (index == count) {
                return false;
            }
        }
        return true;
    }

    private boolean isSameNullable(@Nullable BoundExpression expression, @Nullable BoundExpression other) {
        return expression == null || other == null ? expression == other : isSame(expression, other);
    }

    private boolean isSameProjection(ProjectPlan project, ProjectPlan other) {
        if (project.hasUpdateConversions() || other.hasUpdateConversions()
                || project.hasTimestampDeclaration() != other.hasTimestampDeclaration() || !isSame(project.getChild(), other.getChild())) {
            return false;
        }
        final int count = project.getExpressions().size();
        int index = 0;
        for (int i = 0, n = other.getExpressions().size(); i < n; i++, index++) {
            // the two plans list the expressions alike unless a rewrite dropped some of them; an expression may read a
            // column before it in the projection
            while (index < count && !isSame(project.getExpressions().getQuick(index), other.getExpressions().getQuick(i))) {
                index++;
            }
            if (index == count) {
                return false;
            }
            pair(project, index, other, i);
        }
        if (project.hasTimestampDeclaration()) {
            final int timestampId = project.getOutput().getTimestampColumnId();
            final int otherTimestampId = other.getOutput().getTimestampColumnId();
            return timestampId < 0 ? otherTimestampId < 0 : otherTimestampId >= 0 && isTwin(timestampId, otherTimestampId);
        }
        return true;
    }

    /**
     * Whether the two compute the same buckets, with the fill of each aggregate that a SAMPLE BY fills itself.
     */
    private boolean isSameSample(SampleByPlan sample, SampleByPlan other) {
        final int count = sample.getAggregates().size();
        if (!isSameGrouping(sample, other) || count != other.getAggregates().size()
                || !isSameNullable(sample.getBucket(), other.getBucket())
                || !isSameNullable(sample.getFrom(), other.getFrom()) || !isSameNullable(sample.getTo(), other.getTo())
                || !sample.getFillModes().equals(other.getFillModes()) || sample.getFillValues().size() != other.getFillValues().size()) {
            return false;
        }
        for (int i = 0; i < count; i++) {
            // the fills are in the order of the aggregates
            if (sample.getFillModes().size() > 0 && !isSame(sample.getAggregates().getQuick(i), other.getAggregates().getQuick(i))) {
                return false;
            }
        }
        for (int i = 0, n = sample.getFillValues().size(); i < n; i++) {
            if (!isSameNullable(sample.getFillValues().getQuick(i), other.getFillValues().getQuick(i))) {
                return false;
            }
        }
        return true;
    }

    private boolean isSameScan(ScanPlan scan, ScanPlan other) {
        if (!scan.getTableToken().equals(other.getTableToken()) || scan.getMetadataVersion() != other.getMetadataVersion()
                || scan.isUpdate() || other.isUpdate() || scan.isExpiringRead() != other.isExpiringRead()
                || !isSameReadMode(scan.getBindingAlias(), scan.getQbName(), other.getBindingAlias(), other.getQbName())
                || !isSameView(scan.getViewRead(), other.getViewRead())
                || !isPaired(scan, scan.getSourceColumnIndexes(), other, other.getSourceColumnIndexes())) {
            return false;
        }
        if (scan.getNativeTimestampColumnId() > -1 && other.getNativeTimestampColumnId() > -1) {
            // LATEST ON names the timestamp of a table that it reads in time order, and the scans drop the column
            putTwin(other.getNativeTimestampColumnId(), scan.getNativeTimestampColumnId());
        }
        scans.add(scan);
        otherScans.add(other);
        return true;
    }

    private boolean isSameSetOperation(SetOperationPlan operation, SetOperationPlan other) {
        if (operation.getOperation() != other.getOperation() || operation.isCastRequired() != other.isCastRequired()
                || !isSame(operation.getLeft(), other.getLeft()) || !isSame(operation.getRight(), other.getRight())) {
            return false;
        }
        final OutputSchema output = operation.getOutput();
        final OutputSchema otherOutput = other.getOutput();
        if (output.getColumnCount() != otherOutput.getColumnCount()) {
            return false;
        }
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            if (output.getColumnType(i) != otherOutput.getColumnType(i)
                    || !isTwin(operation.getLeft().getOutput().getColumnId(i), other.getLeft().getOutput().getColumnId(i))
                    || !isTwin(operation.getRight().getOutput().getColumnId(i), other.getRight().getOutput().getColumnId(i))) {
                return false;
            }
            pair(operation, i, other, i);
        }
        return true;
    }

    /**
     * Whether the sorts deliver the same rows in the same order, rows with equal keys included.
     */
    private boolean isSameSort(SortPlan sort, SortPlan other) {
        if (!isSame(sort.getChild(), other.getChild()) || !areTwins(sort.getColumnIds(), other.getColumnIds())
                || !sort.getDirections().equals(other.getDirections())
                || sort.isReversal() != other.isReversal() || sort.isMarkoutHorizon() != other.isMarkoutHorizon()) {
            return false;
        }
        for (int i = 0, n = sort.getColumnIds().size(); i < n; i++) {
            if (sort.getNullPlacement(i) != other.getNullPlacement(i)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether {@code window} computes every call of {@code other} (allowing {@code other} to compute a pruned subset of
     * {@code window}'s functions) over the same input; pairs the columns of their results.
     */
    private boolean isSameWindow(WindowPlan window, WindowPlan other) {
        final int count = window.getFunctions().size();
        final int otherCount = other.getFunctions().size();
        if (otherCount > count || !isSame(window.getChild(), other.getChild())) {
            return false;
        }
        for (int i = 0; i < otherCount; i++) {
            final BoundExpression otherFn = other.getFunctions().getQuick(i);
            final WindowSpec otherSpec = other.getSpecs().getQuick(i);
            int match = -1;
            for (int j = 0; j < count; j++) {
                final int mark = mark();
                if (isSame(window.getFunctions().getQuick(j), otherFn)
                        && isSameWindow(window.getSpecs().getQuick(j), otherSpec)) {
                    commit(mark);
                    match = j;
                    break;
                }
                rollback(mark);
            }
            if (match < 0) {
                return false;
            }
            putTwin(other.getFunctionColumnIds().getQuick(i), window.getFunctionColumnIds().getQuick(match));
        }
        return true;
    }

    private boolean isSameWindow(WindowSpec spec, WindowSpec other) {
        final ObjList<BoundExpression> keys = spec.getPartitionBy();
        if (!spec.isSameFrame(other) || !isSameNullable(spec.getAnchor(), other.getAnchor())
                || keys.size() != other.getPartitionBy().size() || !areTwins(spec.getOrderByColumnIds(), other.getOrderByColumnIds())) {
            return false;
        }
        for (int i = 0, n = keys.size(); i < n; i++) {
            if (!isSame(keys.getQuick(i), other.getPartitionBy().getQuick(i))) {
                return false;
            }
        }
        return true;
    }

    private boolean isTwin(int columnId, int otherId) {
        final int twinId = twinIds.get(otherId);
        return twinId > -1 && equalColumns.isEqual(twinId, columnId);
    }

    private boolean isTwin(JoinKey key, JoinKey other) {
        return isTwin(key.getMasterColumnId(), other.getMasterColumnId()) && isTwin(key.getSlaveColumnId(), other.getSlaveColumnId());
    }

    private void pair(LogicalPlan plan, int index, LogicalPlan other, int otherIndex) {
        putTwin(other.getOutput().getColumnId(otherIndex), plan.getOutput().getColumnId(index));
    }

    /**
     * Pairs the columns of {@code other}, twins of columns of the projection's input, with the columns of the projection
     * that pass those on.
     */
    private boolean pairPassed(ProjectPlan project, OutputSchema other) {
        passedIds.clear();
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            passedIds.put(((ColumnExpression) project.getExpressions().getQuick(i)).getColumnId(), project.getOutput().getColumnId(i));
        }
        for (int i = 0, n = other.getColumnCount(); i < n; i++) {
            final int otherId = other.getColumnId(i);
            final int twinId = twinOf(otherId);
            putTwin(otherId, twinId > -1 ? passedIds.get(twinId) : -1);
        }
        return true;
    }

    /**
     * Gives each column of the projection the twin of the column that it passes on.
     */
    private boolean pairSelected(ProjectPlan other) {
        for (int i = 0, n = other.getExpressions().size(); i < n; i++) {
            putTwin(other.getOutput().getColumnId(i), twinOf(((ColumnExpression) other.getExpressions().getQuick(i)).getColumnId()));
        }
        return true;
    }

    private void putTwin(int otherId, int columnId) {
        assert otherId > -1;
        final int keyIndex = twinIds.keyIndex(otherId);
        if (marks.size() > 0) {
            twinLog.add(otherId);
            twinLog.add(keyIndex < 0 ? twinIds.valueAt(keyIndex) : TWIN_ABSENT);
        }
        twinIds.putAt(keyIndex, otherId, columnId);
    }

    void commit(int mark) {
        assert mark >= 0 && mark + 4 == marks.size();
        marks.setPos(mark);
        if (mark == 0) {
            twinLog.clear();
        }
    }

    int mark() {
        final int mark = marks.size();
        marks.add(scans.size());
        marks.add(joinSteps.size());
        marks.add(twinLog.size());
        marks.add(matchedSubqueries.size());
        return mark;
    }

    void rollback(int mark) {
        assert mark >= 0 && mark + 4 == marks.size();
        final int scansSize = marks.getQuick(mark);
        final int joinStepsSize = marks.getQuick(mark + 1);
        final int twinLogSize = marks.getQuick(mark + 2);
        final int matchedSubqueriesSize = marks.getQuick(mark + 3);
        marks.setPos(mark);
        scans.set(scansSize, scans.size(), null);
        scans.setPos(scansSize);
        otherScans.set(scansSize, otherScans.size(), null);
        otherScans.setPos(scansSize);
        joinSteps.set(joinStepsSize, joinSteps.size(), null);
        joinSteps.setPos(joinStepsSize);
        otherJoinSteps.set(joinStepsSize, otherJoinSteps.size(), null);
        otherJoinSteps.setPos(joinStepsSize);
        matchedSubqueries.set(matchedSubqueriesSize, matchedSubqueries.size(), null);
        matchedSubqueries.setPos(matchedSubqueriesSize);
        otherMatchedSubqueries.set(matchedSubqueriesSize, otherMatchedSubqueries.size(), null);
        otherMatchedSubqueries.setPos(matchedSubqueriesSize);
        for (int i = twinLog.size() - 2; i >= twinLogSize; i -= 2) {
            final int key = twinLog.getQuick(i);
            final int previous = twinLog.getQuick(i + 1);
            if (previous == TWIN_ABSENT) {
                twinIds.remove(key);
            } else {
                twinIds.put(key, previous);
            }
        }
        twinLog.setPos(twinLogSize);
    }

    /**
     * The index of the aggregate that is the same as {@code other}, -1 for none.
     */
    int indexOf(ObjList<FunctionExpression> aggregates, FunctionExpression other) {
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            if (isSame(aggregates.getQuick(i), other)) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Whether the expressions compute the same value over columns paired by the plans that the matcher compared.
     */
    boolean isSame(BoundExpression expression, BoundExpression other) {
        if (expression instanceof ColumnExpression column && other instanceof ColumnExpression otherColumn) {
            return isTwin(column.getColumnId(), otherColumn.getColumnId()) && column.isCast() == otherColumn.isCast()
                    && column.getDataType() == otherColumn.getDataType();
        }
        if (expression instanceof CursorExpression cursor && other instanceof CursorExpression otherCursor) {
            return cursor.getDataType() == otherCursor.getDataType() && isSame(cursor.getSubquery(), otherCursor.getSubquery());
        }
        if (!(expression instanceof FunctionExpression call && other instanceof FunctionExpression otherCall)) {
            return LogicalPlans.isSameExpression(expression, other);
        }
        if (call.getDataType() != otherCall.getDataType() || !LogicalPlans.isSameFunction(call, otherCall)
                || (!isVolatileAllowed && call.isVolatile()) || SqlExecutionRequirements.isObservedCall(call)) {
            return false;
        }
        final int count = call.getArgumentCount();
        final int mark = mark();
        int same = 0;
        while (same < count && isSame(call.argumentAt(same), otherCall.argumentAt(same))) {
            same++;
        }
        if (same == count) {
            commit(mark);
            return true;
        }
        rollback(mark);
        if (count == 2 && Chars.equals(call.getName(), '=')) {
            final int commutedMark = mark();
            if (isSame(call.argumentAt(0), otherCall.argumentAt(1)) && isSame(call.argumentAt(1), otherCall.argumentAt(0))) {
                commit(commutedMark);
                return true;
            }
            rollback(commutedMark);
        }
        return false;
    }

    /**
     * Whether the plans compute the same rows, each of {@code plan} with the values of one of {@code other} in the twins
     * of its columns, see {@link #twinOf}. A column of {@code other} that {@code plan} computes and drops has no twin.
     */
    boolean isSame(LogicalPlan plan, LogicalPlan other) {
        return isSame(plan, other, isVolatileAllowed);
    }

    boolean isSame(LogicalPlan plan, LogicalPlan other, boolean isVolatileAllowed) {
        final boolean isPrevVolatileAllowed = this.isVolatileAllowed;
        this.isVolatileAllowed = isVolatileAllowed;
        final int mark = mark();
        try {
            if (isSamePlan(plan, other)) {
                commit(mark);
                return true;
            }
            rollback(mark);
            return false;
        } finally {
            this.isVolatileAllowed = isPrevVolatileAllowed;
        }
    }

    private boolean isSamePlan(LogicalPlan plan, LogicalPlan other) {
        // a projection that passes columns on may drop, repeat or name them, and keeps the rows
        if (isSelection(other)) {
            return isSame(plan, other.inputAt(0)) && pairSelected((ProjectPlan) other);
        }
        if (isSelection(plan)) {
            return isSame(plan.inputAt(0), other) && pairPassed((ProjectPlan) plan, other.getOutput());
        }
        return switch (plan) {
            case AggregatePlan aggregate ->
                    other instanceof AggregatePlan otherAggregate && isSameAggregate(aggregate, otherAggregate);
            case DistinctPlan distinct ->
                    other instanceof DistinctPlan otherDistinct && isSameDistinct(distinct.getChild(), otherDistinct.getChild());
            case FillPlan fill -> other instanceof FillPlan otherFill && isSameFill(fill, otherFill);
            case FilterPlan filter ->
                    other instanceof FilterPlan otherFilter && isSame(filter.getChild(), otherFilter.getChild())
                            && isSameConjunction(filter.getPredicate(), otherFilter.getPredicate())
                            && isSameNullable(filter.getLimitCount(), otherFilter.getLimitCount());
            case FunctionSourcePlan source ->
                    other instanceof FunctionSourcePlan otherSource && isSameFunctionSource(source, otherSource);
            case JoinPlan join -> other instanceof JoinPlan otherJoin && isSameJoin(join, otherJoin);
            case LatestByPlan latest ->
                    other instanceof LatestByPlan otherLatest && isSame(latest.getChild(), otherLatest.getChild())
                            && isTwin(latest.getTimestampColumnId(), otherLatest.getTimestampColumnId())
                            && areTwins(latest.getKeyColumnIds(), otherLatest.getKeyColumnIds())
                            && latest.isInputOrderPreserved() == otherLatest.isInputOrderPreserved();
            case LimitPlan limit ->
                    other instanceof LimitPlan otherLimit && isSame(limit.getChild(), otherLimit.getChild())
                            && isSameNullable(limit.getLo(), otherLimit.getLo()) && isSameNullable(limit.getHi(), otherLimit.getHi());
            case ProjectPlan project ->
                    other instanceof ProjectPlan otherProject && isSameProjection(project, otherProject);
            case SampleByPlan sample -> other instanceof SampleByPlan otherSample && isSameSample(sample, otherSample);
            case ScanPlan scan -> other instanceof ScanPlan otherScan && isSameScan(scan, otherScan);
            case SetOperationPlan operation ->
                    other instanceof SetOperationPlan otherOperation && isSameSetOperation(operation, otherOperation);
            case SortPlan sort -> other instanceof SortPlan otherSort && isSameSort(sort, otherSort);
            case WindowPlan window -> other instanceof WindowPlan otherWindow && isSameWindow(window, otherWindow);
            default -> false;
        };
    }

    /**
     * Whether the sub-queries return the same rows, with the same columns at the same places, each time they run.
     */
    boolean isSame(Subquery subquery, Subquery other) {
        if (subquery == other) {
            return !SqlExecutionRequirements.isObservedIncludingSubqueries(subquery.getRoot());
        }
        if (!subquery.isStable() || !other.isStable() || subquery.isCorrelated() || other.isCorrelated()) {
            return false;
        }
        final OutputSchema output = subquery.getRoot().getOutput();
        final OutputSchema otherOutput = other.getRoot().getOutput();
        if (output.getColumnCount() != otherOutput.getColumnCount()) {
            return false;
        }
        for (int i = 0, n = matchedSubqueries.size(); i < n; i++) {
            if (matchedSubqueries.getQuick(i) == subquery && otherMatchedSubqueries.getQuick(i) == other) {
                return true;
            }
        }
        final int mark = mark();
        if (!isSame(subquery.getRoot(), other.getRoot())) {
            rollback(mark);
            return false;
        }
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            if (output.getColumnType(i) != otherOutput.getColumnType(i) || !isTwin(output.getColumnId(i), otherOutput.getColumnId(i))) {
                rollback(mark);
                return false;
            }
        }
        matchedSubqueries.add(subquery);
        otherMatchedSubqueries.add(other);
        commit(mark);
        return true;
    }

    /**
     * Has the first plans serve the statement for the second ones, which it no longer reads: their scans require the
     * permission on each column that the query references in the second ones, and their joins build the sides that the
     * hints of the second ones name.
     */
    void replaceOthers() {
        for (int i = 0, n = scans.size(); i < n; i++) {
            final ScanPlan scan = scans.getQuick(i);
            final ScanPlan other = otherScans.getQuick(i);
            if (scan == other || hasReplacedScanPair(i, scan, other)) {
                continue;
            }
            scan.addReferencedColumns(other);
        }
        for (int i = 0, n = joinSteps.size(); i < n; i++) {
            joinSteps.getQuick(i).setHintedBuildSide(otherJoinSteps.getQuick(i).getHintedBuildSide());
        }
    }

    private boolean hasReplacedScanPair(int limit, ScanPlan scan, ScanPlan other) {
        for (int i = 0; i < limit; i++) {
            if (scans.getQuick(i) == scan && otherScans.getQuick(i) == other) {
                return true;
            }
        }
        return false;
    }

    /**
     * The expression with the twins of the columns of the second plans that it reads, each of which must have one.
     */
    BoundExpression overTwins(BoundExpression expression, BoundExpressionRewriter rewriter) {
        return rewriter.remapColumns(expression, twinIds);
    }

    /**
     * The column of the first plan that holds the values of the column of the second one; -1 for a column of neither.
     */
    int twinOf(int columnId) {
        return twinIds.get(columnId);
    }
}
