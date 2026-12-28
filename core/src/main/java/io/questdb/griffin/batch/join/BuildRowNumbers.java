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

package io.questdb.griffin.batch.join;

import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.plan.BatchAggregatePlanner;
import io.questdb.griffin.batch.plan.PlanRows;
import io.questdb.griffin.batch.plan.PlanRules;
import io.questdb.griffin.batch.plan.Subplan;
import io.questdb.cairo.ColumnType;
import io.questdb.griffin.optimiser.RuntimeFilterCatalog;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanExpressionVisitor;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.std.FiberLocal;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjIntHashMap;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import io.questdb.std.ObjectPool;
import org.jetbrains.annotations.Nullable;

/**
 * The numbers of the rows that a join step builds, by which a GROUP BY above the join groups instead of by its keys: the
 * keys are columns of the build, those of the step among them, so where no two rows of the build have the same join keys,
 * each row is a group. The step then returns the number of the row, and not the columns that only the keys of the GROUP BY
 * read, and the groups read these once each, see {@code HashGroupsReader}. An execution whose build has two rows of a key
 * groups by the keys. So does one that groups by the key of the join alone, an integer, where the keys of the build lie near
 * each other: such a key finds its group as fast as a number does.
 * <p>
 * A row of that build may tell the rows that the later steps find. In
 * <pre>
 * SELECT c.id, c.name, n.name, sum(o.v) FROM o JOIN c ON o.cid = c.id JOIN n ON c.nid = n.id GROUP BY c.id, c.name, n.name
 * </pre>
 * each customer has one nation, as long as no two rows of n have the same id. So the groups are those of the rows of c too
 * when other keys are columns of n: each group keeps the number of its row of n, and reads the columns of n by that. The
 * step of such a build is INNER or LEFT, compares columns of the first build, or of another build that it tells, over any
 * number of steps, and tests nothing else that could leave a row without its match. An execution where one of these builds
 * has two rows of a key groups by the keys, see {@link NumberedBuilds}.
 * <p>
 * An input may compute a column for a key of the step, such as {@code d.x + 1}. Then a key of the GROUP BY may be that
 * value, or the columns that the input computes it from may be keys. Neither holds over an input that a step NULL-extends:
 * {@code coalesce(d.x, 0)} is no NULL there, as the column is.
 * <p>
 * No expression names the columns with the numbers. So each plan from the join up to the GROUP BY tells, as the planner
 * lowers it, which columns of its rows have them, see {@link #carry}, and the one above reads those. A GROUP BY that does
 * not get them from the plan below it groups by its keys.
 */
public final class BuildRowNumbers {
    // in the ids of the keys at a step: one that the build of a later step has
    private static final int TAKEN = -2;
    private static final FiberLocal<Scratch> tlScratch = new FiberLocal<>(Scratch::new);
    // the one whose rows are the groups, then those whose rows it tells, by step
    private final ObjList<Build> builds;
    private final Handle<NumberedBuilds> handle = new Handle<>("numbered builds");
    // by key of the GROUP BY: its place among the columns that the numbers lead to, those of one build behind those of
    // the one before
    private final IntList keyPlaces;
    // the GROUP BY, the projections below it, and the join
    private final ObjList<LogicalPlan> stages;
    // the last stage that the planner lowered, and the columns of its rows with the numbers
    private LogicalPlan carrier;
    private int column = -1;
    private int columnCount;
    // whether other drivers probe one of the builds than the first one
    private boolean isSplit;
    private boolean isTaken;
    // those whose drivers probe the first build
    private PlanRows rows;

    private BuildRowNumbers(ObjList<LogicalPlan> stages, ObjList<Build> builds, int keyCount) {
        this.stages = stages;
        this.builds = builds;
        this.keyPlaces = new IntList(keyCount);
        keyPlaces.setAll(keyCount, -1);
        int place = 0;
        for (int i = 0, n = builds.size(); i < n; i++) {
            final Build build = builds.getQuick(i);
            build.numbers = this;
            for (int j = 0, m = build.keys.size(); j < m; j++) {
                keyPlaces.setQuick(build.keys.getQuick(j), place++);
            }
        }
    }

    /**
     * The numbers for the GROUP BY of the {@code chain} above {@code join}, from {@code top}, the one that reads its rows,
     * down to {@code base}, or null when none can group by them.
     */
    public static @Nullable BuildRowNumbers of(
            JoinPlan join,
            ObjList<LogicalPlan> chain,
            int base,
            int top,
            BoundExpressionRewriter rewriter,
            ObjIntHashMap<LogicalPlan> observedCache,
            @Nullable RuntimeFilterCatalog runtimeFilterCatalog
    ) {
        int at = top;
        boolean isUnstable = false;
        while (at >= base && isPassing(chain.getQuick(at))) {
            isUnstable |= PlanRules.hasUnstableStage(chain.getQuick(at));
            if (isUnstable && chain.getQuick(at) instanceof ProjectPlan) {
                // it computes its values row by row, see BatchOperatorLowering#orderSensitiveTop
                return null;
            }
            at--;
        }
        if (at < base || !(chain.getQuick(at) instanceof AggregatePlan aggregate) || aggregate.isSingleGroup() || aggregate.hasGroupingSets()
                || BatchAggregatePlanner.canStream(aggregate)) {
            return null;
        }
        // over the rows of the plan at hand: the keys, and the ids of the columns that anything else reads
        final Scratch scratch = tlScratch.get();
        scratch.clear();
        try {
            final ObjList<BoundExpression> keys = scratch.keys;
            IntList reads = scratch.reads;
            final ObjList<LogicalPlan> stages = scratch.stages;
            stages.add(aggregate);
            for (int i = 0, n = aggregate.getGroupingExpressions().size(); i < n; i++) {
                final BoundExpression key = aggregate.getGroupingExpressions().getQuick(i);
                if (!isKey(key)) {
                    return null;
                }
                keys.add(key);
            }
            for (int i = 0, n = aggregate.getAggregates().size(); i < n; i++) {
                final FunctionExpression call = aggregate.getAggregates().getQuick(i);
                LogicalPlans.collectInputColumnIds(call, aggregate.getChild().getOutput(), reads);
            }
            for (int i = at + 1; i <= top; i++) {
                final LogicalPlan stage = chain.getQuick(i);
                collectRuntimeFilterReads(stage, runtimeFilterCatalog, reads);
                if (stage instanceof FilterPlan filter) {
                    LogicalPlans.collectInputColumnIds(filter.getPredicate(), filter.getChild().getOutput(), reads);
                } else {
                    final ProjectPlan project = (ProjectPlan) stage;
                    stages.add(project);
                    if (!moveBelow(project, keys, rewriter)) {
                        return null;
                    }
                    reads = readsBelow(project, reads, scratch);
                }
            }
            collectRuntimeFilterReads(join, runtimeFilterCatalog, reads);
            stages.add(join);
            return ofSteps(join, stages, keys, reads, rewriter, observedCache, scratch);
        } finally {
            scratch.clear();
        }
    }

    /**
     * Adds column IDs read by any Level-4 ({@link RuntimeFilterCatalog.Placement#ABOVE_OPERATOR}) runtime filter
     * attached directly above {@code plan} so the join does not drop columns a runtime filter still reads.
     */
    private static void collectRuntimeFilterReads(
            LogicalPlan plan,
            @Nullable RuntimeFilterCatalog catalog,
            IntList reads
    ) {
        if (catalog == null) {
            return;
        }
        final ObjList<RuntimeFilterCatalog.ConsumerTarget> targets = catalog.getTargetsFor(plan);
        if (targets == null) {
            return;
        }
        for (int i = 0, n = targets.size(); i < n; i++) {
            final RuntimeFilterCatalog.ConsumerTarget target = targets.getQuick(i);
            if (target.getPlacement() == RuntimeFilterCatalog.Placement.ABOVE_OPERATOR) {
                final int colId = target.getTargetColumnId();
                if (colId >= 0 && !reads.contains(colId)) {
                    reads.add(colId);
                }
            }
        }
    }

    /**
     * The column of {@code built}, the rows that {@code step} builds, whose value the rows of the step have in column
     * {@code id}: that column, or in an INNER join the one that a key compares with it, or -1. {@code probing}: the other
     * rows that the step reads.
     */
    private static int builtColumn(JoinInput step, OutputSchema built, OutputSchema probing, boolean isMasterBuilt, int id) {
        final int index = built.getColumnIndexById(id);
        if (index >= 0 || step.getJoinType() != JoinKind.INNER) {
            return index;
        }
        for (int i = 0, n = step.getKeys().size(); i < n; i++) {
            final JoinKey key = step.getKeys().getQuick(i);
            if (id == (isMasterBuilt ? key.getSlaveColumnId() : key.getMasterColumnId())) {
                final int column = built.getColumnIndexById(builtId(key, isMasterBuilt));
                if (isSameValue(built.getColumnType(column), probing.getColumnType(probing.getColumnIndexById(id)))) {
                    return column;
                }
            }
        }
        return -1;
    }

    /**
     * The builds by whose rows the GROUP BY can group when those of step {@code position} are the groups: that one, then
     * those of the {@code later} steps, the last one of which comes first, that have a key of the GROUP BY, or lead to one
     * that has. Null when the rows of that build do not tell them. {@code master} and {@code slave}: its sides, or null.
     */
    private static @Nullable ObjList<Build> buildsFrom(
            ObjList<JoinInput> steps,
            int position,
            @Nullable Side master,
            @Nullable Side slave,
            ObjList<Build> later,
            Scratch scratch
    ) {
        final IntHashSet positions = scratch.positions;
        positions.clear();
        final boolean isMasterTelling = master != null && tells(steps, position, true, later, positions);
        final boolean isSlaveTelling = slave != null && tells(steps, position, false, later, positions);
        if (!isMasterTelling && !isSlaveTelling) {
            return null;
        }
        final IntList keys = (isSlaveTelling ? slave : master).keys;
        final ObjList<Build> builds = new ObjList<>();
        builds.add(new Build(position, keys, isMasterTelling ? master : null, isSlaveTelling ? slave : null));
        for (int i = later.size() - 1; i >= 0; i--) {
            if (positions.contains(later.getQuick(i).position)) {
                builds.add(later.getQuick(i));
            }
        }
        return builds;
    }

    private static int builtId(JoinKey key, boolean isMasterBuilt) {
        return isMasterBuilt ? key.getMasterColumnId() : key.getSlaveColumnId();
    }

    /**
     * The id of the column that has the value of {@code key} in the rows of step {@code position}, which an input may have
     * computed, or -1.
     */
    private static int columnOf(ObjList<JoinInput> steps, int position, BoundExpression key, BoundExpressionRewriter rewriter) {
        if (key instanceof ColumnExpression column) {
            return column.getColumnId();
        }
        for (int i = 0; i <= position; i++) {
            if (steps.getQuick(i).getInput() instanceof ProjectPlan project && !isNullExtended(steps, i, position)) {
                final BoundExpression value = rewriter.trySubstituteProjection(key, project);
                for (int j = 0, n = value != null ? project.getExpressions().size() : 0; j < n; j++) {
                    if (LogicalPlans.isSameExpression(project.getExpressions().getQuick(j), value)) {
                        return project.getOutput().getColumnId(j);
                    }
                }
            }
        }
        return -1;
    }

    /**
     * Whether an input of the steps up to {@code position} computes column {@code id} from its columns {@code ids} alone.
     */
    private static boolean isComputedFrom(ObjList<JoinInput> steps, int position, int id, IntList ids, Scratch scratch) {
        for (int i = 0; i <= position; i++) {
            if (steps.getQuick(i).getInput() instanceof ProjectPlan project && project.getOutput().getColumnIndexById(id) >= 0) {
                final BoundExpression value = project.getExpressions().getQuick(project.getOutput().getColumnIndexById(id));
                final OutputSchema childOutput = project.getChild().getOutput();
                if (value.isVolatile() || LogicalPlans.hasOuterColumn(value) || isNullExtended(steps, i, position)
                        || !LogicalPlans.readsOnly(value, childOutput) || LogicalPlans.hasSubquery(value)) {
                    return false;
                }
                final IntList reads = scratch.computedReads;
                reads.clear();
                LogicalPlans.collectInputColumnIds(value, childOutput, reads);
                for (int j = 0, n = project.getExpressions().size(); j < n; j++) {
                    if (ids.contains(project.getOutput().getColumnId(j))
                            && project.getExpressions().getQuick(j) instanceof ColumnExpression column && !column.isCast()) {
                        reads.remove(column.getColumnId());
                    }
                }
                return reads.size() == 0;
            }
        }
        return false;
    }

    /**
     * Whether groups may have {@code expression} as a key that the build has: a column as it is, or a value that is the
     * same wherever it is computed from a row. A computed SYMBOL is not, as each program that computes one has a dictionary
     * of its own. The value must not fail either, as it is still computed above the step, where nobody reads it, and the
     * step does not return what it alone reads.
     */
    private static boolean isKey(BoundExpression expression) {
        if (ColumnType.isNull(expression.getDataType())) {
            return false;
        }
        return expression instanceof ColumnExpression column ? !column.isCast()
                : !ColumnType.isSymbol(expression.getDataType()) && !expression.isVolatile() && !LogicalPlans.hasOuterColumn(expression) && !Fallibility.mayFailOnColumnValue(expression);
    }

    /**
     * Whether rows of step {@code position} may have NULL in place of a row of input {@code source}.
     */
    private static boolean isNullExtended(ObjList<JoinInput> steps, int source, int position) {
        if (source > 0 && steps.getQuick(source).getJoinType().isSlaveNulling()) {
            return true;
        }
        for (int i = source + 1; i <= position; i++) {
            if (steps.getQuick(i).getJoinType().isMasterNulling()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether {@code stage} passes the numbers on: it drops rows, or computes each of its columns from those of the row.
     */
    private static boolean isPassing(LogicalPlan stage) {
        return stage instanceof FilterPlan filter && filter.getAlgorithm() != FilterPlan.Algorithm.FOLDED_FALSE
                || stage instanceof ProjectPlan project && PlanRules.runsInDrivers(project);
    }

    /**
     * Whether equal values of columns of types {@code left} and {@code right} are the same. A floating point column has
     * values that compare equal and group apart, and a SYMBOL has a key for a text in each table.
     */
    private static boolean isSameValue(int left, int right) {
        return left == right && left != ColumnType.DOUBLE && left != ColumnType.FLOAT && !ColumnType.isSymbol(left);
    }

    /**
     * The build of step {@code position}, whose rows an earlier build may tell, with those of {@code keys} that it has,
     * which then are null; or null when no earlier build tells its rows. {@code reads}: see {@link Side}.
     */
    private static @Nullable Build laterBuild(
            ObjList<JoinInput> steps,
            int position,
            ObjList<BoundExpression> keys,
            IntList reads,
            BoundExpressionRewriter rewriter,
            ObjIntHashMap<LogicalPlan> observedCache,
            Scratch scratch
    ) {
        final JoinInput step = steps.getQuick(position);
        // a residual tests the row of the other input too, and may leave some rows of a LEFT step without their match
        if (!step.isKeyed() || step.getJoinType() != JoinKind.INNER && (step.getJoinType() != JoinKind.LEFT_OUTER || JoinStepRules.stepFilter(step) != null)
                || JoinStepRules.buildSide(steps, position, observedCache) != BuildSide.SLAVE) {
            return null;
        }
        final OutputSchema input = step.getInput().getOutput();
        final IntList columns = scratch.laterColumns;
        final IntList own = scratch.laterOwn;
        columns.clear();
        own.clear();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final int column = keys.getQuick(i) != null ? input.getColumnIndexById(columnOf(steps, position, keys.getQuick(i), rewriter)) : -1;
            if (column >= 0) {
                own.add(i);
                columns.add(column);
                keys.setQuick(i, null);
            }
        }
        if (own.size() == 0) {
            return new Build(position, EMPTY_INT_LIST, null, null);
        }
        final IntList ownCopy = new IntList(own);
        // the steps before read more, but no column of this input
        return new Build(position, ownCopy, null, new Side(input, ownCopy, new IntList(columns), false, new IntList(reads)));
    }

    /**
     * Makes {@code keys}, expressions over the rows of {@code project}, expressions over the rows of its input, and returns
     * whether each still is a {@link #isKey key}.
     */
    private static boolean moveBelow(ProjectPlan project, ObjList<BoundExpression> keys, BoundExpressionRewriter rewriter) {
        for (int i = 0, n = keys.size(); i < n; i++) {
            final BoundExpression key = keys.getQuick(i);
            final BoundExpression value = key instanceof ColumnExpression column
                    ? project.getExpressions().getQuick(project.getOutput().getColumnIndexById(column.getColumnId()))
                    : rewriter.trySubstituteProjection(key, project);
            if (value == null || !isKey(value)) {
                return false;
            }
            keys.setQuick(i, value);
        }
        return true;
    }

    /**
     * Makes each of {@code keys} that is a column of the input of the INNER {@code step} the column of {@code before}, the
     * rows of the steps before it, that a key of the step compares with it, where their values are the same.
     */
    private static void moveBelow(JoinInput step, OutputSchema before, ObjList<BoundExpression> keys, Scratch scratch) {
        final OutputSchema input = step.getInput().getOutput();
        for (int i = 0, n = step.getKeys().size(); i < n; i++) {
            final JoinKey equality = step.getKeys().getQuick(i);
            final int type = input.getColumnType(input.getColumnIndexById(equality.getSlaveColumnId()));
            if (!isSameValue(type, before.getColumnType(before.getColumnIndexById(equality.getMasterColumnId())))) {
                continue;
            }
            for (int j = 0, m = keys.size(); j < m; j++) {
                if (keys.getQuick(j) instanceof ColumnExpression column && column.getColumnId() == equality.getSlaveColumnId()) {
                    keys.setQuick(j, scratch.columns.next().of(equality.getMasterColumnId(), type, column.getPosition()));
                }
            }
        }
    }

    /**
     * The numbers of the rows of the last step of {@code join} whose build has the {@code keys}, or tells the rows of the
     * builds that have the others. {@code reads}: the columns that the stages above the join read besides.
     */
    private static @Nullable BuildRowNumbers ofSteps(
            JoinPlan join,
            ObjList<LogicalPlan> stages,
            ObjList<BoundExpression> keys,
            IntList reads,
            BoundExpressionRewriter rewriter,
            ObjIntHashMap<LogicalPlan> observedCache,
            Scratch scratch
    ) {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        // of the steps after the one at hand, the last one first
        final ObjList<Build> later = scratch.later;
        later.clear();
        for (int position = steps.size() - 1; position > 0; position--) {
            final JoinInput step = steps.getQuick(position);
            final JoinKind kind = step.getJoinType();
            if (!kind.isRelational() || kind.isMasterNullExtensionRead() || step.getFilterAlgorithm() == FilterPlan.Algorithm.FOLDED_FALSE) {
                return null;
            }
            if (step.getJoinedRowFilter() != null) {
                LogicalPlans.collectInputColumnIds(step.getJoinedRowFilter(), step.getOutput(), reads);
            }
            if (step.isKeyed() && !kind.isFiltering()) {
                final IntList ids = scratch.stepIds;
                ids.clear();
                for (int i = 0, n = keys.size(); i < n; i++) {
                    ids.add(keys.getQuick(i) != null ? columnOf(steps, position, keys.getQuick(i), rewriter) : TAKEN);
                }
                final BuildSide side = JoinStepRules.buildSide(steps, position, observedCache);
                final Side slave = side != BuildSide.MASTER ? Side.of(steps, position, false, ids, reads, scratch) : null;
                final Side master = side != BuildSide.SLAVE ? Side.of(steps, position, true, ids, reads, scratch) : null;
                final ObjList<Build> builds = buildsFrom(steps, position, master, slave, later, scratch);
                if (builds != null) {
                    return new BuildRowNumbers(new ObjList<>(stages), builds, keys.size());
                }
            }
            if (kind.isMasterNulling()) {
                // the rows without a row of the steps before have no number
                return null;
            }
            final OutputSchema before = steps.getQuick(position - 1).getOutput();
            if (kind == JoinKind.INNER) {
                moveBelow(step, before, keys, scratch);
            }
            final Build build = laterBuild(steps, position, keys, reads, rewriter, observedCache, scratch);
            if (build != null) {
                later.add(build);
            }
            step.visitReads(scratch.readsVisitor.of(before, reads));
        }
        return null;
    }

    /**
     * The columns of the input of {@code project} behind the columns {@code reads} of its output.
     */
    private static IntList readsBelow(ProjectPlan project, IntList reads, Scratch scratch) {
        final IntList below = reads == scratch.reads ? scratch.readsAlt : scratch.reads;
        below.clear();
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            if (reads.contains(project.getOutput().getColumnId(i))) {
                LogicalPlans.collectInputColumnIds(project.getExpressions().getQuick(i), project.getChild().getOutput(), below);
            }
        }
        return below;
    }

    /**
     * Whether the rows of step {@code position}, whose keys the columns of its build for {@code isMasterBuilt} are, tell
     * those that the {@code later} steps find in the builds that have a key of the GROUP BY. Adds the steps of these to
     * {@code positions}, and those of the builds that lead to them.
     */
    private static boolean tells(ObjList<JoinInput> steps, int position, boolean isMasterBuilt, ObjList<Build> later, IntHashSet positions) {
        final JoinInput step = steps.getQuick(position);
        final OutputSchema master = steps.getQuick(position - 1).getOutput();
        final OutputSchema slave = step.getInput().getOutput();
        // a step compares columns of the steps before it alone
        for (int i = 0, n = later.size(); i < n; i++) {
            final Build build = later.getQuick(i);
            if (build.keys.size() == 0 && !positions.contains(build.position)) {
                continue;
            }
            positions.add(build.position);
            final ObjList<JoinKey> keys = steps.getQuick(build.position).getKeys();
            for (int j = 0, m = keys.size(); j < m; j++) {
                final int id = keys.getQuick(j).getMasterColumnId();
                if (builtColumn(step, isMasterBuilt ? master : slave, isMasterBuilt ? slave : master, isMasterBuilt, id) >= 0) {
                    continue;
                }
                int source = i + 1;
                while (source < n && steps.getQuick(later.getQuick(source).position).getInput().getOutput().getColumnIndexById(id) < 0) {
                    source++;
                }
                if (source == n) {
                    return false;
                }
                positions.add(later.getQuick(source).position);
            }
        }
        return true;
    }

    /**
     * The rows of {@code stage}, the join or a projection above it, have the numbers in {@code columnCount} columns from
     * {@code column} on, those of one build after those of the one before.
     */
    public void carry(LogicalPlan stage, int column, int columnCount) {
        this.carrier = stage;
        this.column = column;
        this.columnCount = columnCount;
    }

    /**
     * The first column with numbers in the rows that {@code stage}, a projection or the GROUP BY, reads, or -1 when the
     * plan below it lost them.
     */
    public int columnBelow(LogicalPlan stage) {
        final boolean isCarried = carrier == stages.getQuick(stages.indexOf(stage) + 1);
        assert isCarried : "a plan below the GROUP BY lost the numbers of the build rows";
        return isCarried && !isSplit ? column : -1;
    }

    /**
     * Tells {@code numbers} by which of its plans the rows have these numbers as they reach it.
     */
    public void addTo(ObjObjHashMap<LogicalPlan, BuildRowNumbers> numbers) {
        // but for the join, which is the last one
        for (int i = 0, n = stages.size() - 1; i < n; i++) {
            numbers.put(stages.getQuick(i), this);
        }
    }

    /**
     * The build of step {@code position} when the GROUP BY needs numbers for its rows, or null.
     */
    public @Nullable Build getBuild(int position) {
        for (int i = 0, n = builds.size(); i < n; i++) {
            if (builds.getQuick(i).position == position) {
                return builds.getQuick(i);
            }
        }
        return null;
    }

    /**
     * The builds, that whose rows are the groups first.
     */
    public ObjList<Build> getBuilds() {
        return builds;
    }

    /**
     * The first column with numbers in the rows of the last stage that the planner lowered.
     */
    public int getColumn() {
        return column;
    }

    /**
     * The columns with numbers in these rows.
     */
    public int getColumnCount() {
        return columnCount;
    }

    /**
     * The handle under which an execution finds the builds when there are several.
     */
    public Handle<NumberedBuilds> getHandle() {
        return handle;
    }

    /**
     * The keys of the GROUP BY.
     */
    public int getKeyCount() {
        return keyPlaces.size();
    }

    /**
     * The place of key {@code index} of the GROUP BY among the columns that the numbers lead to.
     */
    public int getKeyPlace(int index) {
        return keyPlaces.getQuick(index);
    }

    /**
     * Whether the GROUP BY has the key of the step alone, see {@link Side#isJoinKey}.
     */
    public boolean isJoinKey() {
        final Build first = builds.getQuick(0);
        return (first.slave != null ? first.slave : first.master).isJoinKey();
    }

    /**
     * Whether the GROUP BY groups by the numbers, so that the step returns them.
     */
    public boolean isTaken() {
        return isTaken;
    }

    /**
     * The drivers of {@code rows} probe {@code buildNode}, the physical node of {@code build}. All the builds have to be complete
     * before a driver probes one, so where other drivers probe a later one the GROUP BY gets no numbers. When
     * {@code chainedFrom} is non-null and matches the existing single-driver {@link Subplan}, the later probe appends to
     * that same pipeline rather than splitting across segments.
     */
    public void setBuild(Build build, PhysicalJoinBuild buildNode, PlanRows rows, @Nullable PlanRows chainedFrom) {
        build.buildNode = buildNode;
        buildNode.setNumbers(this);
        if (this.rows == null || chainedFrom != null && this.rows == chainedFrom) {
            this.rows = rows;
        }
        isSplit |= rows != this.rows;
    }

    /**
     * The GROUP BY groups by the numbers.
     */
    public void take() {
        isTaken = true;
    }

    /**
     * The build of a step.
     */
    public static final class Build {
        // the keys of the GROUP BY that the build has, by their place in the plan
        private final IntList keys;
        // null for a step that does not build this side, or whose side does not have the keys, or not any
        private final @Nullable Side master;
        private final int position;
        private final @Nullable Side slave;
        private PhysicalJoinBuild buildNode;
        private BuildRowNumbers numbers;

        private Build(int position, IntList keys, @Nullable Side master, @Nullable Side slave) {
            this.position = position;
            this.keys = keys;
            this.master = master;
            this.slave = slave;
        }

        /**
         * The handle under which an execution finds the build.
         */
        public Handle<JoinBuild> getHandle() {
            return buildNode.getHandle();
        }

        /**
         * The keys of the GROUP BY that the build has.
         */
        public int getKeyCount() {
            return keys.size();
        }

        /**
         * What the numbers of the rows of the master, or of those of the slave, lead to, or null when they have none.
         */
        @Nullable Side getSide(boolean isMasterBuilt) {
            return isMasterBuilt ? master : slave;
        }

        /**
         * Whether the build has a key of the GROUP BY, so that the join returns the numbers of its rows. Another one leads
         * to a build that has, and only must have no two rows of a key.
         */
        public boolean hasKeys() {
            return getKeyCount() > 0;
        }

        /**
         * Whether the GROUP BY groups by the numbers.
         */
        public boolean isTaken() {
            return numbers.isTaken;
        }
    }

    /**
     * The columns of an input of the step with the keys of the GROUP BY.
     */
    static final class Side {
        private final OutputSchema input;
        private final boolean isJoinKey;
        // by key that the input has
        private final IntList keyColumns;
        // the keys of the GROUP BY that the input has, by their place in the plan
        private final IntList keys;
        // the ids of the columns that anything but the keys of the GROUP BY reads
        private final IntList reads;

        private Side(OutputSchema input, IntList keys, IntList keyColumns, boolean isJoinKey, IntList reads) {
            this.input = input;
            this.keys = keys;
            this.keyColumns = keyColumns;
            this.isJoinKey = isJoinKey;
            this.reads = reads;
        }

        /**
         * The columns of the rows that step {@code position} builds, those of the master or of the slave, with the values
         * that the rows of the step have in the columns {@code ids}, but for those that a later build has, or null when it
         * has not all, or when these do not tell the row, as they lack a key of the step.
         */
        private static @Nullable Side of(
                ObjList<JoinInput> steps,
                int position,
                boolean isMasterBuilt,
                IntList ids,
                IntList reads,
                Scratch scratch
        ) {
            final JoinInput step = steps.getQuick(position);
            final OutputSchema master = steps.getQuick(position - 1).getOutput();
            final OutputSchema slave = step.getInput().getOutput();
            final OutputSchema built = isMasterBuilt ? master : slave;
            final IntList keyColumns = scratch.sideKeyColumns;
            final IntList builtIds = scratch.sideBuiltIds;
            final IntList keys = scratch.sideKeys;
            keyColumns.clear();
            builtIds.clear();
            keys.clear();
            for (int i = 0, n = ids.size(); i < n; i++) {
                if (ids.getQuick(i) == TAKEN) {
                    continue;
                }
                final int column = builtColumn(step, built, isMasterBuilt ? slave : master, isMasterBuilt, ids.getQuick(i));
                if (column < 0) {
                    return null;
                }
                keys.add(i);
                keyColumns.add(column);
                builtIds.add(built.getColumnId(column));
            }
            if (keys.size() == 0) {
                return null;
            }
            boolean isJoinKey = ids.size() == 1 && step.getKeys().size() == 1;
            for (int i = 0, n = step.getKeys().size(); i < n; i++) {
                final int id = builtId(step.getKeys().getQuick(i), isMasterBuilt);
                if (!builtIds.contains(id)) {
                    if (!isComputedFrom(steps, position, id, builtIds, scratch)) {
                        return null;
                    }
                    isJoinKey = false;
                }
            }
            return new Side(built, new IntList(keys), new IntList(keyColumns), isJoinKey, new IntList(reads));
        }

        /**
         * By key of the GROUP BY that the input has, its column in the rows of the input.
         */
        IntList getKeyColumns() {
            return keyColumns;
        }

        /**
         * Whether the GROUP BY has the key of the step, and no other. By integers that lie near each other it finds its
         * groups as fast as by the numbers of the rows: the numbers save no CPU time for 100 to 1.5 million of them, and
         * cost 3 to 4 percent for 4 million. Where the integers lie far apart the numbers save 23 to 33 percent for 10,000
         * and 100,000 groups and about nothing for 900,000, and with a second key, or a text, 26 to 78 percent. All of it
         * measured in pairs over 8 million rows, with 1 and 4 drivers on an Apple M4 Pro.
         */
        public boolean isJoinKey() {
            return isJoinKey;
        }

        /**
         * Whether nothing but the keys of the GROUP BY reads column {@code column} of the input.
         */
        boolean isUnread(int column) {
            return !reads.contains(input.getColumnId(column));
        }
    }

    private static final IntList EMPTY_INT_LIST = new IntList(0);

    /**
     * Collects the columns of {@code input} that a plan node reads.
     */
    private static final class Reads implements PlanExpressionVisitor {
        private IntList ids;
        private OutputSchema input;

        @Override
        public int visitColumnId(int columnId, int position) {
            ids.add(columnId);
            return columnId;
        }

        @Override
        public BoundExpression visitExpression(BoundExpression expression) {
            LogicalPlans.collectInputColumnIds(expression, input, ids);
            return expression;
        }

        private void clear() {
            input = null;
            ids = null;
        }

        private Reads of(OutputSchema input, IntList ids) {
            this.input = input;
            this.ids = ids;
            return this;
        }
    }

    /**
     * Reusable per-fiber scratch buffers for {@link #of}.
     */
    private static final class Scratch implements Mutable {
        private final ObjectPool<ColumnExpression> columns = new ObjectPool<>(ColumnExpression::new, 4);
        private final IntList computedReads = new IntList();
        private final ObjList<BoundExpression> keys = new ObjList<>();
        private final ObjList<Build> later = new ObjList<>();
        private final IntList laterColumns = new IntList();
        private final IntList laterOwn = new IntList();
        private final IntHashSet positions = new IntHashSet();
        private final IntList reads = new IntList();
        private final IntList readsAlt = new IntList();
        private final Reads readsVisitor = new Reads();
        private final IntList sideBuiltIds = new IntList();
        private final IntList sideKeyColumns = new IntList();
        private final IntList sideKeys = new IntList();
        private final ObjList<LogicalPlan> stages = new ObjList<>();
        private final IntList stepIds = new IntList();

        @Override
        public void clear() {
            columns.clear();
            computedReads.clear();
            keys.clear();
            later.clear();
            laterColumns.clear();
            laterOwn.clear();
            positions.clear();
            reads.clear();
            readsAlt.clear();
            readsVisitor.clear();
            sideBuiltIds.clear();
            sideKeyColumns.clear();
            sideKeys.clear();
            stages.clear();
            stepIds.clear();
        }
    }
}
