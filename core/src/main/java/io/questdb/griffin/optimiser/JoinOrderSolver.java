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
import io.questdb.griffin.SqlHints;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.JoinDependency;
import io.questdb.griffin.plan.logical.JoinEquality;
import io.questdb.griffin.plan.logical.JoinGraph;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanExpressionVisitor;
import io.questdb.griffin.plan.logical.PlanHints;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.IntSortedList;
import io.questdb.std.LongList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import org.jetbrains.annotations.Nullable;

/**
 * Selects the order of a join of more than two inputs from the {@link JoinGraph} binding collected for it, with the
 * first input fixed when its order carries semantics, and publishes the keys, join types and ordered inputs
 * ({@link #order(JoinPlan, boolean, IntHashSet, boolean)}). Which order joins the fewest rows depends on row counts and
 * selectivities, which takes statistics to tell, so only a leading hint chooses by them. Dependencies come from the statement's plan-node pools;
 * the lists it owns stay until {@link #clear()}, and the borrowed ones are temporaries of one ordering.
 */
final class JoinOrderSolver implements Mutable {
    /**
     * The most steps the cost search may take, see {@link #reorder()}: it tries each parentless input as the root of
     * the order and moves keys towards every other parentless input across the steps around it, so its steps grow with
     * the square of the parentless inputs times the inputs. A wider join orders by the edges its semantics impose,
     * see {@link #orderBySemantics()}, so its compile time stays bounded.
     */
    private static final long MAX_ORDER_SEARCH_STEPS = 1 << 20;
    private static final IntList NO_CONSTRAINTS = new IntList();
    /**
     * Stops at a node of a condition that may give two values for a row. A condition evaluates each of its sub-queries
     * once wherever the join applies it, so a sub-query needs to be stable for one cursor only.
     */
    private static final ExpressionVisitor STABLE_NODES = expression -> {
        if (LogicalPlans.isStableWithinExecution(expression)) {
            return TreeWalk.SKIP_CHILDREN;
        }
        return expression instanceof FunctionExpression call && !call.getOverload().getFactory().isNonDeterministic()
                || expression instanceof CursorExpression cursor && LogicalPlans.isStableAcrossRewinds(cursor.getPlan())
                ? TreeWalk.CONTINUE : TreeWalk.STOP;
    };
    private final ObjList<JoinKind> bestJoinTypes = new ObjList<>();
    private final IntList bestOrder;
    private final IntList candidateOrder;
    private final ObjList<IntHashSet> children;
    private final ObjectPool<IntHashSet> childrenPool;
    private final OptimiserContext context;
    private final ObjectPool<JoinDependency> dependencyPool;
    private final ObjectPool<JoinEquality> equalityPool;
    /**
     * The index of the key that stands for each slave column the input being keyed filters on the equality with the
     * slave column of that key, see {@link #addKey}.
     */
    private final IntIntHashMap filteredColumnKeys = new IntIntHashMap();
    /**
     * Per input of a join that takes the hinted order, its position in {@link #hintedOrder}, -1 for an input the hint
     * does not name, see {@link #applyLeadingHint}.
     */
    private final IntList hintPositions = new IntList();
    /**
     * Pairs of positions in {@link #hintedOrder} where each group of inputs that the hints join on their own starts and
     * ends, exclusive, a group after the groups it holds.
     */
    private final IntList hintedGroups = new IntList();
    /**
     * The SEMI and ANTI inputs that the leading hint has probe the rows they filter.
     */
    private final IntHashSet hintedMasterBuilds = new IntHashSet();
    /**
     * The inputs the hints lead the order with, in the order the join joins them, see {@link #readLeadingHint} and
     * {@link #gatherGroup}.
     */
    private final IntList hintedOrder = new IntList();
    private final IntList inCounts;
    private final ObjList<JoinKind> joinTypes;
    /**
     * The inputs that a key ties to each input, see {@link #linkKeyPartners}.
     */
    private final ObjList<IntHashSet> keyPartners = new ObjList<>();
    /**
     * The inputs that paths of ordering constraints order after each input, see {@link JoinGraph#setReachableInputs}.
     */
    private final LongList laterInputs;
    private final IntHashSet markedIndexes;
    private final ObjList<JoinEquality> movedKeys = new ObjList<>();
    private final IntList pendingSources;
    private final IntSortedList ready;
    private final ObjList<JoinEquality> replacedKeys = new ObjList<>();
    private final IntList roots;
    private final IntList semanticEdges;
    private final ObjList<JoinDependency> stagedDependencies;
    private final IntList stagedIndexes;
    private ObjList<JoinDependency> dependencies;
    private JoinGraph graph;
    /**
     * How many inputs lead the order as the leading hint names them, 0 when the join ignores the hint or has none.
     */
    private int hintedCount;
    private boolean hasFallibleRead;
    private final PlanExpressionVisitor fallibleReads = new PlanExpressionVisitor() {
        @Override
        public int visitColumnId(int columnId, int position) {
            return columnId;
        }

        @Override
        public BoundExpression visitExpression(BoundExpression expression) {
            hasFallibleRead |= Fallibility.mayFailOnColumnValue(expression);
            return expression;
        }
    };
    private final PlanVisitor infallibleNodes = plan -> {
        plan.visitReads(fallibleReads);
        return hasFallibleRead ? TreeWalk.STOP : TreeWalk.CONTINUE;
    };
    private boolean isFirstInputFixed;
    /**
     * Whether the order search changed the dependencies, their links or the join types since it last ordered them.
     */
    private boolean isOrderStale;
    private OutputSchema liftedOutput;
    private final ExpressionVisitor liftedInputKeys = conjunct -> KeyColumns.isStepKey(conjunct, liftedOutput) ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private final ExpressionVisitor liftedInputReads = expression ->
            expression instanceof ColumnExpression column && liftedOutput.getColumnIndexById(column.getColumnId()) >= 0
                    ? TreeWalk.STOP : TreeWalk.CONTINUE;

    /**
     * Borrows {@code markedIndexes}, {@code stagedIndexes}, {@code bestOrder}, {@code roots}, {@code inCounts},
     * {@code candidateOrder} and {@code pendingSources} as temporaries of one call, and the other lists and the pool of
     * child sets as temporaries of one ordering.
     */
    JoinOrderSolver(
            OptimiserContext context,
            PlanNodePools planNodes,
            IntHashSet markedIndexes,
            IntList stagedIndexes,
            IntList bestOrder,
            IntList roots,
            IntList inCounts,
            IntList candidateOrder,
            IntList pendingSources,
            IntSortedList ready,
            ObjList<IntHashSet> children,
            ObjectPool<IntHashSet> childrenPool,
            ObjList<JoinKind> joinTypes,
            ObjList<JoinDependency> stagedDependencies,
            LongList laterInputs
    ) {
        this.context = context;
        this.dependencyPool = planNodes.joinDependencies;
        this.equalityPool = planNodes.joinEqualities;
        this.markedIndexes = markedIndexes;
        this.stagedIndexes = stagedIndexes;
        this.bestOrder = bestOrder;
        this.roots = roots;
        this.semanticEdges = roots;
        this.inCounts = inCounts;
        this.candidateOrder = candidateOrder;
        this.pendingSources = pendingSources;
        this.ready = ready;
        this.children = children;
        this.childrenPool = childrenPool;
        this.joinTypes = joinTypes;
        this.stagedDependencies = stagedDependencies;
        this.laterInputs = laterInputs;
    }

    @Override
    public void clear() {
        bestJoinTypes.clear();
        filteredColumnKeys.clear();
        hintPositions.clear();
        hintedGroups.clear();
        hintedMasterBuilds.clear();
        hintedOrder.clear();
        keyPartners.clear();
        movedKeys.clear();
        replacedKeys.clear();
        dependencies = null;
        graph = null;
        hintedCount = 0;
        isFirstInputFixed = false;
        isOrderStale = false;
        liftedOutput = null;
    }

    /**
     * Selects the order of a join binding left a graph for and publishes the keys, join types and ordered inputs; the
     * caller places the graph's filter conjuncts. An input binding added after the graph joins as an unkeyed CROSS
     * step. The first input stays first when the join designates its timestamp and a part of the query requires it,
     * {@code isTimestampRequired}; when the order leads with another input, the join designates no timestamp. It also
     * stays first when an input may yield other rows on another evaluation, judged by the columns the query reads,
     * {@code readColumnIds}, or a step reads columns of other inputs, as a LATERAL one does. Unless decorrelation
     * rewrites the join, {@code isDecorrelated}, a key-less CROSS or LEFT input of the master side of a RIGHT or FULL
     * step joins after that step, see {@link #liftKeylessInputs}: decorrelation, which runs after ordering, adds
     * domain inputs to the join and keys its steps on correlation columns, see {@link CorrelationKeys}, while an
     * {@link JoinKind#OUTER_CROSS} or {@link JoinKind#OUTER_LEFT} step must follow its outer step with no other step
     * between, or only INNER steps for the latter, and hold no key. The order leads with the inputs a leading hint
     * names, unless the join semantics forbid it, see {@link #applyLeadingHint}, which may move the first input where
     * only the caution of this rule keeps it first.
     */
    void order(JoinPlan join, boolean isTimestampRequired, IntHashSet readColumnIds, boolean isDecorrelated) throws SqlException {
        of(join, join.getGraph(), isTimestampRequired, readColumnIds);
        try {
            for (int i = dependencies.size(), n = join.getInputs().size(); i < n; i++) {
                dependencies.add(null);
            }
            final boolean isLeadingCrossJoin = !hasLeadingJoinDependency(join);
            indexOrderingConstraints();
            linkDependencies();
            for (int i = 0, n = dependencies.size(); i < n; i++) {
                final JoinDependency dependency = dependencies.getQuick(i);
                final JoinKind type = joinTypes.getQuick(i);
                if (!type.isBarrier()) {
                    joinTypes.setQuick(i, dependency != null && dependency.getParents().size() > 0 ? JoinKind.INNER : JoinKind.CROSS);
                } else if (type.isTemporal() || type == JoinKind.UNNEST) {
                    if (i == 0 && type == JoinKind.UNNEST) {
                        throw new IllegalStateException("UNNEST requires a master input");
                    }
                    semanticEdges.clear();
                    JoinGraph.addSemanticEdges(join.getInputs(), i, type, semanticEdges);
                    for (int k = 0, count = semanticEdges.size(); k < count; k += 2) {
                        addParent(semanticEdges.getQuick(k), i);
                    }
                }
            }
            for (int i = dependencies.size() - 1; i > 0; i--) {
                final JoinKind type = joinTypes.getQuick(i);
                if (type.isBarrier() && !type.isTemporal() && type != JoinKind.UNNEST && isAwaitedUnanchoredStep(i)) {
                    addParent(precedingAnchor(i), i);
                }
            }
            applyLeadingHint(join, isTimestampRequired, readColumnIds);
            join.setLeadingCrossJoinFixed(isFirstInputFixed && isLeadingCrossJoin);
            join.setOrderHinted(hintedCount > 0);
            reorder();
            applyPlacedGroupBy(join, readColumnIds);
            keyRepeatedColumnsEarlier(join);
            validateOrder();
            if (!isDecorrelated) {
                liftKeylessInputs(join, readColumnIds);
            }
            final ObjList<JoinInput> inputs = join.getInputs();
            for (int i = 0, n = bestOrder.size(); i < n; i++) {
                final int source = bestOrder.getQuick(i);
                final JoinInput input = inputs.getQuick(source);
                input.setJoinType(joinTypes.getQuick(source));
                final JoinDependency dependency = dependencies.getQuick(source);
                if (dependency != null && dependency.hasImpliedKeys()) {
                    addImpliedKeys(join, input, source, dependency);
                } else if (dependency != null) {
                    filteredColumnKeys.clear();
                    final ObjList<JoinEquality> keys = dependency.getKeys();
                    for (int k = 0, count = keys.size(); k < count; k++) {
                        final JoinEquality key = keys.getQuick(k);
                        if (replacedKeys.indexOf(key) > -1) {
                            continue;
                        }
                        if (key.getLeftSource() == source) {
                            addKey(join, input, key.getRightColumnId(), key.getLeftColumnId(), key.getRightName(), key.getLeftName(), key.getLeftPosition());
                        } else {
                            addKey(join, input, key.getLeftColumnId(), key.getRightColumnId(), key.getLeftName(), key.getRightName(), key.getRightPosition());
                        }
                    }
                }
                join.getOrderedInputs().add(input);
            }
            for (int i = 0, n = hintedGroups.size(); i < n; i += 2) {
                join.getNestedGroups().add(inputs.getQuick(hintedOrder.getQuick(hintedGroups.getQuick(i))));
                join.getNestedGroups().add(inputs.getQuick(hintedOrder.getQuick(hintedGroups.getQuick(i + 1) - 1)));
            }
            join.getOutput().setTimestampColumnId(LogicalPlans.joinTimestampColumnId(join, bestOrder.size()));
        } finally {
            clear();
        }
    }

    /**
     * Whether an earlier key of the input, the next of the ordered inputs of the join, keys the slave column on a
     * master column that an INNER step before it keys with this master column: every master row holds one value in the
     * two columns, or NULL in both where a later step NULL-extends them, so a slave row matches both keys or neither.
     */
    private static boolean isKeyImplied(JoinPlan join, JoinInput input, int masterId, int slaveId) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        final ObjList<JoinKey> keys = input.getKeys();
        for (int k = 0, n = keys.size(); k < n; k++) {
            final JoinKey key = keys.getQuick(k);
            if (key.getSlaveColumnId() != slaveId) {
                continue;
            }
            final int otherId = key.getMasterColumnId();
            for (int i = 1, count = ordered.size(); i < count; i++) {
                final JoinInput step = ordered.getQuick(i);
                if (step.getJoinType() == JoinKind.INNER && (step.hasKey(masterId, otherId) || step.hasKey(otherId, masterId))) {
                    return true;
                }
            }
        }
        return false;
    }

    private static int keyColumnType(JoinPlan join, JoinEquality key, int source) {
        final OutputSchema output = join.getInputs().getQuick(source).getSourceOutput();
        return output.getColumnType(output.getColumnIndexById(key.getColumnId(source)));
    }

    /**
     * Leads the order with the inputs the leading hint names, see {@link JoinGraph#getLeadingHint}, which
     * {@link #topologicalOrder} joins first, in the order {@link #readLeadingHint} gives them; it orders the other
     * inputs after them as it does without the hint. The join ignores the hint where {@link #leadingHintReason} says
     * why, which EXPLAIN shows, see {@link PlanHints}: the hint never changes what the join returns. Otherwise
     * {@link #orderBySemantics()} always finds the hinted order, and in the batch engine the join keeps the shape the
     * hint gives it, see {@link JoinPlan#getNestedGroups}, which {@link JoinShaping} builds. A candidate of the order
     * search that moves a key against the hinted order, see {@link #swap}, costs {@link Integer#MAX_VALUE}, and the
     * search keeps another one.
     */
    private void applyLeadingHint(JoinPlan join, boolean isTimestampRequired, IntHashSet readColumnIds) {
        final IntList hint = graph.getLeadingHint();
        if (hint.size() == 0) {
            return;
        }
        readLeadingHint();
        final String reason = leadingHintReason(join, isTimestampRequired, readColumnIds);
        if (reason != null) {
            context.getPlanHints().ignore(SqlHints.LEADING_HINT, join, reason);
            hintedGroups.clear();
            hintedOrder.clear();
            return;
        }
        hintedCount = hintedOrder.size();
        isFirstInputFixed = isFirstInputFixed && hintedOrder.getQuick(0) == 0;
        if (context.isBatch()) {
            // the first input of the order and of a group probes, and every other one is the right side of its join
            for (int i = 1; i < hintedCount; i++) {
                if (!isGroupStart(i)) {
                    final int input = hintedOrder.getQuick(i);
                    join.getInputs().getQuick(input).setHintedBuildSide(hintedMasterBuilds.contains(input) ? BuildSide.MASTER : BuildSide.SLAVE);
                }
            }
        }
    }

    /**
     * Marks the inputs that the place_group_by hint names for the pass that aggregates them before the join, see
     * {@link PartialAggregation}. Several inputs first join on their own: the order found without the hint moves them
     * next to each other, behind the last of them or else behind the first, unless a leading hint gives the order. The
     * join ignores the hint where the join semantics allow neither, which EXPLAIN shows.
     */
    private void applyPlacedGroupBy(JoinPlan join, IntHashSet readColumnIds) {
        final IntList named = graph.getPlacedGroupBy();
        if (named.size() == 0) {
            return;
        }
        final String reason = placeGroupBy(join, named, readColumnIds);
        if (reason != null) {
            context.getPlanHints().ignore(SqlHints.PLACE_GROUP_BY_HINT, join, reason);
            return;
        }
        for (int i = 0, n = named.size(); i < n; i++) {
            join.getInputs().getQuick(named.getQuick(i)).setGroupByPlaced(true);
        }
    }

    /**
     * Keys the outer step on the equalities that a later INNER join implies between its input and an input the order
     * joins before it, see {@link JoinEquality#isImplied}, turns the equalities its ON clause states into ON residual
     * conjuncts and records that the ON residual decides its NULL extension. The later join no longer keys on the key
     * an implied equality replaces, see {@link JoinEquality#getReplacedKey}.
     */
    private void addImpliedKeys(JoinPlan join, JoinInput input, int source, JoinDependency dependency) throws SqlException {
        final ObjList<JoinEquality> keys = dependency.getKeys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final JoinEquality key = keys.getQuick(i);
            if (key.isImplied()) {
                final int master = key.getOtherSource(source);
                input.addKey(key.getColumnId(master), key.getColumnId(source), key.getName(master), key.getName(source),
                        key.getPosition(source));
                if (key.getReplacedKey() != null) {
                    replacedKeys.add(key.getReplacedKey());
                }
            }
        }
        BoundExpression equalities = null;
        for (int i = keys.size() - 1; i > -1; i--) {
            final JoinEquality key = keys.getQuick(i);
            if (!key.isImplied()) {
                final int position = key.getPosition(source);
                final BoundExpression equality = context.bindEquality(key.getColumnId(key.getOtherSource(source)), key.getColumnId(source),
                        join.getOutput(), position);
                equalities = context.getRewriter().combineConjunction(equalities, equality, position);
            }
        }
        if (equalities != null) {
            input.setOnResidual(context.getRewriter().combineConjunction(equalities, input.getOnResidual(), equalities.getPosition()));
        }
        context.nullExtendByOnResidual(input);
    }

    /**
     * Adds a group that crosses no other one, before the first group that holds it, and returns its index.
     */
    private int addHintedGroup(int lo, int hi) {
        int index = 0;
        while (index < hintedGroups.size() && !(hintedGroups.getQuick(index) <= lo && hintedGroups.getQuick(index + 1) >= hi)) {
            index += 2;
        }
        hintedGroups.insert(index, hi);
        hintedGroups.insert(index, lo);
        return index;
    }

    /**
     * Keys the input on the master and the slave column, unless the input filters a repeated master key instead, see
     * {@link JoinKind#isRepeatedKeyFiltered} and {@link OptimiserContext#addKeyFilter}. A LEFT input does so when a key
     * already keys it on the master column: binding merges such keys only for an input it joins without crossing an
     * outer or temporal step, see {@code JoinGraphBuilder}. An ASOF or LT input does so where
     * {@link LogicalPlans#filteredKeyIndex} decides, unless full-fat joins are asked for: the full-fat join holds a
     * slave column its map value cannot hold, such as a STRING, in its map key alone. A later key on a slave column an
     * ASOF or LT input filters that way keys the column the filter equates it with, so that the input looks up one of
     * the two keys and checks the master for the other, see {@link JoinKey#getLookupKeyIndex}. An ASOF or LT input
     * drops a key that its other keys imply, see {@link #isKeyImplied}.
     */
    private void addKey(
            JoinPlan join,
            JoinInput input,
            int masterId,
            int slaveId,
            CharSequence masterName,
            CharSequence slaveName,
            int position
    ) throws SqlException {
        final JoinKind type = input.getJoinType();
        final int filteredColumnKey = filteredColumnKeys.get(slaveId);
        if (filteredColumnKey > -1) {
            final JoinKey key = input.getKeys().getQuick(filteredColumnKey);
            slaveId = key.getSlaveColumnId();
            slaveName = key.getSlaveName();
        }
        if ((type == JoinKind.ASOF || type == JoinKind.LT) && isKeyImplied(join, input, masterId, slaveId)) {
            return;
        }
        int keyIndex = -1;
        if (type == JoinKind.LEFT_OUTER) {
            keyIndex = input.indexOfMasterKey(masterId);
        } else if (type.isRepeatedKeyFiltered() && !context.isFullFatJoins()) {
            keyIndex = LogicalPlans.filteredKeyIndex(input.getKeys(), masterId, slaveId, input.getSourceOutput());
            if (keyIndex > -1) {
                filteredColumnKeys.put(slaveId, keyIndex);
            }
        }
        if (keyIndex > -1) {
            context.addKeyFilter(input, keyIndex, slaveId, input.getSourceOutput(), position);
        } else {
            input.addKey(masterId, slaveId, masterName, slaveName, position);
        }
    }

    private void addParent(int parent, int child) {
        JoinDependency dependency = dependencies.getQuick(child);
        if (dependency == null) {
            dependency = dependencyPool.next().of(child);
            dependencies.setQuick(child, dependency);
        }
        isOrderStale |= dependency.getParents().add(parent);
        isOrderStale |= link(parent, child);
    }

    /**
     * Appends the source to the candidate order, readies the inputs that waited for it alone, and returns its cost.
     * With {@code isKeySideFree}, it also readies the inputs that a key ties to the source, see
     * {@link #topologicalOrder}.
     */
    private int appendToOrder(int source, boolean isKeySideFree) {
        candidateOrder.add(source);
        inCounts.setQuick(source, -1);
        final IntHashSet sourceChildren = children.getQuick(source);
        for (int i = 0, n = sourceChildren.size(); i < n; i++) {
            final int child = sourceChildren.get(i);
            if (dependencies.getQuick(child) != null) {
                final int inCount = inCounts.getQuick(child) - 1;
                inCounts.setQuick(child, inCount);
                if (inCount == 0) {
                    ready.add(child);
                }
            }
        }
        if (isKeySideFree) {
            final IntHashSet partners = keyPartners.getQuick(source);
            for (int i = 0, n = partners.size(); i < n; i++) {
                final int partner = partners.get(i);
                if (inCounts.getQuick(partner) == 0 && markedIndexes.add(partner)) {
                    ready.add(partner);
                }
            }
        }
        return joinTypes.getQuick(source) == JoinKind.CROSS ? 10 : 5;
    }

    /**
     * The CROSS steps after the first step of the order.
     */
    private int countCrossSteps(IntList order) {
        int count = 0;
        for (int i = 1, n = order.size(); i < n; i++) {
            if (joinTypes.getQuick(order.getQuick(i)) == JoinKind.CROSS) {
                count++;
            }
        }
        return count;
    }
    /**
     * Whether a hinted group holds some of the positions from {@code lo} to {@code hi}, exclusive, and others, and not
     * all of them.
     */
    private boolean crossesHintedGroup(int lo, int hi) {
        for (int i = 0, n = hintedGroups.size(); i < n; i += 2) {
            final int groupLo = hintedGroups.getQuick(i);
            final int groupHi = hintedGroups.getQuick(i + 1);
            if (groupLo < hi && lo < groupHi && !(groupLo <= lo && groupHi >= hi) && !(lo <= groupLo && hi >= groupHi)) {
                return true;
            }
        }
        return false;
    }


    private boolean dependsOn(int source, int target) {
        pendingSources.clear();
        pendingSources.add(source);
        return isReachedFromPending(target, graph.getOrderingConstraints());
    }

    /**
     * Why the first input of the join must stay first whatever input the leading hint names first, null when the hint
     * may move it. {@link #of} keeps the first input first in more joins when no hint names another one: a dependent
     * step, LATERAL or of a sub-query predicate, only joins after the inputs it reads.
     */
    private @Nullable String firstInputReason(JoinPlan join, boolean isTimestampRequired) {
        if (isTimestampRequired && join.getOutput().getTimestampIndex() >= 0 || join.hasExplicitTimestamp()) {
            return PlanHints.TIMESTAMP_READ;
        }
        for (int i = 0, n = joinTypes.size(); i < n; i++) {
            final JoinKind type = joinTypes.getQuick(i);
            if (type.isTemporal() || type == JoinKind.UNNEST) {
                return PlanHints.TEMPORAL_STEP;
            }
        }
        return null;
    }
    /**
     * Fills the hinted order with {@link #bestOrder}, but with the {@code named} inputs next to each other as its only
     * group, behind the inputs before {@code position}.
     */
    private void gatherGroup(IntList named, int position) {
        hintedGroups.clear();
        hintedOrder.clear();
        markedIndexes.clear();
        markedIndexes.addAll(named);
        for (int i = 0, n = bestOrder.size(); i < n; i++) {
            if (i == position) {
                hintedGroups.add(hintedOrder.size());
                for (int k = 0; k < n; k++) {
                    if (markedIndexes.contains(bestOrder.getQuick(k))) {
                        hintedOrder.add(bestOrder.getQuick(k));
                    }
                }
                hintedGroups.add(hintedOrder.size());
            } else if (!markedIndexes.contains(bestOrder.getQuick(i))) {
                hintedOrder.add(bestOrder.getQuick(i));
            }
        }
    }


    private boolean hasLeadingJoinDependency(JoinPlan join) {
        final ObjList<JoinInput> inputs = join.getInputs();
        for (int i = 1, n = inputs.size(); i < n; i++) {
            final JoinInput input = inputs.getQuick(i);
            final JoinKind type = input.getJoinType();
            final JoinDependency dependency = dependencies.getQuick(i);
            if (type.isTemporal() || dependency != null && dependency.getParents().contains(0)
                    || i == 1 && type == JoinKind.LEFT_OUTER && input.getOnResidual() != null) {
                return true;
            }
        }
        final IntList constraints = graph.getOrderingConstraints();
        for (int i = 0, n = constraints.size(); i < n; i += 2) {
            if (constraints.getQuick(i) == 0 && inputs.getQuick(constraints.getQuick(i + 1)).getJoinType() != JoinKind.UNNEST) {
                return true;
            }
        }
        return false;
    }

    private boolean hasOrderingConstraint(int parent, int child) {
        final IntList constraints = graph.getOrderingConstraints();
        for (int i = 0, n = constraints.size(); i < n; i += 2) {
            if (constraints.getQuick(i) == parent && constraints.getQuick(i + 1) == child) {
                return true;
            }
        }
        return false;
    }

    private boolean hasOtherDependencyPath(JoinDependency source, int target) {
        pendingSources.clear();
        final IntHashSet sourceParents = source.getParents();
        for (int i = 0, n = sourceParents.size(); i < n; i++) {
            final int parent = sourceParents.get(i);
            if (parent != target) {
                pendingSources.add(parent);
            }
        }
        return isReachedFromPending(target, NO_CONSTRAINTS);
    }

    /**
     * Indexes the ordering constraints of the graph into {@link #laterInputs}: links them into the child sets, which
     * {@link #linkDependencies} relinks, sorts the inputs by them, see {@link JoinGraph#sortTopologically}, and sets the
     * inputs they order after each input, see {@link JoinGraph#setReachableInputs}.
     */
    private void indexOrderingConstraints() {
        final int count = dependencies.size();
        JoinGraph.sortTopologically(graph.getOrderingConstraints(), count, children, inCounts, ready, candidateOrder);
        JoinGraph.setReachableInputs(candidateOrder, children, count, laterInputs);
    }
    /**
     * Why the join semantics forbid the hinted order, null when they allow it. They do
     * <ul>
     * <li>when a LEFT, SEMI, ANTI or LATERAL step would join a group of inputs without all the inputs it reads, or lead
     * the join or a group;</li>
     * <li>when the edges of the hinted order, each named input after the one before it and every other input after the
     * last named one, form a cycle with the edges the join semantics impose, which {@link #orderBySemantics()} orders
     * by: then no order obeys both. The edges of the hinted order join no dependency, which would order every other input
     * after the last named one as a step with a parent, rather than as a CROSS step that waits until nothing else is
     * ready.</li>
     * </ul>
     */
    private @Nullable String hintedOrderReason(JoinPlan join) {
        // an outer or filtering step joins after the inputs it reads, so it leads neither the join nor a group
        if (joinTypes.getQuick(hintedOrder.getQuick(0)).isBarrier()) {
            return PlanHints.FORBIDDEN;
        }
        final int count = dependencies.size();
        final int hintCount = hintedOrder.size();
        hintPositions.setAll(count, -1);
        for (int i = 0; i < hintCount; i++) {
            hintPositions.setQuick(hintedOrder.getQuick(i), i);
        }
        // the edges orderBySemantics() orders by: the parents of the outer and temporal inputs, which it keeps, the keys
        // of the other inputs on outer and temporal inputs, the lateral dependencies and the ordering constraints; the
        // first input has no parents, as a key or a lateral dependency orders the later of its two inputs after the
        // other. An unkeyed CROSS input follows the RIGHT and FULL inputs before it without a constraint, as it trails
        // the order that no hint names, so a hint needs the edge.
        final IntList edges = semanticEdges;
        edges.clear();
        int nulling = -1;
        for (int i = 0; i < count; i++) {
            if (nulling > -1) {
                edges.add(nulling);
                edges.add(i);
            }
            if (joinTypes.getQuick(i).isMasterNulling()) {
                nulling = i;
            }
            final JoinDependency dependency = dependencies.getQuick(i);
            if (dependency == null) {
                continue;
            }
            if (joinTypes.getQuick(i).isBarrier()) {
                final IntHashSet parents = dependency.getParents();
                for (int k = 0, n = parents.size(); k < n; k++) {
                    edges.add(parents.get(k));
                    edges.add(i);
                }
            } else {
                final ObjList<JoinEquality> keys = dependency.getKeys();
                for (int k = 0, n = keys.size(); k < n; k++) {
                    final int other = keys.getQuick(k).getOtherSource(i);
                    if (joinTypes.getQuick(other).isBarrier()) {
                        edges.add(other);
                        edges.add(i);
                    }
                }
            }
        }
        edges.addAll(graph.getLateralDependencies());
        edges.addAll(graph.getOrderingConstraints());
        if (hintedGroups.size() > 0) {
            if (!isRelational()) {
                return PlanHints.TEMPORAL_GROUP;
            }
            for (int i = 0, n = hintedGroups.size(); i < n; i += 2) {
                if (!isGroupClosed(join, edges, hintedGroups.getQuick(i), hintedGroups.getQuick(i + 1))) {
                    return PlanHints.FORBIDDEN;
                }
            }
        }
        // the edges of the hinted order
        for (int i = 1; i < hintCount; i++) {
            edges.add(hintedOrder.getQuick(i - 1));
            edges.add(hintedOrder.getQuick(i));
        }
        final int last = hintedOrder.getQuick(hintCount - 1);
        for (int i = 0; i < count; i++) {
            if (hintPositions.getQuick(i) < 0) {
                edges.add(last);
                edges.add(i);
            }
        }
        final boolean isOrdered = JoinGraph.sortTopologically(edges, count, children, inCounts, ready, candidateOrder) == count;
        // the sort linked its edges into the child sets
        linkDependencies();
        return isOrdered ? null : PlanHints.FORBIDDEN;
    }


    /**
     * True when neither a key nor an ordering constraint orders the step after another input, while a key or an
     * ordering constraint orders another input after it: such a step would otherwise lead the order without a master.
     */
    private boolean isAwaitedUnanchoredStep(int source) {
        if (!isParentless(source)) {
            return false;
        }
        boolean isAwaited = children.getQuick(source).size() > 0;
        final IntList constraints = graph.getOrderingConstraints();
        for (int i = 0, n = constraints.size(); i < n; i += 2) {
            if (constraints.getQuick(i + 1) == source) {
                return false;
            }
            isAwaited |= constraints.getQuick(i) == source;
        }
        return isAwaited;
    }

    /**
     * True when a path of ordering constraints orders {@code parent} before {@code child}, see {@link #laterInputs}.
     */
    private boolean isConstrainedBefore(int parent, int child) {
        return JoinGraph.isReachable(laterInputs, dependencies.size(), parent, child);
    }

    /**
     * Whether the group of the hinted order from {@code lo} to {@code hi}, exclusive, may join on its own: it starts with
     * an input that an INNER or CROSS step joins, and every LEFT, SEMI, ANTI or LATERAL step in it reads no input
     * outside it. {@code edges} holds the edges the join semantics impose, as parent and child pairs.
     */
    private boolean isGroupClosed(JoinPlan join, IntList edges, int lo, int hi) {
        if (joinTypes.getQuick(hintedOrder.getQuick(lo)).isBarrier()) {
            return false;
        }
        for (int i = 0, n = edges.size(); i < n; i += 2) {
            final int child = edges.getQuick(i + 1);
            final int position = hintPositions.getQuick(child);
            if (position >= lo && position < hi && (joinTypes.getQuick(child).isBarrier() || join.getInputs().getQuick(child).isDependent())) {
                final int parent = hintPositions.getQuick(edges.getQuick(i));
                if (parent < lo || parent >= hi) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * True when the key-less CROSS or LEFT step at {@code position} of the order can join after the RIGHT or FULL step
     * at {@code outer}: its rows do not vary across evaluations, judged by the columns the query reads,
     * {@code readColumnIds}, nor does the ON clause of a LEFT step, no lateral input depends on it, no step before the
     * outer one waits for it, its own ON clause states no conjunct the graph places, and neither a key nor an ON
     * condition of a step up to the outer one, nor an ON conjunct of the graph reads it.
     */
    private boolean isLiftable(JoinPlan join, int source, int position, int outer, IntHashSet readColumnIds) {
        final ObjList<JoinInput> inputs = join.getInputs();
        final JoinInput input = inputs.getQuick(source);
        final BoundExpression onResidual = input.getOnResidual();
        if (onResidual != null && !LogicalPlans.isOrderIndependent(onResidual)) {
            return false;
        }
        if (input.isDependent() || input.getInput() == null || !LogicalPlans.isResultStable(input.getInput(), context.isParallelGroupByEnabled(), readColumnIds)) {
            return false;
        }
        final IntList lateral = graph.getLateralDependencies();
        for (int i = 0, n = lateral.size(); i < n; i++) {
            if (lateral.getQuick(i) == source) {
                return false;
            }
        }
        final IntList constraints = graph.getOrderingConstraints();
        for (int i = 0, n = constraints.size(); i < n; i += 2) {
            if (constraints.getQuick(i) == source && bestOrder.indexOf(constraints.getQuick(i + 1), 0, bestOrder.size()) < outer) {
                return false;
            }
        }
        for (int i = 0, n = graph.getConstantFilters().size(); i < n; i++) {
            if (graph.getConstantFilterOrigin(i) == source) {
                return false;
            }
        }
        liftedOutput = input.getSourceOutput();
        for (int i = position + 1; i <= outer; i++) {
            final int step = bestOrder.getQuick(i);
            final JoinDependency dependency = dependencies.getQuick(step);
            if (dependency != null) {
                final ObjList<JoinEquality> keys = dependency.getKeys();
                for (int k = 0, count = keys.size(); k < count; k++) {
                    final JoinEquality key = keys.getQuick(k);
                    if (key.getLeftSource() == source || key.getRightSource() == source) {
                        return false;
                    }
                }
            }
            if (isLiftedInputRead(inputs.getQuick(step).getOnResidual())) {
                return false;
            }
        }
        final ObjList<BoundExpression> residuals = graph.getResiduals();
        for (int i = 0, n = residuals.size(); i < n; i++) {
            final boolean isRead = isLiftedInputRead(residuals.getQuick(i));
            for (int k = 0, count = graph.getResidualOwnerCount(i); k < count; k++) {
                final int owner = graph.getResidualOwner(i, k);
                if (owner == source || isRead && owner >= 0) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * True when the key-less LEFT input {@code source}, which {@link #isLiftable} lifts past a RIGHT or FULL step, can
     * also join after the next step of the order, {@code step}: an INNER step, which holds a key, none of whose keys
     * reads the input. The ordering constraints that order the outer step after the inputs of its master side, and the
     * steps after the outer step after it, hold for an OUTER LEFT step through the outer step's record. The binder
     * orders the input before an INNER step only for an ON conjunct of the step that reads the input, a key, or else
     * one the graph places, which {@link #isLiftable} rejects: an INNER step has no ON residual of its own.
     */
    private boolean isLeftLiftedPast(JoinPlan join, int source, int step) {
        if (joinTypes.getQuick(step) != JoinKind.INNER) {
            return false;
        }
        final ObjList<JoinEquality> keys = dependencies.getQuick(step).getKeys();
        assert keys.size() > 0 && join.getInputs().getQuick(step).getOnResidual() == null : "INNER step without a key or with an ON residual";
        for (int k = 0, count = keys.size(); k < count; k++) {
            if (keys.getQuick(k).getOtherSource(step) == source) {
                return false;
            }
        }
        assert !hasOrderingConstraint(source, step) : "ON conjunct of an INNER step reads a lifted input";
        return true;
    }

    private boolean isGroupStart(int position) {
        for (int i = 0, n = hintedGroups.size(); i < n; i += 2) {
            if (hintedGroups.getQuick(i) == position) {
                return true;
            }
        }
        return false;
    }

    private boolean isHintedGroup(int lo, int hi) {
        for (int i = 0, n = hintedGroups.size(); i < n; i += 2) {
            if (hintedGroups.getQuick(i) == lo && hintedGroups.getQuick(i + 1) == hi) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether {@link StepKeyProjection} keys the step on a condition that the graph has no key for.
     */
    private boolean isKeyedLater(JoinInput step) {
        if (!context.isBatch() || step.getOnResidual() == null) {
            return false;
        }
        liftedOutput = step.getSourceOutput();
        return !LogicalPlans.walkConjuncts(step.getOnResidual(), liftedInputKeys);
    }

    private boolean isKeyless(int source) {
        final JoinDependency dependency = dependencies.getQuick(source);
        return dependency == null || dependency.getKeys().size() == 0;
    }

    private boolean isLiftedInputRead(BoundExpression expression) {
        return expression != null && !expression.walk(liftedInputReads);
    }

    private boolean isParentless(int source) {
        final JoinDependency dependency = dependencies.getQuick(source);
        return dependency == null || dependency.getParents().size() == 0;
    }

    private boolean isReachedFromPending(int target, IntList constraints) {
        markedIndexes.clear();
        while (pendingSources.size() > 0) {
            final int last = pendingSources.size() - 1;
            final int node = pendingSources.getQuick(last);
            pendingSources.setPos(last);
            if (node == target) {
                return true;
            }
            if (markedIndexes.add(node)) {
                final JoinDependency dependency = dependencies.getQuick(node);
                if (dependency != null) {
                    final IntHashSet parents = dependency.getParents();
                    for (int i = 0, n = parents.size(); i < n; i++) {
                        pendingSources.add(parents.get(i));
                    }
                }
                for (int i = 0, n = constraints.size(); i < n; i += 2) {
                    if (constraints.getQuick(i + 1) == node) {
                        pendingSources.add(constraints.getQuick(i));
                    }
                }
            }
        }
        return false;
    }

    /**
     * Whether one of two keys of the step can go as the equality they imply holds without it, see
     * {@link #keyRepeatedColumnsEarlier}: join keys on the three columns match transitively, and either a key of an
     * INNER step holds the equality, or the method keys or filters an INNER or CROSS input on it, which no RIGHT, FULL
     * or SPLICE step, the last of them before the step at {@code nulling}, separates from the step.
     */
    private boolean isRepeatedKeyReplaced(JoinPlan join, int step, JoinEquality a, JoinEquality b, IntList positions, int nulling) throws SqlException {
        final int stepType = keyColumnType(join, a, step);
        final int aSource = a.getOtherSource(step);
        final int bSource = b.getOtherSource(step);
        if (a.getColumnId(step) != b.getColumnId(step) || a.getColumnId(aSource) == b.getColumnId(bSource)
                || !LogicalPlans.isExactKeyType(stepType, keyColumnType(join, a, aSource))
                || !LogicalPlans.isExactKeyType(stepType, keyColumnType(join, b, bSource))) {
            return false;
        }
        final boolean isALater = positions.getQuick(aSource) > positions.getQuick(bSource);
        final int later = isALater ? aSource : bSource;
        final int earlier = isALater ? bSource : aSource;
        final JoinDependency dependency = dependencies.getQuick(later);
        if (joinTypes.getQuick(later) == JoinKind.INNER && dependency.findKey(a.getColumnId(aSource), b.getColumnId(bSource)) != null) {
            return true;
        }
        final JoinKind type = joinTypes.getQuick(step);
        if (type != JoinKind.INNER && type != JoinKind.RIGHT_OUTER || joinTypes.getQuick(later).isBarrier()
                || joinTypes.getQuick(earlier).isBarrier() || positions.getQuick(later) <= nulling) {
            return false;
        }
        if (aSource == bSource) {
            final int position = a.getPosition(aSource);
            graph.addResidual(context.bindEquality(b.getColumnId(bSource), a.getColumnId(aSource), join.getOutput(), position), aSource);
            return true;
        }
        addParent(earlier, later);
        dependencies.getQuick(later).getKeys().add(equalityPool.next().ofDerived(isALater ? b : a, earlier, isALater ? a : b, later));
        joinTypes.setQuick(later, JoinKind.INNER);
        return true;
    }

    /**
     * Whether no step matches rows by their time or their order, and none NULL-extends the rows of the steps before it.
     */
    private boolean isRelational() {
        for (int i = 0, n = joinTypes.size(); i < n; i++) {
            final JoinKind type = joinTypes.getQuick(i);
            if (type.isTemporal() || type == JoinKind.UNNEST || type.isMasterNulling()) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether every input and condition of the join gives the same values when the join reads it in another order.
     */
    private boolean isStable(JoinPlan join, IntHashSet readColumnIds) {
        final ObjList<JoinInput> inputs = join.getInputs();
        for (int i = 0, n = inputs.size(); i < n; i++) {
            final LogicalPlan input = inputs.getQuick(i).getInput();
            if (!LogicalPlans.isStableAcrossRewinds(input) && !LogicalPlans.isResultStable(input, context.isParallelGroupByEnabled(), readColumnIds)) {
                return false;
            }
        }
        final ObjList<BoundExpression> residuals = graph.getResiduals();
        for (int i = 0, n = residuals.size(); i < n; i++) {
            if (!residuals.getQuick(i).walk(STABLE_NODES)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Where two keys of a step read one of its columns, they equate the columns they read on the inputs before it.
     * Drops one of the two keys where a key of an INNER step holds that equality already. Otherwise, where the step
     * drops the rows that fail it, an INNER or a RIGHT step, keys the later of these inputs on the other, or filters
     * the input both keys read, in place of one of the two keys: the rows drop out at the first step that can tell.
     * The steps run last to first, as a key moves to an earlier step.
     */
    private void keyRepeatedColumnsEarlier(JoinPlan join) throws SqlException {
        final IntList positions = inCounts;
        positions.setAll(dependencies.size(), 0);
        int nulling = -1;
        for (int i = 0, n = bestOrder.size(); i < n; i++) {
            positions.setQuick(bestOrder.getQuick(i), i);
            if (joinTypes.getQuick(bestOrder.getQuick(i)).isMasterNulling()) {
                nulling = i;
            }
        }
        for (int position = bestOrder.size() - 1; position > 0; position--) {
            final int step = bestOrder.getQuick(position);
            if (position == nulling) {
                do {
                    nulling--;
                } while (nulling > -1 && !joinTypes.getQuick(bestOrder.getQuick(nulling)).isMasterNulling());
            }
            final JoinDependency dependency = dependencies.getQuick(step);
            if (dependency != null && !dependency.hasImpliedKeys()) {
                final ObjList<JoinEquality> keys = dependency.getKeys();
                for (int i = keys.size() - 1; i > 0; i--) {
                    for (int k = i - 1; k >= 0; k--) {
                        if (isRepeatedKeyReplaced(join, step, keys.getQuick(i), keys.getQuick(k), positions, nulling)) {
                            // the key that reads the earlier input stays
                            if (positions.getQuick(keys.getQuick(i).getOtherSource(step)) < positions.getQuick(keys.getQuick(k).getOtherSource(step))) {
                                keys.setQuick(k, keys.getQuick(i));
                            }
                            keys.remove(i);
                            break;
                        }
                    }
                }
            }
        }
    }

    /**
     * Why the join ignores its leading hint, which {@link #readLeadingHint} read, null when it follows it. The join
     * ignores the hint
     * <ul>
     * <li>when its first input must stay first and the hint moves it, see {@link #firstInputReason};</li>
     * <li>when an input or a condition may give other values when the join reads it in another shape, see
     * {@link LogicalPlans#isStableAcrossRewinds}, and the hint moves the first input, or groups inputs, or has
     * a step build the inputs it joins to; an input that may yield other rows to a second cursor yields the same ones
     * to the only cursor the join opens over it;</li>
     * <li>when a condition may fail on rows that the order of the query drops first, see {@link #mayFail};</li>
     * <li>when the join semantics forbid the order, see {@link #hintedOrderReason}.</li>
     * </ul>
     */
    private @Nullable String leadingHintReason(JoinPlan join, boolean isTimestampRequired, IntHashSet readColumnIds) {
        final boolean isReversed = hintedMasterBuilds.size() > 0;
        final boolean isGrouped = hintedGroups.size() > 0;
        if ((isReversed || isGrouped) && !context.isBatch()) {
            return PlanHints.BATCH_ONLY;
        }
        final boolean isFirstInputMoved = isFirstInputFixed && hintedOrder.getQuick(0) != 0;
        if (isFirstInputMoved || isReversed) {
            final String reason = firstInputReason(join, isTimestampRequired);
            if (reason != null) {
                return reason;
            }
        }
        if ((isFirstInputMoved || isReversed || isGrouped) && !isStable(join, readColumnIds)) {
            return PlanHints.VOLATILE_INPUT;
        }
        return context.isBatch() && mayFail(join) ? PlanHints.FALLIBLE_CONDITION : hintedOrderReason(join);
    }

    /**
     * Joins a key-less CROSS or LEFT input that the master side of a RIGHT or FULL step holds after that step instead,
     * as an {@link JoinKind#OUTER_CROSS} or {@link JoinKind#OUTER_LEFT} step, so the outer step joins each master row
     * once instead of once per row the input joins to it, and a LEFT input evaluates its ON clause only for the rows
     * the outer step keeps. Only INNER and CROSS steps may lie between the input and the outer step, and the input must
     * not be the first, see {@link #isLiftable}. A LEFT input stays before a keyed FULL step: that step keeps every
     * master row, so the ON clause would evaluate no less often, and more often for a master row that joins several
     * rows. So does one that {@link #isKeyedLater} tells: it looks its rows up. Per outer step it lifts the latest such
     * input alone, which reads the outer step's record. An OUTER_CROSS step gates its master, see {@code
     * OuterCrossJoinRecordCursorFactory}, so it directly follows the outer step. An OUTER_LEFT step also follows the
     * keyed INNER steps after the outer step that do not read it, as a key-less LEFT input follows the keyed steps of a
     * join without an outer step, see {@link JoinGraph#getLateInputs}: they read their master row by row, so the outer
     * step's record describes the row the LEFT step reads, see {@link #isLeftLiftedPast}. An input the leading hint
     * leads the order with stays in place.
     */
    private void liftKeylessInputs(JoinPlan join, IntHashSet readColumnIds) {
        for (int outer = 2, n = bestOrder.size(); outer < n; outer++) {
            final int outerSource = bestOrder.getQuick(outer);
            final JoinKind outerType = joinTypes.getQuick(outerSource);
            if (outerType != JoinKind.RIGHT_OUTER && outerType != JoinKind.FULL_OUTER) {
                continue;
            }
            final boolean isLeftLifted = outerType == JoinKind.RIGHT_OUTER || isKeyless(outerSource);
            // the hinted inputs keep their positions
            for (int position = outer - 1; position > 0 && position >= hintedCount; position--) {
                final int source = bestOrder.getQuick(position);
                final JoinKind type = joinTypes.getQuick(source);
                final boolean isLeft = type == JoinKind.LEFT_OUTER && isLeftLifted && isKeyless(source) && !isKeyedLater(join.getInputs().getQuick(source));
                if ((type == JoinKind.CROSS || isLeft) && isLiftable(join, source, position, outer, readColumnIds)) {
                    int target = outer;
                    while (isLeft && target + 1 < n && isLeftLiftedPast(join, source, bestOrder.getQuick(target + 1))) {
                        target++;
                    }
                    bestOrder.removeIndex(position);
                    bestOrder.insert(target, source);
                    joinTypes.setQuick(source, isLeft ? JoinKind.OUTER_LEFT : JoinKind.OUTER_CROSS);
                    break;
                }
                if (type.isBarrier()) {
                    break;
                }
            }
        }
    }

    private boolean link(int parent, int child) {
        return children.getQuick(parent).add(child);
    }

    private void linkDependencies() {
        for (int i = 0, n = children.size(); i < n; i++) {
            children.getQuick(i).clear();
        }
        for (int i = 0, n = dependencies.size(); i < n; i++) {
            final JoinDependency dependency = dependencies.getQuick(i);
            if (dependency != null) {
                final IntHashSet parents = dependency.getParents();
                for (int k = 0, count = parents.size(); k < count; k++) {
                    link(parents.get(k), i);
                }
            }
        }
    }

    /**
     * Collects the inputs that the keys tie to each input, whichever of the two holds the key, into
     * {@link #keyPartners}. A key of a RIGHT, FULL or SPLICE step ties no input to it: the step joins after every input
     * before it.
     */
    private void linkKeyPartners() {
        keyPartners.clear();
        for (int i = 0, n = dependencies.size(); i < n; i++) {
            keyPartners.add(childrenPool.next());
        }
        for (int i = 0, n = dependencies.size(); i < n; i++) {
            final JoinDependency dependency = dependencies.getQuick(i);
            if (dependency != null) {
                final ObjList<JoinEquality> keys = dependency.getKeys();
                for (int k = 0, count = keys.size(); k < count; k++) {
                    final int left = keys.getQuick(k).getLeftSource();
                    final int right = keys.getQuick(k).getRightSource();
                    if (!joinTypes.getQuick(left).isMasterNulling() && !joinTypes.getQuick(right).isMasterNulling()) {
                        keyPartners.getQuick(left).add(right);
                        keyPartners.getQuick(right).add(left);
                    }
                }
            }
        }
    }

    /**
     * Whether a condition over several inputs, or one of a sub-query over the columns of others, may fail on a column
     * value, see {@link Fallibility}: in another order it may read rows that the order of the query drops first.
     */
    private boolean mayFail(JoinPlan join) {
        hasFallibleRead = false;
        final ObjList<BoundExpression> residuals = graph.getResiduals();
        for (int i = 0, n = residuals.size(); i < n; i++) {
            final BoundExpression residual = residuals.getQuick(i);
            if (Fallibility.mayFailOnColumnValue(residual) && !LogicalPlans.hasSingleColumnSource(residual, join)) {
                return true;
            }
        }
        final ObjList<JoinInput> inputs = join.getInputs();
        for (int i = 0, n = inputs.size(); i < n; i++) {
            final JoinInput input = inputs.getQuick(i);
            if (input.getOnResidual() != null && Fallibility.mayFailOnColumnValue(input.getOnResidual())
                    || input.isDependent() && !input.getInput().walkTopDown(infallibleNodes)) {
                return true;
            }
        }
        return false;
    }

    private JoinDependency moveClauses(JoinDependency from, JoinDependency to) {
        final JoinDependency retained = dependencyPool.next().of(from.getSlave());
        int nextPosition = 0;
        final ObjList<JoinEquality> keys = from.getKeys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final JoinDependency target;
            if (nextPosition < stagedIndexes.size() && i == stagedIndexes.getQuick(nextPosition)) {
                target = to;
                nextPosition++;
            } else {
                target = retained;
            }
            final JoinEquality key = keys.getQuick(i);
            target.getKeys().add(key);
            final int parent = key.getOtherSource(target.getSlave());
            target.getParents().add(parent);
            // Old reverse edges may remain; only a dependency's current parent
            // count admits it to the queue.
            link(parent, target.getSlave());
        }
        return retained;
    }

    private void of(JoinPlan join, JoinGraph graph, boolean isTimestampRequired, IntHashSet readColumnIds) {
        clear();
        children.clear();
        childrenPool.clear();
        joinTypes.clear();
        this.graph = graph;
        this.dependencies = graph.getDependencies();
        isFirstInputFixed = isTimestampRequired && join.getOutput().getTimestampIndex() >= 0 || join.hasExplicitTimestamp()
                || graph.getLateralDependencies().size() > 0;
        final ObjList<JoinInput> inputs = join.getInputs();
        for (int i = 0, n = inputs.size(); i < n; i++) {
            final JoinInput input = inputs.getQuick(i);
            final JoinKind type = input.getJoinType();
            children.add(childrenPool.next());
            joinTypes.add(type);
            isFirstInputFixed = isFirstInputFixed || type.isTemporal() || type == JoinKind.UNNEST || input.isDependent()
                    || !LogicalPlans.isResultStable(input.getInput(), context.isParallelGroupByEnabled(), readColumnIds);
        }
        for (int i = 0, n = graph.getResiduals().size(); !isFirstInputFixed && i < n; i++) {
            isFirstInputFixed = !LogicalPlans.isOrderIndependent(graph.getResiduals().getQuick(i));
        }
    }

    /**
     * Orders by the edges the join semantics impose alone, after the hinted inputs when the join takes the hinted
     * order, see {@link #topologicalOrder}, leaving the order in {@link #candidateOrder}, and keys every INNER or CROSS
     * step by the equalities whose other input the order joins earlier. A key that reads an outer or temporal input
     * stays where it is.
     */
    private void orderBySemantics() {
        movedKeys.clear();
        for (int i = 1, n = dependencies.size(); i < n; i++) {
            if (joinTypes.getQuick(i).isBarrier()) {
                continue;
            }
            joinTypes.setQuick(i, JoinKind.CROSS);
            final JoinDependency dependency = dependencies.getQuick(i);
            if (dependency != null) {
                dependencies.setQuick(i, null);
                final ObjList<JoinEquality> keys = dependency.getKeys();
                for (int k = 0, count = keys.size(); k < count; k++) {
                    final JoinEquality key = keys.getQuick(k);
                    final int other = key.getOtherSource(i);
                    if (joinTypes.getQuick(other).isBarrier()) {
                        addParent(other, i);
                        dependencies.getQuick(i).getKeys().add(key);
                    } else {
                        movedKeys.add(key);
                    }
                }
            }
        }
        final IntList lateral = graph.getLateralDependencies();
        for (int i = 0, n = lateral.size(); i < n; i += 2) {
            final int input = lateral.getQuick(i + 1);
            addParent(lateral.getQuick(i), input);
            if (!joinTypes.getQuick(input).isBarrier()) {
                joinTypes.setQuick(input, JoinKind.INNER);
            }
        }
        final IntList constraints = graph.getOrderingConstraints();
        for (int i = 0, n = constraints.size(); i < n; i += 2) {
            addParent(constraints.getQuick(i), constraints.getQuick(i + 1));
        }
        linkDependencies();
        if (topologicalOrder(true) == Integer.MAX_VALUE) {
            throw new IllegalStateException("join semantics admit no order");
        }
        final IntList positions = inCounts;
        for (int i = 0, n = candidateOrder.size(); i < n; i++) {
            positions.setQuick(candidateOrder.getQuick(i), i);
        }
        for (int i = 0, n = movedKeys.size(); i < n; i++) {
            final JoinEquality key = movedKeys.getQuick(i);
            final boolean isLeftLater = positions.getQuick(key.getLeftSource()) > positions.getQuick(key.getRightSource());
            final int slave = isLeftLater ? key.getLeftSource() : key.getRightSource();
            addParent(isLeftLater ? key.getRightSource() : key.getLeftSource(), slave);
            dependencies.getQuick(slave).getKeys().add(key);
        }
        for (int i = 0, n = joinTypes.size(); i < n; i++) {
            final JoinDependency dependency = dependencies.getQuick(i);
            if (joinTypes.getQuick(i) == JoinKind.CROSS && dependency != null && dependency.getKeys().size() > 0) {
                joinTypes.setQuick(i, JoinKind.INNER);
            }
        }
    }

    /**
     * Has {@link #bestOrder} join the {@code named} inputs of the place_group_by hint next to each other, as a group of
     * their own where they are several; a leading hint keeps the order it gives. Returns why the join cannot follow the
     * hint, null when it can.
     */
    private @Nullable String placeGroupBy(JoinPlan join, IntList named, IntHashSet readColumnIds) {
        if (!context.isBatch()) {
            return PlanHints.BATCH_ONLY;
        }
        for (int i = 0, n = joinTypes.size(); i < n; i++) {
            if (joinTypes.getQuick(i).isTemporal() || joinTypes.getQuick(i) == JoinKind.UNNEST) {
                return PlanHints.TEMPORAL_GROUP;
            }
        }
        final int count = named.size();
        if (count == 1) {
            return joinTypes.getQuick(named.getQuick(0)).isFiltering() ? PlanHints.FORBIDDEN : null;
        }
        if (count == dependencies.size()) {
            return PlanHints.EVERY_INPUT;
        }
        if (!isStable(join, readColumnIds)) {
            return PlanHints.VOLATILE_INPUT;
        }
        int first = bestOrder.size();
        int last = -1;
        for (int i = 0; i < count; i++) {
            final int position = bestOrder.indexOf(named.getQuick(i), 0, bestOrder.size());
            first = Math.min(first, position);
            last = Math.max(last, position);
        }
        // a group of the first inputs reads the rows that they join anyway
        if ((first > 0 || last != count - 1) && mayFail(join)) {
            return PlanHints.FALLIBLE_CONDITION;
        }
        if (hintedCount > 0) {
            final boolean isGroup = last - first + 1 == count && last < hintedCount && !crossesHintedGroup(first, last + 1);
            if (!isGroup) {
                return "the leading hint does not join its tables on their own";
            }
            if (isHintedGroup(first, last + 1)) {
                return null;
            }
            final int index = addHintedGroup(first, last + 1);
            final String reason = hintedOrderReason(join);
            if (reason != null) {
                hintedGroups.removeIndex(index + 1);
                hintedGroups.removeIndex(index);
            }
            return reason;
        }
        String reason = null;
        for (int i = 0; i < 2; i++) {
            gatherGroup(named, i == 0 ? last : first);
            if (isFirstInputFixed && hintedOrder.getQuick(0) != 0) {
                reason = PlanHints.FORBIDDEN;
                continue;
            }
            reason = hintedOrderReason(join);
            if (reason == null) {
                hintedCount = hintedOrder.size();
                orderBySemantics();
                setBestOrder();
                return null;
            }
        }
        hintedGroups.clear();
        hintedOrder.clear();
        return reason;
    }

    /**
     * The nearest input written before the step that does not wait for it, or the first input.
     */
    private int precedingAnchor(int source) {
        for (int anchor = source - 1; anchor > 0; anchor--) {
            if (!dependsOn(anchor, source)) {
                return anchor;
            }
        }
        return 0;
    }

    private void publishBestOrder() {
        dependencies.clear();
        dependencies.addAll(stagedDependencies);
        joinTypes.clear();
        joinTypes.addAll(bestJoinTypes);
    }

    /**
     * Reads the leading hint into {@link #hintedOrder}, and its groups of more than one input that join on their own
     * into {@link #hintedGroups}: the inputs in the order the hint names them, but an outer, SEMI or ANTI step that the
     * hint has probe the inputs it joins to, as the left operand of its join, right after them and into
     * {@link #hintedMasterBuilds}.
     */
    private void readLeadingHint() {
        final IntList hint = graph.getLeadingHint();
        // where the operands that no join has taken yet start in the order
        final IntList starts = semanticEdges;
        starts.clear();
        for (int i = 0, n = hint.size(); i < n; i++) {
            final int operand = hint.getQuick(i);
            if (operand != JoinGraph.LEADING_JOIN) {
                starts.add(hintedOrder.size());
                hintedOrder.add(operand);
                continue;
            }
            final int right = starts.getLast();
            starts.setPos(starts.size() - 1);
            final int left = starts.getLast();
            if (right - left == 1 && joinTypes.getQuick(hintedOrder.getQuick(left)).isBarrier()) {
                final int step = hintedOrder.getQuick(left);
                hintedOrder.removeIndex(left);
                hintedOrder.add(step);
                hintedMasterBuilds.add(step);
                for (int k = 0, m = hintedGroups.size(); k < m; k++) {
                    if (hintedGroups.getQuick(k) > left) {
                        hintedGroups.setQuick(k, hintedGroups.getQuick(k) - 1);
                    }
                }
            } else if (hintedOrder.size() - right > 1) {
                hintedGroups.add(right);
                hintedGroups.add(hintedOrder.size());
            }
        }
    }

    /**
     * Selects the cheapest order of a bounded search that tries each parentless input as the root of the order and
     * moves keys towards the others. A move reverses one edge of a step that keeps another key, so the search can miss
     * an order that keys every step; when its best order holds a CROSS step, the order that follows the keys from the
     * first input replaces it if it holds fewer, see {@link #orderBySemantics()}.
     */
    private void reorder() {
        linkKeyPartners();
        bestJoinTypes.clear();
        bestOrder.clear();
        roots.clear();
        stagedDependencies.clear();
        for (int i = 0, n = dependencies.size(); i < n; i++) {
            final JoinDependency dependency = dependencies.getQuick(i);
            if (dependency == null || dependency.getParents().size() == 0) {
                roots.add(i);
            }
        }
        final int rootCount = roots.size();
        if ((long) rootCount * rootCount * dependencies.size() > MAX_ORDER_SEARCH_STEPS) {
            orderBySemantics();
            setBestOrder();
            return;
        }
        final IntList constraints = graph.getOrderingConstraints();
        int bestCost = Integer.MAX_VALUE;
        boolean hasCandidate = false;
        isOrderStale = true;
        for (int candidate = 0; candidate < rootCount; candidate++) {
            for (int i = 0; i < rootCount; i++) {
                if (candidate != i) {
                    final int target = roots.getQuick(i);
                    // Scans around the position in the roots list, not around the target source ordinal.
                    for (int from = i - 1; from >= 0; from--) {
                        if (joinTypes.getQuick(from).isBarrier()) {
                            break;
                        }
                        swap(target, from);
                    }
                    for (int from = i + 1, n = dependencies.size(); from < n; from++) {
                        if (joinTypes.getQuick(from).isBarrier()) {
                            break;
                        }
                        swap(target, from);
                    }
                }
            }
            for (int i = 0, n = constraints.size(); i < n; i += 2) {
                addParent(constraints.getQuick(i), constraints.getQuick(i + 1));
            }
            // A candidate that changed nothing orders as the last one did, at a cost that is not lower.
            if (!isOrderStale) {
                continue;
            }
            isOrderStale = false;
            final int cost = topologicalOrder(false);
            if (cost != Integer.MAX_VALUE && (!hasCandidate || cost < bestCost)) {
                bestCost = cost;
                hasCandidate = true;
                setBestOrder();
                bestJoinTypes.clear();
                bestJoinTypes.addAll(joinTypes);
                stagedDependencies.clear();
                for (int source = 0, n = dependencies.size(); source < n; source++) {
                    final JoinDependency dependency = dependencies.getQuick(source);
                    if (dependency == null) {
                        stagedDependencies.add(null);
                    } else {
                        final JoinDependency snapshot = dependencyPool.next().of(dependency.getSlave());
                        snapshot.getKeys().addAll(dependency.getKeys());
                        snapshot.getParents().addAll(dependency.getParents());
                        stagedDependencies.add(snapshot);
                    }
                }
            }
        }
        if (!hasCandidate) {
            orderBySemantics();
            setBestOrder();
            return;
        }
        // Candidate search mutates dependencies. Publish the winning order's keys,
        // not the final candidate's keys under an earlier candidate's order.
        publishBestOrder();
        final int crossCount = countCrossSteps(bestOrder);
        if (crossCount > 0) {
            orderBySemantics();
            if (countCrossSteps(candidateOrder) < crossCount) {
                setBestOrder();
            } else {
                publishBestOrder();
            }
        }
    }

    private void setBestOrder() {
        bestOrder.clear();
        bestOrder.addAll(candidateOrder);
    }

    private void swap(int target, int source) {
        final JoinDependency from = dependencies.getQuick(source);
        if (target == 0 || joinTypes.getQuick(target).isBarrier() || from == null || !from.getParents().contains(target)
                || isConstrainedBefore(target, source)) {
            return;
        }
        stagedIndexes.clear();
        final ObjList<JoinEquality> keys = from.getKeys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final JoinEquality key = keys.getQuick(i);
            if (key.getLeftSource() == target || key.getRightSource() == target) {
                stagedIndexes.add(i);
            }
        }
        if (stagedIndexes.size() > 0 && stagedIndexes.size() < keys.size() && !hasOtherDependencyPath(from, target)) {
            // Reversing a direct edge while another path reaches the same donor
            // would introduce a cycle. Only reverse an independent edge.
            // An earlier donor may already have created this dependency. Reusing
            // the root search's original null would discard its stolen keys.
            JoinDependency targetDependency = dependencies.getQuick(target);
            if (targetDependency == null) {
                targetDependency = dependencyPool.next().of(target);
                dependencies.setQuick(target, targetDependency);
            }
            dependencies.setQuick(source, moveClauses(from, targetDependency));
            if (joinTypes.getQuick(target) == JoinKind.CROSS) {
                joinTypes.setQuick(target, JoinKind.INNER);
            }
            isOrderStale = true;
        }
    }

    /**
     * Kahn's order; returns the order's cost, or {@link Integer#MAX_VALUE} when the dependencies are cyclic. A late
     * input joins only when no other input is ready, so that the keyed steps that need not wait for it drop rows first,
     * an unkeyed CROSS step only when no late input is either, those that a key ties to another input first, and an
     * input that no edge ties to another joins last. With {@code isKeySideFree} the dependencies hold no key between
     * two INNER or CROSS inputs, and such a key readies whichever input of the two the order has not joined yet. When
     * the join takes the hinted order, see {@link #applyLeadingHint}, the hinted inputs join first, and the cost is
     * {@link Integer#MAX_VALUE} when the dependencies order one of them after an input the hint names later or not at
     * all.
     */
    private int topologicalOrder(boolean isKeySideFree) {
        stagedIndexes.clear();
        candidateOrder.clear();
        pendingSources.clear();
        ready.clear();
        markedIndexes.clear();
        final IntList lateInputs = graph.getLateInputs();
        inCounts.setAll(dependencies.size(), 0);
        for (int i = 0, n = dependencies.size(); i < n; i++) {
            final JoinDependency dependency = dependencies.getQuick(i);
            if (dependency != null && dependency.getParents().size() > 0) {
                inCounts.setQuick(i, dependency.getParents().size());
            } else if ((i > 0 || !isFirstInputFixed) && (hintedCount == 0 || hintPositions.getQuick(i) < 0)) {
                if (children.getQuick(i).size() > 0 || isKeySideFree && keyPartners.getQuick(i).size() > 0) {
                    ready.add(i);
                } else {
                    stagedIndexes.add(i);
                }
            }
        }
        int cost = 0;
        if (hintedCount > 0) {
            // a fixed first input is the first hinted one
            for (int i = 0; i < hintedCount; i++) {
                final int source = hintedOrder.getQuick(i);
                if (inCounts.getQuick(source) > 0) {
                    return Integer.MAX_VALUE;
                }
                cost += appendToOrder(source, isKeySideFree);
            }
        } else if (isFirstInputFixed) {
            cost = appendToOrder(0, isKeySideFree);
        }
        // the late inputs held back end at lateEnd, the CROSS steps held back that a key ties to another input end at
        // keyedEnd, and the other CROSS steps follow them
        int heldCount = 0;
        int lateEnd = 0;
        int keyedEnd = 0;
        while (true) {
            final int source;
            if (ready.notEmpty()) {
                source = ready.poll();
                if (lateInputs.contains(source)) {
                    pendingSources.insert(lateEnd++, source);
                    keyedEnd++;
                    continue;
                }
                if (joinTypes.getQuick(source) == JoinKind.CROSS && isParentless(source) && !markedIndexes.contains(source)) {
                    if (keyPartners.getQuick(source).size() > 0) {
                        pendingSources.insert(keyedEnd++, source);
                    } else {
                        pendingSources.add(source);
                    }
                    continue;
                }
            } else if (heldCount < pendingSources.size()) {
                source = pendingSources.getQuick(heldCount++);
                lateEnd = Math.max(lateEnd, heldCount);
                keyedEnd = Math.max(keyedEnd, heldCount);
            } else {
                break;
            }
            if (inCounts.getQuick(source) == 0) {
                cost += appendToOrder(source, isKeySideFree);
            }
        }
        for (int i = 0, n = dependencies.size(); i < n; i++) {
            if (dependencies.getQuick(i) != null && inCounts.getQuick(i) > 0) {
                return Integer.MAX_VALUE;
            }
        }
        candidateOrder.addAll(stagedIndexes);
        return cost;
    }

    private void validateOrder() {
        markedIndexes.clear();
        if (isFirstInputFixed && bestOrder.getQuick(0) != 0) {
            throw new IllegalStateException("the first join input is not ordered first");
        }
        for (int i = 0; i < hintedCount; i++) {
            if (bestOrder.getQuick(i) != hintedOrder.getQuick(i)) {
                throw new IllegalStateException("the join order does not lead with the hinted inputs");
            }
        }
        for (int i = 0, n = bestOrder.size(); i < n; i++) {
            final int source = bestOrder.getQuick(i);
            if (!markedIndexes.add(source)) {
                throw new IllegalStateException("duplicate input in logical join order");
            }
            final JoinDependency dependency = dependencies.getQuick(source);
            if (dependency != null) {
                final ObjList<JoinEquality> keys = dependency.getKeys();
                for (int k = 0, count = keys.size(); k < count; k++) {
                    final JoinEquality key = keys.getQuick(k);
                    final int parent = key.getOtherSource(source);
                    if (key.getLeftSource() != source && key.getRightSource() != source || parent == source || markedIndexes.excludes(parent)) {
                        throw new IllegalStateException("join key parent is not ordered before its slave");
                    }
                }
            }
        }
    }
}
