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

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.JoinDependency;
import io.questdb.griffin.plan.logical.JoinEquality;
import io.questdb.griffin.plan.logical.JoinGraph;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinOrderHints;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanNodePools;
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
 * ({@link #order(JoinPlan, boolean, IntHashSet, boolean)}). Dependencies come from the statement's plan-node pools;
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
     * Per input of a join that takes the hinted order, its position in the order the hint names, -1 for an input the
     * hint does not name, see {@link #applyOrderHint}.
     */
    private final IntList hintPositions = new IntList();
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
     * How many inputs lead the order as the join_order hint names them, 0 when the join ignores the hint or has none.
     */
    private int hintedCount;
    private boolean isFirstInputFixed;
    /**
     * Whether the order search changed the dependencies, their links or the join types since it last ordered them.
     */
    private boolean isOrderStale;
    private OutputSchema liftedOutput;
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
     * between, or only INNER steps for the latter, and hold no key. The order leads with the inputs a join_order hint
     * names, unless the join semantics forbid it, see {@link #applyOrderHint}, which may move the first input where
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
            applyOrderHint(join, isTimestampRequired, readColumnIds);
            join.setLeadingCrossJoinFixed(isFirstInputFixed && isLeadingCrossJoin);
            join.setOrderHinted(hintedCount > 0);
            reorder();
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

    /**
     * Whether join keys on columns of the two types match the values that {@link LogicalPlans#keyEqualityName} equates,
     * and two columns that match a third one match each other.
     */
    private static boolean isKeyMatchTransitive(int typeA, int typeB) {
        return LogicalPlans.isKeyMatchType(typeA, typeB) || ColumnType.isTimestamp(typeA) && ColumnType.isTimestamp(typeB);
    }

    private static int keyColumnType(JoinPlan join, JoinEquality key, int source) {
        final OutputSchema output = join.getInputs().getQuick(source).getSourceOutput();
        return output.getColumnType(output.getColumnIndexById(key.getColumnId(source)));
    }

    /**
     * Leads the order with the inputs the join_order hint names, see {@link JoinGraph#getOrderHint}, which
     * {@link #topologicalOrder} joins first, in the order the hint names them; it orders the other inputs after them as
     * it does without the hint. The join ignores the hint when its first input must stay first and the hint names
     * another one first, see {@link #firstInputReason}, or when the edges of the hinted order, each named input after
     * the one the hint names before it and every other input after the last named one, form a cycle with the edges the
     * join semantics impose, which {@link #orderBySemantics()} orders by: then no order obeys both, and the hint never
     * changes what the join returns. EXPLAIN shows why the join ignores the hint, see {@link JoinOrderHints}. Without
     * such a cycle, {@link #orderBySemantics()} always finds the hinted order. The edges of the hinted order join no
     * dependency, which would order every other input after the last named one as a step with a parent, rather than as
     * a CROSS step that waits until nothing else is ready. A candidate of the order search that moves a key against
     * the hinted order, see {@link #swap}, costs {@link Integer#MAX_VALUE}, and the search keeps another one.
     */
    private void applyOrderHint(JoinPlan join, boolean isTimestampRequired, IntHashSet readColumnIds) {
        final IntList hint = graph.getOrderHint();
        final int hintCount = hint.size();
        if (hintCount == 0) {
            return;
        }
        final boolean isFirstInputMoved = hint.getQuick(0) != 0;
        if (isFirstInputFixed && isFirstInputMoved) {
            final String reason = firstInputReason(join, isTimestampRequired, readColumnIds);
            if (reason != null) {
                context.getJoinOrderHints().ignore(graph, reason);
                return;
            }
        }
        final int count = dependencies.size();
        // the edges orderBySemantics() orders by: the parents of the outer and temporal inputs, which it keeps, the keys
        // of the other inputs on outer and temporal inputs, the lateral dependencies and the ordering constraints; the
        // first input has no parents, as a key or a lateral dependency orders the later of its two inputs after the
        // other
        final IntList edges = semanticEdges;
        edges.clear();
        for (int i = 0; i < count; i++) {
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
        // the edges of the hinted order
        hintPositions.setAll(count, -1);
        for (int i = 0; i < hintCount; i++) {
            hintPositions.setQuick(hint.getQuick(i), i);
            if (i > 0) {
                edges.add(hint.getQuick(i - 1));
                edges.add(hint.getQuick(i));
            }
        }
        final int last = hint.getQuick(hintCount - 1);
        for (int i = 0; i < count; i++) {
            if (hintPositions.getQuick(i) < 0) {
                edges.add(last);
                edges.add(i);
            }
        }
        if (JoinGraph.sortTopologically(edges, count, children, inCounts, ready, candidateOrder) == count) {
            hintedCount = hintCount;
            isFirstInputFixed = isFirstInputFixed && !isFirstInputMoved;
        } else {
            context.getJoinOrderHints().ignore(graph, JoinOrderHints.FORBIDDEN);
        }
        // the sort linked its edges into the child sets
        linkDependencies();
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
            final int master = key.getOtherSource(source);
            if (key.isImplied()) {
                input.addKey(key.getColumnId(master), key.getColumnId(source), key.getName(master), key.getName(source),
                        key.getPosition(source));
                if (key.getReplacedKey() != null) {
                    replacedKeys.add(key.getReplacedKey());
                }
            } else {
                final int position = key.getPosition(source);
                final BoundExpression equality = context.bindEquality(key.getColumnId(master), key.getColumnId(source),
                        join.getOutput(), position);
                input.setOnResidual(input.getOnResidual() == null ? equality
                        : context.getRewriter().combineConjunction(equality, input.getOnResidual(), position));
            }
        }
        context.nullExtendByOnResidual(input);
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

    private boolean dependsOn(int source, int target) {
        pendingSources.clear();
        pendingSources.add(source);
        return isReachedFromPending(target, graph.getOrderingConstraints());
    }

    /**
     * Why the first input of the join must stay first whatever input the join_order hint names first, null when the
     * hint may move it. {@link #of} keeps the first input first in more joins when no hint names another one: a
     * dependent step, LATERAL or of a sub-query predicate, only joins after the inputs it reads, and an input that may
     * yield other rows to a second cursor yields the same ones to the only cursor the join opens over it, see
     * {@link LogicalPlans#isStableAcrossRewinds}.
     */
    private @Nullable String firstInputReason(JoinPlan join, boolean isTimestampRequired, IntHashSet readColumnIds) {
        if (isTimestampRequired && join.getOutput().getTimestampIndex() >= 0 || join.hasExplicitTimestamp()) {
            return JoinOrderHints.TIMESTAMP_READ;
        }
        final ObjList<JoinInput> inputs = join.getInputs();
        boolean isStable = true;
        for (int i = 0, n = inputs.size(); i < n; i++) {
            final JoinInput input = inputs.getQuick(i);
            final JoinKind type = input.getJoinType();
            if (type.isTemporal() || type == JoinKind.UNNEST) {
                return JoinOrderHints.TEMPORAL_STEP;
            }
            isStable = isStable && (LogicalPlans.isStableAcrossRewinds(input.getInput())
                    || LogicalPlans.isResultStable(input.getInput(), context.isParallelGroupByEnabled(), readColumnIds));
        }
        final ObjList<BoundExpression> residuals = graph.getResiduals();
        for (int i = 0, n = residuals.size(); i < n; i++) {
            isStable = isStable && LogicalPlans.isOrderIndependent(residuals.getQuick(i));
        }
        return isStable ? null : JoinOrderHints.VOLATILE_INPUT;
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
                || !isKeyMatchTransitive(stepType, keyColumnType(join, a, aSource))
                || !isKeyMatchTransitive(stepType, keyColumnType(join, b, bSource))) {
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
     * Joins a key-less CROSS or LEFT input that the master side of a RIGHT or FULL step holds after that step instead,
     * as an {@link JoinKind#OUTER_CROSS} or {@link JoinKind#OUTER_LEFT} step, so the outer step joins each master row
     * once instead of once per row the input joins to it, and a LEFT input evaluates its ON clause only for the rows
     * the outer step keeps. Only INNER and CROSS steps may lie between the input and the outer step, and the input must
     * not be the first, see {@link #isLiftable}. A LEFT input stays before a keyed FULL step: that step keeps every
     * master row, so the ON clause would evaluate no less often, and more often for a master row that joins several
     * rows. Per outer step it lifts the latest such input alone, which reads the outer step's record. An OUTER_CROSS
     * step gates its master, see {@code OuterCrossJoinRecordCursorFactory}, so it directly follows the outer step. An
     * OUTER_LEFT step also follows the keyed INNER steps after the outer step that do not read it, as a key-less LEFT
     * input follows the keyed steps of a join without an outer step, see {@link JoinGraph#getLateInputs}: they read
     * their master row by row, so the outer step's record describes the row the LEFT step reads, see
     * {@link #isLeftLiftedPast}. An input the join_order hint leads the order with stays in place.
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
                final boolean isLeft = type == JoinKind.LEFT_OUTER && isLeftLifted && isKeyless(source);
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
     * the join takes the hinted order, see {@link #applyOrderHint}, the hinted inputs join first, and the cost is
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
            final IntList hint = graph.getOrderHint();
            for (int i = 0; i < hintedCount; i++) {
                final int source = hint.getQuick(i);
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
        final IntList hint = graph.getOrderHint();
        for (int i = 0; i < hintedCount; i++) {
            if (bestOrder.getQuick(i) != hint.getQuick(i)) {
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
