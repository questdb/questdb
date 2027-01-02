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

package io.questdb.griffin.plan.logical;

import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.IntSortedList;
import io.questdb.std.LongList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectFactory;
import org.jetbrains.annotations.TestOnly;

/**
 * What binding knows about a join of more than two inputs and leaves for the optimiser to order: per input, the inputs
 * it waits for and the equalities that key it ({@link JoinDependency}, null for none), among them those a later INNER
 * input implies for an outer input, see {@link JoinEquality#isImplied}; the ordering constraints and
 * lateral dependencies the join semantics impose, as parent and child input pairs; the inputs held until nothing
 * else is ready; whether the first input leads the order; and the bound filter conjuncts the order places, each with the inputs whose ON clause
 * states it, -1 for WHERE, and the constant conjuncts, each with the inner input whose ON clause states it, see
 * {@link #addConstantFilter}; the order and the shape a leading hint gives the join, see {@link #getLeadingHint}; and
 * the inputs a place_group_by hint names, see {@link #getPlacedGroupBy}.
 */
public final class JoinGraph implements Mutable {
    public static final ObjectFactory<JoinGraph> FACTORY = JoinGraph::new;
    /**
     * In {@link #getLeadingHint}, joins the two operands before it.
     */
    public static final int LEADING_JOIN = -1;
    /**
     * The most values each int list of a cleared graph keeps room for. A join of hundreds of inputs states its edges in
     * far fewer. The cap is fixed rather than following recent use, as {@link OutputSchema#MAX_RETAINED_CAPACITY} is: a
     * pooled graph can sit unused for any number of statements.
     */
    public static final int MAX_RETAINED_CAPACITY = 4096;
    private final IntList constantFilterOrigins = new IntList();
    private final ObjList<BoundExpression> constantFilters = new ObjList<>();
    private final ObjList<JoinDependency> dependencies = new ObjList<>();
    private final IntList lateInputs = new IntList();
    private final IntList lateralDependencies = new IntList();
    private final IntList leadingHint = new IntList();
    private final IntList orderingConstraints = new IntList();
    private final IntList placedGroupBy = new IntList();
    private final IntList residualOwnerEnds = new IntList();
    private final IntList residualOwners = new IntList();
    private final ObjList<BoundExpression> residuals = new ObjList<>();

    /**
     * Appends, as parent and child pairs, the edges the join semantics impose on the outer or temporal step at
     * {@code step}, of join type {@code type}, whatever its keys: the first input before a temporal or UNNEST step,
     * and before an UNNEST each input it reads.
     */
    public static void addSemanticEdges(ObjList<JoinInput> inputs, int step, JoinKind type, IntList edges) {
        if (type.isTemporal() || type == JoinKind.UNNEST) {
            edges.add(0);
            edges.add(step);
        }
        if (type == JoinKind.UNNEST) {
            final ObjList<BoundExpression> expressions = inputs.getQuick(step).getUnnest().getExpressions();
            for (int i = 0, n = expressions.size(); i < n; i++) {
                addUnnestEdges(inputs, expressions.getQuick(i), step, edges);
            }
        }
    }

    /**
     * True when a path of two or more links orders {@code child} after {@code parent} in the bit sets
     * {@link #setReachableInputs} set in {@code reachable} for {@code count} inputs.
     */
    public static boolean isIndirectlyReachable(LongList reachable, int count, int parent, int child) {
        return (reachable.getQuick(parent * reachabilityWords(count) + (child >>> 6)) & 1L << child) != 0;
    }

    /**
     * True when a path orders {@code child} after {@code parent} in the bit sets {@link #setReachableInputs} set in
     * {@code reachable} for {@code count} inputs.
     */
    public static boolean isReachable(LongList reachable, int count, int parent, int child) {
        return (reachable.getQuick((count + parent) * reachabilityWords(count) + (child >>> 6)) & 1L << child) != 0;
    }

    /**
     * Sets in {@code reachable}, for each of the {@code count} inputs, the inputs that a path of two or more links of
     * the {@code children} sets orders after it, see {@link #isIndirectlyReachable}, and every input a path orders after
     * it, see {@link #isReachable}. {@code order} is the order {@link #sortTopologically} appended over the same child
     * sets; an input it misses reaches no input.
     */
    public static void setReachableInputs(IntList order, ObjList<IntHashSet> children, int count, LongList reachable) {
        final int words = reachabilityWords(count);
        final int descendantsBase = count * words;
        reachable.setAll(2 * descendantsBase, 0);
        for (int i = order.size() - 1; i >= 0; i--) {
            final int source = order.getQuick(i);
            final IntHashSet sourceChildren = children.getQuick(source);
            final int indirect = source * words;
            final int descendants = descendantsBase + indirect;
            for (int k = 0, n = sourceChildren.size(); k < n; k++) {
                final int child = sourceChildren.get(k);
                // A child that another child orders after it adds no input that child did not.
                if ((reachable.getQuick(indirect + (child >>> 6)) & 1L << child) == 0) {
                    final int childDescendants = descendantsBase + child * words;
                    for (int w = 0; w < words; w++) {
                        reachable.setQuick(indirect + w, reachable.getQuick(indirect + w) | reachable.getQuick(childDescendants + w));
                    }
                }
            }
            for (int w = 0; w < words; w++) {
                reachable.setQuick(descendants + w, reachable.getQuick(indirect + w));
            }
            for (int k = 0, n = sourceChildren.size(); k < n; k++) {
                final int child = sourceChildren.get(k);
                final int word = descendants + (child >>> 6);
                reachable.setQuick(word, reachable.getQuick(word) | 1L << child);
            }
        }
    }

    /**
     * Links the parent and child pairs of {@code edges} into the child sets of the {@code count} inputs, which it clears
     * first, and appends the inputs to {@code order}, which may be {@code edges}, each after its parents and the lowest
     * ready one first; returns how many it appended, fewer than the inputs when the edges form a cycle.
     * {@code inCounts} and {@code ready} are temporaries of the call.
     */
    public static int sortTopologically(
            IntList edges,
            int count,
            ObjList<IntHashSet> children,
            IntList inCounts,
            IntSortedList ready,
            IntList order
    ) {
        for (int i = 0, n = children.size(); i < n; i++) {
            children.getQuick(i).clear();
        }
        inCounts.setAll(count, 0);
        for (int i = 0, n = edges.size(); i < n; i += 2) {
            if (children.getQuick(edges.getQuick(i)).add(edges.getQuick(i + 1))) {
                inCounts.increment(edges.getQuick(i + 1));
            }
        }
        order.clear();
        ready.clear();
        for (int i = 0; i < count; i++) {
            if (inCounts.getQuick(i) == 0) {
                ready.add(i);
            }
        }
        while (ready.notEmpty()) {
            final int source = ready.poll();
            order.add(source);
            final IntHashSet sourceChildren = children.getQuick(source);
            for (int i = 0, n = sourceChildren.size(); i < n; i++) {
                final int child = sourceChildren.get(i);
                final int inCount = inCounts.getQuick(child) - 1;
                inCounts.setQuick(child, inCount);
                if (inCount == 0) {
                    ready.add(child);
                }
            }
        }
        return order.size();
    }

    /**
     * Removes {@code child} from the inputs a path orders after {@code parent} in the bit sets
     * {@link #setReachableInputs} set in {@code reachable} for {@code count} inputs.
     */
    public static void unsetReachable(LongList reachable, int count, int parent, int child) {
        final int word = (count + parent) * reachabilityWords(count) + (child >>> 6);
        reachable.setQuick(word, reachable.getQuick(word) & ~(1L << child));
    }

    /**
     * Adds a constant conjunct, which reads no input: the constant terms the ON clause of the INNER or CROSS input
     * {@code origin} states, or, for -1, the constant WHERE terms, or the constant terms of every clause of a join
     * without an outer or temporal input, which bind as one conjunction; or a conjunct that binds to a constant, see
     * {@link io.questdb.griffin.plan.logical.LogicalPlans#constantTruth}, stated by {@code origin} as a residual is.
     */
    public void addConstantFilter(BoundExpression constantFilter, int origin) {
        constantFilters.add(constantFilter);
        constantFilterOrigins.add(origin);
    }

    /**
     * Adds a conjunct that does not bind to a constant, stated by the ON clause of input {@code origin}, -1 for WHERE.
     */
    public void addResidual(BoundExpression residual, int origin) {
        residuals.add(residual);
        residualOwners.add(origin);
        residualOwnerEnds.add(residualOwners.size());
    }

    /**
     * Adds a conjunct that does not bind to a constant, stated by the ON clauses of the inputs {@code owners}, -1 for
     * WHERE.
     */
    public void addResidual(BoundExpression residual, IntList owners) {
        residuals.add(residual);
        residualOwners.addAll(owners);
        residualOwnerEnds.add(residualOwners.size());
    }

    @Override
    public void clear() {
        constantFilterOrigins.clearAndTrim(MAX_RETAINED_CAPACITY);
        constantFilters.clear();
        dependencies.clear();
        lateInputs.clearAndTrim(MAX_RETAINED_CAPACITY);
        lateralDependencies.clearAndTrim(MAX_RETAINED_CAPACITY);
        leadingHint.clearAndTrim(MAX_RETAINED_CAPACITY);
        orderingConstraints.clearAndTrim(MAX_RETAINED_CAPACITY);
        placedGroupBy.clearAndTrim(MAX_RETAINED_CAPACITY);
        residualOwnerEnds.clearAndTrim(MAX_RETAINED_CAPACITY);
        residualOwners.clearAndTrim(MAX_RETAINED_CAPACITY);
        residuals.clear();
    }

    /**
     * Returns the largest capacity, in values, of the graph's int lists.
     */
    @TestOnly
    public int getCapacity() {
        int capacity = Math.max(constantFilterOrigins.capacity(), lateInputs.capacity());
        capacity = Math.max(capacity, Math.max(lateralDependencies.capacity(), orderingConstraints.capacity()));
        capacity = Math.max(capacity, Math.max(leadingHint.capacity(), placedGroupBy.capacity()));
        return Math.max(capacity, Math.max(residualOwnerEnds.capacity(), residualOwners.capacity()));
    }

    public int getConstantFilterOrigin(int constantFilter) {
        return constantFilterOrigins.getQuick(constantFilter);
    }

    public ObjList<BoundExpression> getConstantFilters() {
        return constantFilters;
    }

    public ObjList<JoinDependency> getDependencies() {
        return dependencies;
    }

    public IntList getLateInputs() {
        return lateInputs;
    }

    public IntList getLateralDependencies() {
        return lateralDependencies;
    }

    /**
     * The order and the shape that the leading hint of the query gives the join, see
     * {@link io.questdb.griffin.SqlHints#LEADING_HINT}, as a postfix expression over the inputs it names:
     * {@link #LEADING_JOIN} joins the two operands before it, the first of which probes the second. The list is empty
     * when the query has no such hint or the hint does not apply to this join: a name spells no input of the join, or
     * two names spell the same input. Binding resolves the names and makes no ordering decision: the optimiser follows
     * the hint unless the join semantics forbid that order, and then it ignores the hint.
     */
    public IntList getLeadingHint() {
        return leadingHint;
    }

    public IntList getOrderingConstraints() {
        return orderingConstraints;
    }

    /**
     * The inputs that the place_group_by hint of the query names, see
     * {@link io.questdb.griffin.SqlHints#PLACE_GROUP_BY_HINT}; empty without one, or when it names no inputs of this join.
     */
    public IntList getPlacedGroupBy() {
        return placedGroupBy;
    }

    public int getResidualOwner(int residual, int index) {
        return residualOwners.getQuick(residualOwnersLo(residual) + index);
    }

    public int getResidualOwnerCount(int residual) {
        return residualOwnerEnds.getQuick(residual) - residualOwnersLo(residual);
    }

    public ObjList<BoundExpression> getResiduals() {
        return residuals;
    }

    /**
     * Whether a path of ordering constraints orders {@code child} after {@code parent}. {@code pending} and
     * {@code visited} are temporaries of the call.
     */
    public boolean isConstrainedBefore(int parent, int child, IntList pending, IntList visited) {
        visited.setAll(dependencies.size(), 0);
        pending.clear();
        pending.add(parent);
        while (pending.size() > 0) {
            final int source = pending.getLast();
            pending.setPos(pending.size() - 1);
            for (int i = 0, n = orderingConstraints.size(); i < n; i += 2) {
                if (orderingConstraints.getQuick(i) == source) {
                    final int next = orderingConstraints.getQuick(i + 1);
                    if (next == child) {
                        return true;
                    }
                    if (visited.getQuick(next) == 0) {
                        visited.setQuick(next, 1);
                        pending.add(next);
                    }
                }
            }
        }
        return false;
    }

    /**
     * Removes the residual conjuncts that the caller replaced with null, and their owners.
     */
    public void removeNullResiduals() {
        int kept = 0;
        int keptOwners = 0;
        int owner = 0;
        for (int i = 0, n = residuals.size(); i < n; i++) {
            final BoundExpression residual = residuals.getQuick(i);
            final int ownersHi = residualOwnerEnds.getQuick(i);
            if (residual != null) {
                while (owner < ownersHi) {
                    residualOwners.setQuick(keptOwners++, residualOwners.getQuick(owner++));
                }
                residualOwnerEnds.setQuick(kept, keptOwners);
                residuals.setQuick(kept++, residual);
            }
            owner = ownersHi;
        }
        residualOwners.setPos(keptOwners);
        residualOwnerEnds.setPos(kept);
        residuals.setPos(kept);
    }

    private static void addUnnestEdges(ObjList<JoinInput> inputs, BoundExpression expression, int step, IntList edges) {
        if (expression instanceof ColumnExpression column) {
            for (int i = 0; i < step; i++) {
                if (inputs.getQuick(i).getSourceOutput().getColumnIndexById(column.getColumnId()) >= 0) {
                    edges.add(i);
                    edges.add(step);
                    return;
                }
            }
            throw new IllegalStateException("UNNEST argument is outside its preceding join inputs");
        }
        if (expression instanceof FunctionExpression function) {
            for (int i = 0, n = function.getArgumentCount(); i < n; i++) {
                addUnnestEdges(inputs, function.argumentAt(i), step, edges);
            }
        }
    }

    private static int reachabilityWords(int count) {
        return (count + 63) >>> 6;
    }

    private int residualOwnersLo(int residual) {
        return residual == 0 ? 0 : residualOwnerEnds.getQuick(residual - 1);
    }

    void visitReads(PlanExpressionVisitor visitor) {
        PlanReads.expressions(residuals, visitor);
        PlanReads.expressions(constantFilters, visitor);
        for (int i = 0, n = dependencies.size(); i < n; i++) {
            final JoinDependency dependency = dependencies.getQuick(i);
            if (dependency != null) {
                dependency.visitReads(visitor);
            }
        }
    }
}
