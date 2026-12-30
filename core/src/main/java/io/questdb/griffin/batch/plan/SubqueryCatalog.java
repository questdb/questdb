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

package io.questdb.griffin.batch.plan;

import io.questdb.griffin.batch.agg.SampleBySpec;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.PlanExpressionVisitor;
import io.questdb.griffin.plan.logical.PlanFactSource;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.Subquery;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * Physical plans and sampling handles for the bound sub-queries of one query level, a single plan for each of them.
 */
final class SubqueryCatalog implements PlanExpressionVisitor, ExpressionVisitor {
    private final ObjList<Read> reads = new ObjList<>();
    private final LongList displayOrder = new LongList();
    private final BatchPlanGenerator generator;
    // the reads of sub-queries that a planner's extraction of runtime intervals declares, see #claim
    private final FunctionInstantiator.SubqueryReads claims = this::claim;
    private final ObjHashSet<Subquery> referenced = new ObjHashSet<>();
    private @Nullable PlanFactSource currentOwner;
    private boolean discovering;
    private @Nullable ObjList<SubqueryPlan> subqueryPlans;

    SubqueryCatalog(BatchPlanGenerator generator) {
        this.generator = generator;
    }

    @Nullable Throwable clear(@Nullable Throwable failure) {
        failure = Misc.freeObjListBestEffort(failure, reads);
        reads.clear();
        displayOrder.clear();
        referenced.clear();
        subqueryPlans = null;
        currentOwner = null;
        discovering = false;
        return failure;
    }

    /**
     * The plan of {@code subquery}, read as page frames with {@code pageFrames}, that each consumer in the execution the
     * generator builds instantiates. Null where the generator builds the stages of a live view, which have no plan, see
     * {@link #hasPlans}: a plan holds the plan of each sub-query its executions build once the planners described the node
     * that reads it, see {@link #claim}.
     */
    @Nullable SubqueryPlan physicalSubquery(Subquery subquery, boolean pageFrames) {
        for (int i = 0, n = subqueryPlans != null ? subqueryPlans.size() : 0; i < n; i++) {
            if (subqueryPlans.getQuick(i).isPlanOf(subquery.getRoot(), pageFrames)) {
                return subqueryPlans.getQuick(i);
            }
        }
        return null;
    }

    /**
     * Declares that a node the planners construct reads {@code subquery}, as page frames with {@code pageFrames}: the
     * plans the generation prepared for those reads join the plan's sub-queries, which EXPLAIN shows under the node, as
     * it shows the sub-queries a node evaluates, and from which each execution builds the node's, see
     * {@link #physicalSubquery}.
     */
    void claim(Subquery subquery, boolean pageFrames) {
        for (int i = 0, n = reads.size(); i < n; i++) {
            final Read read = reads.getQuick(i);
            if (read.prepared != null && read.matches(subquery, pageFrames)) {
                register(read);
            }
        }
    }

    /**
     * Declares that the scan being described evaluates {@code residual}: a plan of the logical scan alone does not tell
     * which operation does, see {@link #withSubqueries(ExplainNode, PlanFactSource)}.
     */
    void claim(BoundExpression residual) {
        residual.walk(this);
        for (int i = 0, n = referenced.size(); i < n; i++) {
            final Read read = findRead(referenced.get(i), false);
            assert read != null;
            register(read);
        }
        referenced.clear();
    }

    /**
     * As {@link #claim(Subquery, boolean)}, for each sub-query that the node {@code source} reads.
     */
    void claim(LogicalPlan source) {
        if (reads.size() > 0) {
            visitReads(source);
            for (int i = 0, n = reads.size(); i < n; i++) {
                final Read read = reads.getQuick(i);
                if (read.owners.contains(source) && referenced.contains(read.cursor.getSubquery())) {
                    register(read);
                }
            }
            referenced.clear();
        }
    }

    /**
     * The claims of the sub-queries that stand in as a planner extracts runtime intervals, see
     * {@link FunctionInstantiator#beginSubqueryStandIns}.
     */
    FunctionInstantiator.SubqueryReads claims() {
        return claims;
    }

    /**
     * Whether the generator describes a plan, or builds an execution of one, which holds the plans of its sub-queries.
     */
    boolean hasPlans() {
        return subqueryPlans != null;
    }

    boolean isShown() {
        for (int i = 0, n = reads.size(); i < n; i++) {
            final Read read = reads.getQuick(i);
            if (read.plan != null && !read.shown) {
                return false;
            }
        }
        return true;
    }

    void ofPlans(ObjList<SubqueryPlan> plans) {
        subqueryPlans = plans;
    }

    /**
     * Prepares the plan of each sub-query the plan of {@code root} reads, in its SQL scope, before the parent describes
     * any consumer of it: the plan the parent's executions build the sub-query from, see {@link #physicalSubquery}.
     */
    void preparePlan(LogicalPlan root) throws SqlException {
        discovering = true;
        try {
            root.walkBottomUp(node -> {
                currentOwner = node;
                visitReads(node);
                return true;
            });
        } finally {
            currentOwner = null;
            discovering = false;
        }
        for (int i = 0, n = reads.size(); i < n; i++) {
            prepare(reads.getQuick(i));
        }
    }

    @Override
    public TreeWalk visit(BoundExpression expression) {
        if (expression instanceof CursorExpression cursor) {
            referenced.add(cursor.getSubquery());
        }
        return TreeWalk.CONTINUE;
    }

    @Override
    public int visitColumnId(int columnId, int position) {
        return columnId;
    }

    @Override
    public BoundExpression visitExpression(BoundExpression expression) {
        if (discovering) {
            discover(expression, false);
        } else {
            expression.walk(this);
        }
        return expression;
    }

    ExplainNode withJoinSubqueries(ExplainNode node, JoinInput step) {
        if (reads.size() > 0) {
            collect(step.getMatchFilter());
            collect(step.getSlaveFilter());
            collect(step.getKeyCheck());
            collect(step.getNullKeyCheck());
            collect(step.getSlaveNullKeyCheck());
            attachReferenced(node, true, null);
        }
        return node;
    }

    ExplainNode withSubqueries(ExplainNode node, BoundExpression predicate) {
        if (reads.size() > 0) {
            predicate.walk(this);
            attachReferenced(node, true, null);
        }
        return node;
    }

    ExplainNode withSubqueries(ExplainNode node, PlanFactSource source) {
        if (reads.size() > 0) {
            visitReads(source);
            // A logical scan also names predicates evaluated above it, e.g. by a filter or LATEST BY.
            attachReferenced(node, !(source instanceof ScanPlan), source instanceof LogicalPlan ? source : null);
        }
        return node;
    }

    private void attachReferenced(ExplainNode node, boolean claimPrepared, @Nullable PlanFactSource owner) {
        if (referenced.size() == 0) {
            return;
        }
        for (int i = 0, n = reads.size(); i < n; i++) {
            final Read read = reads.getQuick(i);
            final Subquery subquery = read.cursor.getSubquery();
            if (!read.shown && read.matchesOwner(owner) && (read.plan != null || claimPrepared) && referenced.contains(subquery)) {
                register(read);
                // the numbers of SQL order the sub-queries, and the order of their reads those with the same number
                displayOrder.add(Numbers.encodeLowHighInts(i, generator.printer.subqueryNumber(subquery)));
            }
        }
        referenced.clear();
        displayOrder.sort();
        for (int i = 0, n = displayOrder.size(); i < n; i++) {
            final long entry = displayOrder.getQuick(i);
            final Read read = reads.getQuick(Numbers.decodeLowInt(entry));
            node.subquery(new ExplainNode("Subquery #" + Numbers.decodeHighInt(entry)).keepRows().child(read.plan.getPlan().getExplainRoot())
                    .sampledBy(read.plan.getSampledExecution()));
            read.shown = true;
        }
        displayOrder.clear();
    }

    private void collect(@Nullable BoundExpression expression) {
        if (expression != null) {
            expression.walk(this);
        }
    }

    private void discover(BoundExpression expression, boolean pageFrames) {
        if (expression instanceof CursorExpression cursor) {
            // the nodes that read a sub-query share its plan, and the first of them that is described shows it
            Read read = findRead(cursor.getSubquery(), pageFrames);
            if (read == null) {
                read = new Read(cursor, pageFrames);
                reads.add(read);
            }
            if (!read.owners.contains(currentOwner)) {
                read.owners.add(currentOwner);
            }
        } else if (expression instanceof FunctionExpression call) {
            final boolean readsFrames = call.getOverload().getFactory().isCursorArgumentReadAsPageFrames();
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                discover(call.argumentAt(i), readsFrames);
            }
        }
    }

    private @Nullable Read findRead(Subquery subquery, boolean pageFrames) {
        for (int i = 0, n = reads.size(); i < n; i++) {
            final Read read = reads.getQuick(i);
            if (read.matches(subquery, pageFrames)) {
                return read;
            }
        }
        return null;
    }

    private void prepare(Read read) throws SqlException {
        read.prepared = generator.functionInstantiator.prepareBatchSubquery(read.cursor, generator.state.context(), read.pageFrames);
    }

    /**
     * Adds the plan prepared for {@code read} to the plan's sub-queries, which then own it, as the planners describe the
     * node that reads it.
     */
    private void register(Read read) {
        if (read.plan == null) {
            final SubqueryPlan plan = read.prepared;
            assert plan != null : "a read of a sub-query registered with no plan";
            subqueryPlans.add(plan);
            read.prepared = null;
            read.plan = plan;
            generator.state.hasExternalDataSource |= plan.hasExternalDataSource();
        }
    }

    private void visitReads(PlanFactSource source) {
        switch (source) {
            case SampleByPlan sample -> sample.visitReads(this, SampleBySpec.readsTo(sample));
            case FunctionSourcePlan function -> {
                // the sources keep the calls, whose arguments read no column of the plan
                final FunctionExpression call = generator.functionSources.getCall(function);
                if (call != null) {
                    visitExpression(call);
                }
            }
            default -> source.visitReads(this);
        }
    }

    private static final class Read implements QuietCloseable {
        final CursorExpression cursor;
        // the nodes that read the sub-query
        final ObjList<PlanFactSource> owners = new ObjList<>(1);
        final boolean pageFrames;
        // the plan prepared for the read, which the read owns until it joins the plan's sub-queries as plan
        @Nullable SubqueryPlan prepared;
        SubqueryPlan plan;
        boolean shown;

        Read(CursorExpression cursor, boolean pageFrames) {
            this.cursor = cursor;
            this.pageFrames = pageFrames;
        }

        @Override
        public void close() {
            prepared = Misc.free(prepared);
        }

        boolean matches(Subquery subquery, boolean pageFrames) {
            return cursor.getSubquery() == subquery && this.pageFrames == pageFrames;
        }

        boolean matchesOwner(@Nullable PlanFactSource owner) {
            return owner == null || owners.contains(owner);
        }
    }
}
