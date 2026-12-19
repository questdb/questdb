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

package io.questdb.griffin.batch;

import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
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

/** Physical plans and sampling handles for the bound sub-queries of one query level. */
final class SubqueryCatalog implements PlanExpressionVisitor, ExpressionVisitor {
    private final ObjList<Read> reads = new ObjList<>();
    private final LongList displayOrder = new LongList();
    private final BatchPlanGenerator generator;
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

    @Nullable SubqueryPlan describedSubquery(LogicalPlan root, boolean pageFrames) {
        SubqueryPlan first = null;
        if (subqueryPlans != null) {
            for (int i = 0, n = subqueryPlans.size(); i < n; i++) {
                final SubqueryPlan plan = subqueryPlans.getQuick(i);
                if (plan.isPlanOf(root, pageFrames) && plan.getPlan().isReusable()) {
                    if (generator.state.scope().find(plan.getSampledExecution()) == null) {
                        return plan;
                    }
                    if (first == null) {
                        first = plan;
                    }
                }
            }
        }
        // An execution with more drivers than the prepared plan can build further executions of the same child.
        return first;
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

    void prepareDrivers(CursorExpression cursor, int drivers) throws SqlException {
        final Read first = findRead(null, cursor.getSubquery(), false);
        assert first != null;
        final SubqueryPlan plan = register(first);
        for (int driver = 1; driver < drivers; driver++) {
            final Read copy = new Read(first.owner, cursor, false);
            copy.filterOwner = first.filterOwner;
            reads.add(copy);
            if (plan.getPlan().isReusable()) {
                copy.plan = plan.forConsumer();
                subqueryPlans.add(copy.plan);
            } else {
                prepare(copy);
                register(copy);
            }
        }
    }

    /** Prepares children in their SQL scope, before the parent builds functions or adopts any of their scans. */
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

    /** The child factory and its table reads move together into the first execution that consumes it. */
    @Nullable BatchRecordCursorFactory takePrepared(Subquery subquery, boolean pageFrames) {
        for (int i = 0, n = reads.size(); i < n; i++) {
            final Read read = reads.getQuick(i);
            if (read.first != null && read.matches(subquery, pageFrames)) {
                final SubqueryPlan plan = register(read);
                final BatchRecordCursorFactory first = read.first;
                final ExecutionScope scope = generator.state.scope();
                scope.put(plan.getSampledExecution(), first.firstExecution);
                scope.adoptReads(read.tableReads);
                read.first = null;
                read.tableReads = null;
                return first;
            }
        }
        return null;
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
                // Preserve SQL numbering and driver order for copies with the same number.
                displayOrder.add(Numbers.encodeLowHighInts(i, generator.printer.subqueryNumber(subquery)));
            }
        }
        referenced.clear();
        displayOrder.sort();
        for (int i = 0, n = displayOrder.size(); i < n; i++) {
            final long entry = displayOrder.getQuick(i);
            final Read read = reads.getQuick(Numbers.decodeLowInt(entry));
            node.subquery(new ExplainNode("Subquery #" + Numbers.decodeHighInt(entry)).child(read.plan.getPlan().getExplainRoot())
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
            // A FilterPlan over a ScanPlan shares the scan's residual expression: only one of the two
            // evaluates the subquery, so both share one prepared Read rather than preparing and showing two.
            if (currentOwner instanceof FilterPlan filter && filter.getChild() instanceof ScanPlan scan) {
                final Read existing = findRead(scan, cursor.getSubquery(), pageFrames);
                if (existing != null) {
                    existing.filterOwner = currentOwner;
                    return;
                }
            }
            if (findRead(currentOwner, cursor.getSubquery(), pageFrames) == null) {
                reads.add(new Read(currentOwner, cursor, pageFrames));
            }
        } else if (expression instanceof FunctionExpression call) {
            final boolean readsFrames = call.getOverload().getFactory().isCursorArgumentReadAsPageFrames();
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                discover(call.argumentAt(i), readsFrames);
            }
        }
    }

    private @Nullable Read findRead(@Nullable PlanFactSource owner, Subquery subquery, boolean pageFrames) {
        for (int i = 0, n = reads.size(); i < n; i++) {
            final Read read = reads.getQuick(i);
            if ((owner == null || read.owner == owner) && read.matches(subquery, pageFrames)) {
                return read;
            }
        }
        return null;
    }

    private void prepare(Read read) throws SqlException {
        final ExecutionScope scope = generator.state.scope();
        scope.beginDescription();
        try {
            read.first = generator.functionInstantiator.prepareBatchSubquery(read.cursor, generator.state.context(), read.pageFrames);
        } finally {
            read.tableReads = scope.endDescription();
        }
    }

    private SubqueryPlan register(Read read) {
        if (read.plan == null) {
            final BatchRecordCursorFactory factory = read.first;
            final SubqueryPlan plan = factory.lendPlan(read.cursor.getPlan(), read.pageFrames);
            try {
                subqueryPlans.add(plan);
            } catch (Throwable th) {
                Misc.free(plan, th);
                throw th;
            }
            read.plan = plan;
            generator.hasCompiledFilter |= factory.usesCompiledFilter();
            generator.hasExternalDataSource |= factory.usesExternalDataSource();
        }
        return read.plan;
    }

    private void visitReads(PlanFactSource source) {
        if (source instanceof SampleByPlan sample) {
            sample.visitReads(this, SampleByBucketDescriptor.readsTo(sample));
        } else {
            source.visitReads(this);
        }
    }

    private static final class Read implements QuietCloseable {
        final CursorExpression cursor;
        final @Nullable PlanFactSource owner;
        final boolean pageFrames;
        @Nullable PlanFactSource filterOwner;
        BatchRecordCursorFactory first;
        SubqueryPlan plan;
        boolean shown;
        ExecutionScope.Reads tableReads;

        Read(@Nullable PlanFactSource owner, CursorExpression cursor, boolean pageFrames) {
            this.owner = owner;
            this.cursor = cursor;
            this.pageFrames = pageFrames;
        }

        @Override
        public void close() {
            first = Misc.free(first);
        }

        boolean matches(Subquery subquery, boolean pageFrames) {
            return cursor.getSubquery() == subquery && this.pageFrames == pageFrames;
        }

        boolean matchesOwner(@Nullable PlanFactSource owner) {
            return owner == null || this.owner == owner || this.filterOwner == owner;
        }
    }
}
