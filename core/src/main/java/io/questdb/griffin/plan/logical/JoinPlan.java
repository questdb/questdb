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

import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectFactory;

/**
 * Sources retain occurrence order; the optimiser selects the execution order of a join that carries a
 * {@link JoinGraph} and places the graph's filter conjuncts.
 */
public final class JoinPlan extends LogicalPlan {
    public static final ObjectFactory<JoinPlan> FACTORY = JoinPlan::new;
    private final IntList filterConjunctOrigins = new IntList();
    private final ObjList<BoundExpression> filterConjuncts = new ObjList<>();
    private final ObjList<JoinInput> inputs = new ObjList<>();
    private final ObjList<JoinInput> orderedInputs = new ObjList<>();
    private JoinGraph graph;
    private boolean hasExplicitTimestamp;
    // the join crosses a source with the domain of the outer values a correlated filter of the source reads
    private boolean isDomainCrossed;
    private boolean isLeadingCrossJoinFixed;
    private boolean isOrderHinted;
    // how many of the first occurrences inputOccurrenceAt() has seen to read a plan, which addresses them directly
    private int planOccurrenceCount;

    /**
     * Records the conjunct, stated by the ON clause of the input at {@code origin} or, for -1, by WHERE, see
     * {@link #getFilterConjuncts}, unless it reads an outer column.
     */
    public void addFilterConjunct(BoundExpression conjunct, int origin) {
        checkRewritable("JoinPlan.addFilterConjunct");
        if (!LogicalPlans.hasOuterColumn(conjunct)) {
            filterConjuncts.add(conjunct);
            filterConjunctOrigins.add(origin);
        }
    }

    /**
     * Appends an input, last in occurrence and execution order alike.
     */
    public void addInput(JoinInput input) {
        checkRewritable("JoinPlan.addInput");
        inputs.add(input);
        orderedInputs.add(input);
    }

    /**
     * Appends, hidden and under the input's binding alias, every column of an input's source the output lacks.
     */
    public void addMissingInputColumns() {
        final OutputSchema output = getOutput();
        for (int i = 0, n = inputs.size(); i < n; i++) {
            final JoinInput input = inputs.getQuick(i);
            final OutputSchema source = input.getSourceOutput();
            for (int c = 0, m = source.getColumnCount(); c < m; c++) {
                if (output.getColumnIndexById(source.getColumnId(c)) < 0) {
                    output.add(source.getColumnId(c), source.getColumnName(c), source.getColumnType(c), source.getMetadata(c), false,
                            input.getBindingAlias());
                    output.setSymbolTableStatic(output.getColumnCount() - 1, source.isSymbolTableStatic(c));
                }
            }
        }
    }

    @Override
    public void clear() {
        super.clear();
        filterConjunctOrigins.clear();
        filterConjuncts.clear();
        inputs.clear();
        orderedInputs.clear();
        graph = null;
        hasExplicitTimestamp = false;
        isDomainCrossed = false;
        isLeadingCrossJoinFixed = false;
        isOrderHinted = false;
        planOccurrenceCount = 0;
    }

    /**
     * Drops the filter conjuncts binding added, see {@link #addFilterConjunct}, so that it binds the join's conditions
     * again.
     */
    public void clearFilterConjuncts() {
        checkRewritable("JoinPlan.clearFilterConjuncts");
        filterConjunctOrigins.clear();
        filterConjuncts.clear();
    }

    /**
     * The input whose ON clause states each filter conjunct, or -1 for WHERE.
     */
    public IntList getFilterConjunctOrigins() {
        return filterConjunctOrigins;
    }

    /**
     * The WHERE and ON conjuncts bound into this join's ON residuals and filters that read no outer column, in binding
     * order.
     */
    public ObjList<BoundExpression> getFilterConjuncts() {
        return filterConjuncts;
    }

    /**
     * The graph binding left for the optimiser to order the join by, or null once the join is ordered.
     */
    public JoinGraph getGraph() {
        return graph;
    }

    public ObjList<JoinInput> getInputs() {
        return inputs;
    }

    public ObjList<JoinInput> getOrderedInputs() {
        return orderedInputs;
    }

    /**
     * True when an input reads columns of the inputs before it, see {@link JoinInput#isDependent}.
     */
    public boolean hasDependentStep() {
        for (int i = 0, n = inputs.size(); i < n; i++) {
            if (inputs.getQuick(i).isDependent()) {
                return true;
            }
        }
        return false;
    }

    public boolean hasExplicitTimestamp() {
        return hasExplicitTimestamp;
    }

    @Override
    public LogicalPlan inputAt(int index) {
        return inputOccurrenceAt(index).getInput();
    }

    @Override
    public int inputCount() {
        int count = 0;
        for (int i = 0, n = inputs.size(); i < n; i++) {
            if (inputs.getQuick(i).getInput() != null) {
                count++;
            }
        }
        return count;
    }

    /**
     * True when the join crosses its first input with the domain of the outer values that a correlated filter of the
     * input reads, its second input.
     */
    public boolean isDomainCrossed() {
        return isDomainCrossed;
    }

    public boolean isLeadingCrossJoinFixed() {
        return isLeadingCrossJoinFixed;
    }

    /**
     * True when the join follows a join_order hint, see {@link JoinGraph#getOrderHint}. The optimiser then also joins its
     * SEMI and ANTI steps right after the inputs they read, or into the only input they read, unless a filtered input
     * comes before.
     */
    public boolean isOrderHinted() {
        return isOrderHinted;
    }

    /**
     * Moves the step at {@code orderedIndex}, a SEMI or ANTI step, to the end of {@code target}, a join of the only
     * input whose columns the step reads.
     */
    public void moveStep(int orderedIndex, JoinPlan target) {
        checkRewritable("JoinPlan.moveStep");
        assert filterConjuncts.size() == 0 : "step moved before filter pushdown";
        final JoinInput step = orderedInputs.getQuick(orderedIndex);
        orderedInputs.remove(orderedIndex);
        inputs.remove(inputs.indexOf(step));
        planOccurrenceCount = 0;
        target.addInput(step);
        target.addMissingInputColumns();
    }

    /**
     * Replaces the steps from {@code start} to {@code end} of the execution order, {@code end} after {@code start},
     * with {@code step}, which takes occurrence {@code occurrence} among the inputs this join keeps. {@code nested}
     * holds the inputs of those steps in occurrence order and takes over the filter conjuncts their ON clauses state.
     */
    public void nestSteps(int start, int end, JoinPlan nested, JoinInput step, int occurrence) {
        checkRewritable("JoinPlan.nestSteps");
        final ObjList<JoinInput> nestedInputs = nested.inputs;
        int keptCount = 0;
        for (int i = 0, n = filterConjuncts.size(); i < n; i++) {
            final BoundExpression conjunct = filterConjuncts.getQuick(i);
            final int origin = filterConjunctOrigins.getQuick(i);
            final int nestedOrigin = origin < 0 ? -1 : nestedInputs.indexOf(inputs.getQuick(origin));
            if (nestedOrigin > -1) {
                nested.filterConjuncts.add(conjunct);
                nested.filterConjunctOrigins.add(nestedOrigin);
            } else {
                filterConjuncts.setQuick(keptCount, conjunct);
                filterConjunctOrigins.setQuick(keptCount++, origin < 0 ? -1 : keptOccurrence(origin, nestedInputs, occurrence));
            }
        }
        filterConjuncts.setPos(keptCount);
        filterConjunctOrigins.setPos(keptCount);
        for (int i = inputs.size() - 1; i > -1; i--) {
            if (nestedInputs.indexOf(inputs.getQuick(i)) > -1) {
                inputs.remove(i);
            }
        }
        inputs.insert(occurrence, 1, step);
        planOccurrenceCount = 0;
        orderedInputs.setQuick(start, step);
        orderedInputs.remove(start + 1, end);
    }

    public JoinPlan of(int position) {
        setPosition(position);
        return this;
    }

    @Override
    public void replaceInput(int index, LogicalPlan input) {
        checkRewritable("JoinPlan.replaceInput");
        inputOccurrenceAt(index).setInput(input);
    }

    public void setDomainCrossed(boolean isDomainCrossed) {
        this.isDomainCrossed = isDomainCrossed;
    }

    public void setExplicitTimestamp(boolean hasExplicitTimestamp) {
        this.hasExplicitTimestamp = hasExplicitTimestamp;
    }

    public void setGraph(JoinGraph graph) {
        checkRewritable("JoinPlan.setGraph");
        this.graph = graph;
    }

    public void setLeadingCrossJoinFixed(boolean isLeadingCrossJoinFixed) {
        this.isLeadingCrossJoinFixed = isLeadingCrossJoinFixed;
    }

    public void setOrderHinted(boolean isOrderHinted) {
        this.isOrderHinted = isOrderHinted;
    }

    @Override
    public void visitFacts(PlanFactRecorder visitor) {
        super.visitFacts(visitor);
        visitor.facts("filterConjunctOrigins", filterConjunctOrigins);
        for (int i = 0, n = inputs.size(); i < n; i++) {
            inputs.getQuick(i).visitFacts(visitor);
        }
        visitor.fact("orderedInputs", orderedInputs.size());
        for (int i = 0, n = orderedInputs.size(); i < n; i++) {
            visitor.reference("orderedInputs", orderedInputs.getQuick(i));
        }
        visitor.reference("graph", graph);
        visitor.fact("hasExplicitTimestamp", hasExplicitTimestamp);
        visitor.fact("isDomainCrossed", isDomainCrossed);
        visitor.fact("isLeadingCrossJoinFixed", isLeadingCrossJoinFixed);
        visitor.fact("isOrderHinted", isOrderHinted);
    }

    /**
     * A column an UNNEST step defines reads the expressions the step unnests; a column of an input passes on.
     */
    @Override
    public void visitOutputReads(int outputIndex, PlanExpressionVisitor visitor) {
        final int columnId = getOutput().getColumnId(outputIndex);
        for (int i = 0, n = inputs.size(); i < n; i++) {
            final UnnestSpec unnest = inputs.getQuick(i).getUnnest();
            if (unnest != null && unnest.getOutput().getColumnIndexById(columnId) >= 0) {
                unnest.visitReads(visitor);
                return;
            }
        }
        visitPassedRead(outputIndex, visitor);
    }

    @Override
    public void visitReads(PlanExpressionVisitor visitor) {
        PlanReads.expressions(filterConjuncts, visitor);
        for (int i = 0, n = inputs.size(); i < n; i++) {
            inputs.getQuick(i).visitReads(visitor);
        }
        if (graph != null) {
            graph.visitReads(visitor);
        }
    }

    /**
     * The occurrence whose plan is input {@code index} of this plan: an UNNEST occurrence reads no plan, so it is none
     * of the inputs.
     */
    private JoinInput inputOccurrenceAt(int index) {
        final int n = inputs.size();
        while (planOccurrenceCount <= index && planOccurrenceCount < n && inputs.getQuick(planOccurrenceCount).getInput() != null) {
            planOccurrenceCount++;
        }
        if (index > -1 && index < planOccurrenceCount) {
            return inputs.getQuick(index);
        }
        int remaining = index - planOccurrenceCount;
        for (int i = planOccurrenceCount; i < n && remaining > -1; i++) {
            final JoinInput occurrence = inputs.getQuick(i);
            if (occurrence.getInput() != null && remaining-- == 0) {
                return occurrence;
            }
        }
        throw new IndexOutOfBoundsException();
    }

    /**
     * The occurrence that input {@code index} takes once the inputs {@code nestedInputs} holds leave this join and
     * the step that nests them takes occurrence {@code occurrence}.
     */
    private int keptOccurrence(int index, ObjList<JoinInput> nestedInputs, int occurrence) {
        int keptBefore = 0;
        for (int i = 0; i < index; i++) {
            if (nestedInputs.indexOf(inputs.getQuick(i)) < 0) {
                keptBefore++;
            }
        }
        return keptBefore < occurrence ? keptBefore : keptBefore + 1;
    }
}
