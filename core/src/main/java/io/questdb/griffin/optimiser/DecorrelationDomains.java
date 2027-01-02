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
import io.questdb.griffin.plan.logical.BoundExpressionRewriter.ConjunctTest;
import io.questdb.griffin.plan.logical.DomainReadPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SourceReadPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.UnnestSpec;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjIntHashMap;
import io.questdb.std.ObjList;

/**
 * Builds decorrelation domains: the distinct values of outer columns, read from the master input that defines them,
 * see {@link SourceReadPlan}, or from a copy of the master prefix when several inputs or a decorrelated step define
 * them. A step builds each domain once; its further
 * consumers read it, see {@link DomainReadPlan}, until the step retires it, see {@link #retireProducers}. Crosses them
 * into the inputs of block sources and joins them to set-operation branches, see {@link #joinMissing}. Records the steps
 * decorrelation rewrote, whose columns a domain then reads from the master prefix.
 */
final class DecorrelationDomains implements Mutable {
    private static final int MAX_RETAINED_PRODUCERS = 64;
    private final OptimiserContext context;
    private final DecorrelationContext ctx;
    private final ObjList<JoinInput> decorrelatedSteps;
    private final IntList domainOuterIds = new IntList();
    private final OuterColumnMapping mapping;
    private final IntList operationOuterIds = new IntList();
    private final PlanNodePools planNodes;
    private final ObjList<Producer> producers = new ObjList<>();
    private final ObjList<JoinInput> readInputs = new ObjList<>();
    // the slave column of each key of a step on a column of a crossed domain to that column, see keyCrossedDomain()
    private final IntIntHashMap slaveDomainColumns = new IntIntHashMap();
    private final ObjIntHashMap<LogicalPlan> stabilityMemo = new ObjIntHashMap<>(16, 0.5, -1);
    private final PlanVisitor nestedLaterals = plan -> plan instanceof JoinPlan join && holdsDecorrelatedStep(join) ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private JoinInput domainStep;
    private int operationOuterBase;
    private int producerCount;
    private final ConjunctTest nonDomainConjuncts = this::keepsNonDomainConjunct;

    /**
     * {@code decorrelatedSteps} is the optimiser's temporary step list, which the owner empties before decorrelation starts.
     */
    DecorrelationDomains(
            DecorrelationContext ctx,
            OuterColumnMapping mapping,
            OptimiserContext context,
            PlanNodePools planNodes,
            ObjList<JoinInput> decorrelatedSteps
    ) {
        this.ctx = ctx;
        this.mapping = mapping;
        this.context = context;
        this.planNodes = planNodes;
        this.decorrelatedSteps = decorrelatedSteps;
    }

    @Override
    public void clear() {
        domainOuterIds.clear();
        operationOuterIds.clear();
        readInputs.clear();
        operationOuterBase = 0;
        domainStep = null;
        slaveDomainColumns.clear();
        stabilityMemo.clear();
        beginStep();
    }

    /**
     * True when a step of the prefix matches rows by designated timestamp: it reads the timestamp order of the first
     * input, which leads the steps before it, and of its own input.
     */
    private static boolean hasTemporalStep(JoinPlan prefix) {
        final ObjList<JoinInput> inputs = prefix.getInputs();
        for (int i = 0, n = inputs.size(); i < n; i++) {
            if (inputs.getQuick(i).getJoinType().isTemporal()) {
                return true;
            }
        }
        return false;
    }

    private static boolean isSharedCursorSource(LogicalPlan plan) {
        final AggregatePlan aggregate = LogicalPlans.sharedReadTarget(plan);
        return aggregate != null && PlanToFactoryRules.mayServeSharedCursors(aggregate);
    }

    /**
     * The first domain the step built and did not retire that reads the master input or prefix {@code source}, see
     * {@link #sourceKey}, and covers the outer columns {@link #domainOuterIds} holds, in any order; null when none does.
     */
    private Producer findProducer(int source) {
        for (int i = 0; i < producerCount; i++) {
            final Producer producer = producers.getQuick(i);
            if (producer.source == source && producer.covers(domainOuterIds)) {
                return producer;
            }
        }
        return null;
    }

    private boolean keepsNonDomainConjunct(BoundExpression conjunct) throws SqlException {
        if (!ctx.readsAnyOuter(conjunct, domainOuterIds)) {
            return true;
        }
        final BoundExpression moved = domainStep.getPostJoinFilter();
        domainStep.setPostJoinFilter(moved == null ? conjunct : context.getRewriter().combineConjunction(moved, conjunct, conjunct.getPosition()));
        return false;
    }

    /**
     * A copy of the master prefix that reads through a source read, see {@link SourceReadPlan}, each input that is a
     * decorrelated step or holds one, as an input with a nested LATERAL join does: a copy of such an input would copy
     * the domains and copies in it, which doubles the plan at each nesting level. An input whose evaluations may yield
     * other rows, see {@link LogicalPlans#isResultStable}, such as one that aggregates a random value, reads too: a
     * copy would evaluate it again, and the domain would hold values the master's rows do not. So does a GROUP BY that
     * serves the read a shared cursor: a copy would group the rows twice. A source read needs its source ordered before
     * the step that holds the read; an input that is not copies. A source read keeps no timestamp order, so when a step
     * of the prefix matches rows by designated timestamp, the first input and the input of each such step copy, see
     * {@link #hasTemporalStep}; the other inputs, decorrelated steps among them, still read.
     */
    private LogicalPlan copyPrefix(JoinPlan prefix) throws SqlException {
        readInputs.clear();
        final ObjList<JoinInput> inputs = prefix.getInputs();
        final ObjList<JoinInput> ordered = LogicalPlans.orderedSteps(ctx.master());
        final int stepOrder = ordered.indexOf(ctx.step());
        final JoinInput first = hasTemporalStep(prefix) ? prefix.getOrderedInputs().getQuick(0) : null;
        for (int i = 0, n = inputs.size(); i < n; i++) {
            final JoinInput input = inputs.getQuick(i);
            if (input.getInput() != null && ordered.indexOf(input) < stepOrder
                    && input != first && !input.getJoinType().isTemporal()
                    && (isDecorrelated(input) || !input.getInput().walkTopDown(nestedLaterals)
                    || isSharedCursorSource(input.getInput())
                    || !LogicalPlans.isResultStable(input.getInput(), context.isParallelGroupByEnabled(), null))) {
                readInputs.add(input);
            }
        }
        return ctx.copyReadingInputs(prefix, readInputs, ctx.step().getPosition());
    }

    /**
     * The master prefix of the first {@code inputCount} ordered inputs as a join of the original inputs, for copying.
     */
    private JoinPlan prefix(int inputCount, int position) {
        final JoinPlan master = ctx.master();
        final ObjList<JoinInput> ordered = LogicalPlans.orderedSteps(master);
        final JoinPlan prefix = planNodes.joins.next().of(position);
        prefix.setRuntimeFilterHint(master.getRuntimeFilterHint());
        for (int i = 0; i < inputCount; i++) {
            prefix.getOrderedInputs().add(ordered.getQuick(i));
        }
        final ObjList<JoinInput> masterInputs = master.getInputs();
        for (int i = 0, n = masterInputs.size(); i < n; i++) {
            final JoinInput input = masterInputs.getQuick(i);
            if (prefix.getOrderedInputs().indexOf(input) > -1) {
                prefix.getInputs().add(input);
            }
        }
        final OutputSchema output = prefix.getOutput();
        final ObjList<JoinInput> prefixInputs = prefix.getInputs();
        for (int i = 0, n = prefixInputs.size(); i < n; i++) {
            final JoinInput input = prefixInputs.getQuick(i);
            output.addColumnsFrom(input.getSourceOutput(), input.getBindingAlias());
        }
        return prefix;
    }

    /**
     * A new domain of the outer columns {@link #outerIds} holds over the master input or prefix {@code source}, see
     * {@link #buildProducer}, which later domains of the step may read.
     */
    private AggregatePlan produce(int source, int position) throws SqlException {
        final JoinPlan prefix = source < 0 ? prefix(-source, position) : null;
        final LogicalPlan input = prefix != null
                ? copyPrefix(prefix)
                : readSource(LogicalPlans.orderedSteps(ctx.master()).getQuick(source), position);
        final AggregatePlan domain = planNodes.aggregates.next().of(input, position);
        domain.setExplicitGrouping(true);
        final OutputSchema inputOutput = input.getOutput();
        for (int i = 0, n = domainOuterIds.size(); i < n; i++) {
            final int outerId = domainOuterIds.getQuick(i);
            final int index = prefix != null ? prefix.getOutput().getColumnIndexById(ctx.masterColumn(outerId)) : i;
            final int type = inputOutput.getColumnType(index);
            domain.getGroupingExpressions().add(context.column(inputOutput.getColumnId(index), type, position));
            final int columnId = context.newColumnId();
            domain.getOutput().addColumnAs(inputOutput, index, columnId, ctx.outerRefName(outerId), false);
            mapping.push(outerId, columnId);
        }
        Producer producer = producers.getQuiet(producerCount);
        if (producer == null) {
            producer = new Producer();
            producers.extendAndSet(producerCount, producer);
        }
        producerCount++;
        producer.of(domain, source, domainOuterIds);
        return domain;
    }

    /**
     * A read of the producer's rows that maps each outer column {@link #outerIds} holds to a column of its own, paired
     * with the producer's column for the same outer column.
     */
    private DomainReadPlan read(Producer producer, int position) {
        final DomainReadPlan read = planNodes.domainReads.next().of(producer.domain, position);
        final OutputSchema producerOutput = producer.domain.getOutput();
        for (int i = 0, n = domainOuterIds.size(); i < n; i++) {
            final int outerId = domainOuterIds.getQuick(i);
            final int index = producer.outerIds.indexOf(outerId, 0, producer.outerIds.size());
            final int columnId = context.newColumnId();
            read.getOutput().addColumnAs(producerOutput, index, columnId, ctx.outerRefName(outerId), false);
            read.getTargetColumnIds().add(producerOutput.getColumnId(index));
            mapping.push(outerId, columnId);
        }
        producer.domain.addReader();
        context.recordSharedSource();
        return read;
    }

    /**
     * A read of the rows of the master input {@code source} through a column of its own for each outer column
     * {@link #outerIds} holds, in that order, each paired with the source column it reads, under names of their own,
     * see {@link OptimiserContext#uniqueReadNames}: the columns of an input that nests several, see
     * {@link #nestUnstablePrefix}, may share a name.
     */
    private SourceReadPlan readSource(JoinInput source, int position) {
        final SourceReadPlan read = context.nextSourceRead(source, position);
        final OutputSchema sourceOutput = source.getInput().getOutput();
        for (int i = 0, n = domainOuterIds.size(); i < n; i++) {
            read.addColumn(context.newColumnId(), sourceOutput.getColumnIndexById(ctx.masterColumn(domainOuterIds.getQuick(i))), false);
        }
        context.uniqueReadNames(read);
        return read;
    }

    /**
     * The ordered position of the master input a domain of the outer columns {@link #outerIds} holds reads when one
     * input defines them all, else minus the ordered input count of the master prefix it copies: when they come from
     * several inputs or from a decorrelated step, or when a step of the prefix can NULL-extend them. The prefix then
     * reaches the last such step in execution order.
     */
    private int sourceKey() {
        final JoinPlan master = ctx.master();
        final ObjList<JoinInput> ordered = LogicalPlans.orderedSteps(master);
        int firstInput = Integer.MAX_VALUE;
        int lastInput = -1;
        for (int i = 0, n = domainOuterIds.size(); i < n; i++) {
            final int input = ordered.indexOf(master.getInputs().getQuick(ctx.masterInput(domainOuterIds.getQuick(i))));
            firstInput = Math.min(firstInput, input);
            lastInput = Math.max(lastInput, input);
        }
        int prefixCount = lastInput + 1;
        boolean isNulled = false;
        final int stepOrder = ordered.indexOf(ctx.step());
        for (int i = 0, n = domainOuterIds.size(); i < n; i++) {
            final JoinInput sourceInput = master.getInputs().getQuick(ctx.masterInput(domainOuterIds.getQuick(i)));
            final int input = ordered.indexOf(sourceInput);
            for (int step = input; step < stepOrder; step++) {
                if (LogicalPlans.isNullingStep(master, ordered.getQuick(step), sourceInput)) {
                    isNulled = true;
                    prefixCount = Math.max(prefixCount, step + 1);
                }
            }
        }
        final JoinInput last = ordered.getQuick(lastInput);
        return isNulled || firstInput != lastInput || last.getInput() == null || isDecorrelated(last) ? -prefixCount : lastInput;
    }

    void addDecorrelatedStep(JoinInput step) {
        step.setDecorrelated(true);
        decorrelatedSteps.add(step);
    }

    /**
     * Records the outer columns of the master that the set operation reads, which the domains of its branches cover,
     * see {@link #coverOperation} and {@link #joinMissing}, until {@link #endOperation}. Returns the mark of the
     * enclosing set operation for {@link #endOperation}.
     */
    int beginOperation(SetOperationPlan operation) {
        final int enclosingBase = operationOuterBase;
        operationOuterBase = operationOuterIds.size();
        ctx.collectMasterOuterIds(operation, operationOuterIds, operationOuterBase);
        return enclosingBase;
    }

    /**
     * Records the start of the decorrelation of the next step, whose domains read no domain of the step before.
     */
    void beginStep() {
        retireProducers(0);
    }

    /**
     * The domain of the outer columns {@link #outerIds} holds: a read of the domain the step built for them from the
     * same master input or prefix, see {@link #buildProducer}, else a new one. Maps each outer column to its column.
     */
    LogicalPlan buildDomain(int position) throws SqlException {
        final int source = sourceKey();
        final Producer producer = findProducer(source);
        return producer != null ? read(producer, position) : produce(source, position);
    }

    /**
     * A new domain: the distinct values of the outer columns {@link #outerIds} holds, read from the master input that
     * defines them, or from a copy of the master prefix when they come from several inputs or from a decorrelated step,
     * or when a step of the prefix can NULL-extend them, see {@link #sourceKey}. Maps each outer column to its domain
     * column. Later domains of the step over the same input and outer columns read it, see {@link #buildDomain}.
     */
    AggregatePlan buildProducer(int position) throws SqlException {
        return produce(sourceKey(), position);
    }

    void coverMappedMaster(int lo, int hi) {
        domainOuterIds.clear();
        final IntList outerIds = ctx.masterOuterIds();
        for (int i = 0, n = outerIds.size(); i < n; i++) {
            final int outerId = outerIds.getQuick(i);
            if (mapping.mappedColumn(outerId, lo, hi) > -1) {
                domainOuterIds.add(outerId);
            }
        }
    }

    /**
     * Makes the next domain also cover each outer column the mapping between {@code lo} and {@code hi} maps to a
     * column of {@code joined}, which {@link #keyMapped} keys the domain on. Returns the number of the outer columns
     * the domain covers for their values.
     */
    int coverMapped(OutputSchema joined, int lo, int hi) {
        final int keyBase = domainOuterIds.size();
        for (int i = lo; i < hi; i++) {
            if (joined.getColumnIndexById(mapping.columnIdAt(i)) > -1) {
                coverOuter(mapping.outerIdAt(i));
            }
        }
        return keyBase;
    }

    /**
     * Makes the next domain cover each outer column of the mapping above {@code base}, in mapping order.
     */
    void coverMapping(int base) {
        domainOuterIds.clear();
        for (int i = base, n = mapping.mark(); i < n; i++) {
            domainOuterIds.add(mapping.outerIdAt(i));
        }
    }

    /**
     * Makes the next domain also cover each outer column the set operation reads, see {@link #beginOperation}.
     */
    void coverOperation() {
        for (int i = operationOuterBase, n = operationOuterIds.size(); i < n; i++) {
            coverOuter(operationOuterIds.getQuick(i));
        }
    }

    void coverOuter(int outerId) {
        if (!domainOuterIds.contains(outerId)) {
            domainOuterIds.add(outerId);
        }
    }

    JoinPlan crossDomain(LogicalPlan source, LogicalPlan domain, int position) {
        final JoinPlan join = planNodes.joins.next().of(position);
        join.addInput(planNodes.joinInputs.next().of(source, JoinKind.CROSS, null, position));
        join.addInput(planNodes.joinInputs.next().of(domain, JoinKind.CROSS, ctx.domainAlias(), position));
        join.getOutput().copyFrom(source.getOutput());
        join.getOutput().addMissingColumnsFrom(domain.getOutput());
        join.setDomainCrossed(true);
        return join;
    }

    /**
     * Crosses the domain into an input of the join and adds, hidden, the columns the join's output lacks. A standalone
     * UNNEST after the input then keeps its master's columns: the domain's and the one-row base's own, hidden.
     */
    JoinPlan crossInto(JoinPlan join, JoinInput input, LogicalPlan domain, int position) {
        final JoinPlan crossed = crossDomain(input.getInput(), domain, position);
        input.setInput(crossed);
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        for (int i = ordered.indexOf(input) + 1, n = ordered.size(); i < n; i++) {
            final UnnestSpec unnest = ordered.getQuick(i).getUnnest();
            if (unnest != null && unnest.isStandalone()) {
                unnest.keepMasterColumns();
            }
        }
        join.addMissingInputColumns();
        return crossed;
    }

    /**
     * Ends the set operation {@link #beginOperation} began, restoring the enclosing one from its mark.
     */
    void endOperation(int enclosingBase) {
        operationOuterIds.setPos(operationOuterBase);
        operationOuterBase = enclosingBase;
    }

    boolean hasDecorrelatedSteps() {
        return decorrelatedSteps.size() > 0;
    }

    /**
     * Joins the domain to the join as a CROSS step at {@code orderedIndex} of the execution order, last when the
     * index is the step count, and returns the step.
     */
    JoinInput insertDomainStep(JoinPlan join, LogicalPlan domain, int orderedIndex, int position) {
        final JoinInput step = planNodes.joinInputs.next().of(domain, JoinKind.CROSS, ctx.domainAlias(), position);
        join.getInputs().add(step);
        join.getOrderedInputs().insert(orderedIndex, 1, step);
        join.addMissingInputColumns();
        return step;
    }

    private boolean holdsDecorrelatedStep(JoinPlan join) {
        final ObjList<JoinInput> inputs = join.getInputs();
        for (int i = 0, n = inputs.size(); i < n; i++) {
            if (isDecorrelated(inputs.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    boolean isDecorrelated(JoinInput step) {
        return decorrelatedSteps.indexOf(step) > -1;
    }

    /**
     * Joins a set-operation branch, when the mapping above {@code ownBase} lacks an outer column the operation reads,
     * see {@link #beginOperation}, to the domain of those columns, keyed on the columns the branch maps: each row of
     * the branch pairs only with the outer values that share its own. Maps each outer column to its domain column.
     */
    LogicalPlan joinMissing(LogicalPlan branch, int ownBase, int position) throws SqlException {
        final int ownEnd = mapping.mark();
        domainOuterIds.clear();
        for (int i = operationOuterBase, n = operationOuterIds.size(); i < n; i++) {
            final int outerId = operationOuterIds.getQuick(i);
            if (mapping.mappedColumn(outerId, ownBase, ownEnd) < 0) {
                domainOuterIds.add(outerId);
            }
        }
        if (domainOuterIds.size() == 0) {
            return branch;
        }
        final int keyBase = domainOuterIds.size();
        for (int i = ownBase; i < ownEnd; i++) {
            coverOuter(mapping.outerIdAt(i));
        }
        final LogicalPlan domain = buildDomain(position);
        final JoinPlan join = crossDomain(branch, domain, position);
        final JoinInput step = join.getInputs().getQuick(1);
        final OutputSchema branchOutput = branch.getOutput();
        final OutputSchema domainOutput = domain.getOutput();
        for (int i = keyBase, n = domainOuterIds.size(); i < n; i++) {
            final int outerId = domainOuterIds.getQuick(i);
            final int columnId = mapping.mappedColumn(outerId, ownBase, ownEnd);
            final int domainId = mapping.mappedColumn(outerId, ownEnd, mapping.mark());
            step.addKey(columnId, domainId, branchOutput.getColumnName(branchOutput.getColumnIndexById(columnId)),
                    domainOutput.getColumnName(domainOutput.getColumnIndexById(domainId)), position);
        }
        return join;
    }

    /**
     * Keys the domain step that the first input of the join crosses with its source, see {@link #crossDomain}, on the
     * equalities the INNER steps after the input imply between a column of the domain and a column of the source, as
     * the binder keys a CROSS input on the equalities a later INNER input implies. A step that keys one of its columns
     * on both joins only the rows whose two columns hold equal keys, so the domain pairs each row of the source with
     * only the outer values the row can join. Only the steps before the first that NULL-extends its master count, as
     * that step and the ones after it join rows of the input the step NULL-extended.
     */
    void keyCrossedDomain(JoinPlan join) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        LogicalPlan plan = ordered.getQuick(0).getInput();
        while (plan instanceof FilterPlan) {
            plan = plan.inputAt(0);
        }
        if (!(plan instanceof JoinPlan crossed) || !crossed.isDomainCrossed()) {
            return;
        }
        final JoinInput crossedStep = crossed.getInputs().getQuick(1);
        final OutputSchema domainOutput = crossedStep.getSourceOutput();
        final OutputSchema sourceOutput = crossed.getInputs().getQuick(0).getSourceOutput();
        for (int i = 1, n = ordered.size(); i < n; i++) {
            final JoinInput step = ordered.getQuick(i);
            if (step.getJoinType().isMasterNulling()) {
                break;
            }
            if (step.getJoinType() != JoinKind.INNER) {
                continue;
            }
            final ObjList<JoinKey> keys = step.getKeys();
            slaveDomainColumns.clear();
            for (int k = 0, m = keys.size(); k < m; k++) {
                final JoinKey key = keys.getQuick(k);
                if (domainOutput.getColumnIndexById(key.getMasterColumnId()) > -1) {
                    slaveDomainColumns.put(key.getSlaveColumnId(), key.getMasterColumnId());
                }
            }
            for (int k = 0, m = keys.size(); k < m; k++) {
                final JoinKey key = keys.getQuick(k);
                final int masterId = key.getMasterColumnId();
                final int domainId = slaveDomainColumns.get(key.getSlaveColumnId());
                if (domainId > -1 && sourceOutput.getColumnIndexById(masterId) > -1) {
                    // the step keys its column on both, and the types that join keys pair form classes: text,
                    // timestamps and each other type alone, so the two columns key each other
                    assert LogicalPlans.isJoinKeyable(sourceOutput, masterId, domainOutput, domainId);
                    crossedStep.addKey(masterId, domainId, context.joinedName(sourceOutput, masterId),
                            domainOutput.getColumnName(domainOutput.getColumnIndexById(domainId)), crossedStep.getPosition());
                }
            }
        }
        slaveDomainColumns.clear();
    }

    /**
     * Keys the domain step on the columns of {@code joined} that the mapping between {@code lo} and {@code hi} holds
     * for the outer columns {@link #coverMapped} added from {@code keyBase} on: a row pairs with the outer rows that
     * share its values, not with every row of the domain. Those columns keep satisfying their outer columns, and the
     * domain covers the others.
     */
    void keyMapped(JoinInput step, OutputSchema joined, int keyBase, int lo, int hi) {
        final OutputSchema domainOutput = step.getInput().getOutput();
        for (int i = domainOuterIds.size() - 1; i >= keyBase; i--) {
            final int outerId = domainOuterIds.getQuick(i);
            final int columnId = mapping.mappedColumn(outerId, lo, hi);
            final int domainId = mapping.mappedColumn(outerId, hi, mapping.mark());
            step.addKey(columnId, domainId, context.joinedName(joined, columnId), domainOutput.getColumnName(domainOutput.getColumnIndexById(domainId)), step.getPosition());
            mapping.removeAt(mapping.mappedIndex(domainId, hi, mapping.mark()));
        }
        domainOuterIds.setPos(keyBase);
    }

    /**
     * Returns the conjuncts of the predicate that read none of {@link #outerIds}, moving the others to the domain
     * step, which joins after every input.
     */
    BoundExpression moveDomainConjuncts(BoundExpression predicate, JoinInput domainStep) throws SqlException {
        this.domainStep = domainStep;
        try {
            return context.getRewriter().retainConjuncts(predicate, nonDomainConjuncts);
        } finally {
            this.domainStep = null;
        }
    }

    /**
     * The outer columns the next domain covers, which the caller only reads.
     */
    IntList outerIds() {
        return domainOuterIds;
    }

    /**
     * The number of domains the step built and did not retire, a mark for {@link #retireProducers}.
     */
    int producerMark() {
        return producerCount;
    }

    void resetOuterIds() {
        domainOuterIds.clear();
    }

    /**
     * Nests the steps ordered before the dependent step at {@code index} of the join's inputs into one input of the
     * join when a condition of one of them may yield another value at each evaluation: a copy of those steps, which a
     * domain of the step may build, see {@link #copyPrefix}, would match other rows than the join does, so the domain
     * reads the rows of the nested input through a shared cursor instead, see {@link #readSource}. An UNNEST step nests
     * with the inputs whose columns it unnests; a dependent step, which decorrelation has yet to rewrite, nests with
     * none. Returns the index of the step among the join's inputs.
     */
    int nestUnstablePrefix(JoinPlan join, int index) throws SqlException {
        final JoinInput step = join.getInputs().getQuick(index);
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        final int stepOrder = ordered.indexOf(step);
        if (stepOrder < 2) {
            return index;
        }
        boolean hasTemporal = false;
        for (int i = 1; i < stepOrder; i++) {
            if (ordered.getQuick(i).getJoinType().isTemporal()) {
                hasTemporal = true;
                break;
            }
        }
        boolean isUnstable = false;
        for (int i = 0; i < stepOrder; i++) {
            final JoinInput input = ordered.getQuick(i);
            if (input.isDependent() || input.getInput() == null && input.getUnnest() == null) {
                return index;
            }
            isUnstable |= !LogicalPlans.hasStableConditions(input)
                    || hasTemporal && (i == 0 || input.getJoinType().isTemporal())
                    && input.getInput() != null && !LogicalPlans.isPrefixCopyStable(input.getInput(), context.isParallelGroupByEnabled(), stabilityMemo);
        }
        if (!isUnstable) {
            return index;
        }
        JoinNesting.nest(context, planNodes.joins, planNodes.joinInputs, planNodes.filters, join, 0, stepOrder - 1);
        return join.getInputs().indexOf(step);
    }

    /**
     * Retires the domains the step built since {@code mark}, see {@link #producerMark}: their consumer releases them
     * before the step's later consumers read, so those build their own, see {@link #buildDomain}.
     */
    void retireProducers(int mark) {
        for (int i = mark; i < producerCount; i++) {
            producers.getQuick(i).clear();
        }
        producerCount = mark;
        if (mark == 0 && producers.size() > MAX_RETAINED_PRODUCERS) {
            producers.restoreInitialCapacity();
        }
    }

    /**
     * A domain a step built, with the master input or prefix it copies, see {@link #sourceKey}, and the outer columns
     * it covers, in the order of its columns.
     */
    private static final class Producer {
        private final IntList outerIds = new IntList();
        private AggregatePlan domain;
        private int source;

        /**
         * True when the domain covers the outer columns {@code ids} holds, as many and in any order.
         */
        boolean covers(IntList ids) {
            if (ids.size() != outerIds.size()) {
                return false;
            }
            for (int i = 0, n = ids.size(); i < n; i++) {
                if (outerIds.indexOf(ids.getQuick(i), 0, n) < 0 || ids.indexOf(outerIds.getQuick(i), 0, n) < 0) {
                    return false;
                }
            }
            return true;
        }

        void clear() {
            this.domain = null;
            this.source = 0;
            this.outerIds.clear();
        }

        void of(AggregatePlan domain, int source, IntList outerIds) {
            this.domain = domain;
            this.source = source;
            this.outerIds.clear();
            this.outerIds.addAll(outerIds);
        }
    }
}
