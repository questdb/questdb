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
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinNullExtension;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanRewriter;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SourceReadPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.std.BitSet;
import io.questdb.std.ObjList;

/**
 * Joins the SEMI and ANTI steps, those of EXISTS and IN with a sub-query, early in a join that follows a leading
 * hint. Join ordering leaves them behind every input of FROM. Such a step only drops rows of the inputs it reads, so it
 * may join right after the last of them, and into the input itself when it reads only one: the steps after it then
 * join, and hash, only the rows it keeps.
 * <p>
 * A step moves ahead of another one only where nothing in the plan says that the other one drops rows, see
 * {@link #isRowKeeping}: behind a filtered input it probes fewer rows. An INNER join can also drop rows that no filter
 * shows, and nothing but statistics tells then which of the two should join first, so without a hint the order stays
 * as it is.
 */
final class SemiJoinPlacement implements OptimiserPass {
    private static final PlanVisitor SOURCE_READS = plan -> plan instanceof SourceReadPlan ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private final OptimiserContext context;
    private final BitSet matchedKeptKeys = new BitSet();
    private final PlanMatcher matcher;
    private final ObservedFinder observedFinder = new ObservedFinder();
    private final PlanRewriter placements = this::placeSteps;
    private final JoinStepReads reads = new JoinStepReads();
    private JoinInput sourceReadTarget;
    private final PlanVisitor targetsStep = plan -> plan instanceof SourceReadPlan read && read.getSource() == sourceReadTarget
            ? TreeWalk.STOP : TreeWalk.CONTINUE;

    SemiJoinPlacement(OptimiserContext context) {
        this.context = context;
        this.matcher = new PlanMatcher(context.getFunctionSources(), context.getPlanHints(), new EqualColumns());
    }

    @Override
    public void clear() {
        matchedKeptKeys.clear();
        matcher.clear();
        sourceReadTarget = null;
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        return plan.rewriteBottomUp(placements);
    }

    @Override
    public String getName() {
        return "semi-join placement";
    }

    private static boolean hasObservedCondition(JoinInput step) {
        return step.getOnResidual() != null && SqlExecutionRequirements.isObserved(step.getOnResidual())
                || step.getPostJoinFilter() != null && SqlExecutionRequirements.isObserved(step.getPostJoinFilter());
    }

    /**
     * Whether the plan returns every row of a table or a table function.
     */
    private static boolean isUnfiltered(LogicalPlan plan) {
        final LogicalPlan source = LogicalPlans.skipProjects(plan);
        return source instanceof ScanPlan || source instanceof FunctionSourcePlan;
    }

    /**
     * Whether the step may decide more rows, or the same ones earlier: a SEMI or ANTI step that no hint places, whose
     * conditions are stable and fail on no column value, and whose input reads the rows of no other input, see
     * {@link SourceReadPlan}.
     */
    private boolean isMovable(JoinInput step) {
        return step.getJoinType().isFiltering() && step.getHintedBuildSide() == null && !step.isDependent() && LogicalPlans.hasStableConditions(step)
                && (step.getOnResidual() == null || !Fallibility.mayFailOnColumnValue(step.getOnResidual()))
                && (step.getPostJoinFilter() == null || !Fallibility.mayFailOnColumnValue(step.getPostJoinFilter()))
                && !(context.isBatch() && (hasObservedCondition(step) || observedFinder.hasObserved(step.getInput())))
                && step.getInput().walkTopDown(SOURCE_READS);
    }

    /**
     * Whether nothing in the plan says that the step at {@code position} drops rows of the inputs before it: a LEFT
     * step, which keeps them all, or an INNER or CROSS step over an unfiltered input, without a condition besides its
     * keys. The first step drops none of its rows when its input is unfiltered.
     */
    private boolean isRowKeeping(ObjList<JoinInput> steps, int position, boolean isHinted) {
        final JoinInput step = steps.getQuick(position);
        if (step.getPostJoinFilter() != null) {
            return false;
        }
        if (context.isBatch() && (hasObservedCondition(step) || step.getInput() != null && observedFinder.hasObserved(step.getInput()))) {
            return false;
        }
        if (position == 0) {
            return isUnfiltered(step.getInput());
        }
        return switch (step.getJoinType()) {
            case LEFT_OUTER -> step.getNullExtension() == JoinNullExtension.BY_KEYS;
            case ASOF, LT -> true;
            case INNER, CROSS -> isHinted && step.getOnResidual() == null && isUnfiltered(step.getInput());
            default -> false;
        };
    }

    /**
     * Whether the INNER or CROSS step at {@code position} may join only the rows of its input that a SEMI or ANTI step
     * over them keeps: nothing says that the steps before it leave out rows of the input.
     */
    private boolean isFilterable(ObjList<JoinInput> steps, int position, boolean isHinted) {
        final JoinInput target = steps.getQuick(position);
        if (target.getJoinType().isBarrier()
                || context.isBatch() && (hasObservedCondition(target) || target.getInput() != null && observedFinder.hasObserved(target.getInput()))) {
            return false;
        }
        for (int i = 0; i < position; i++) {
            if (!isRowKeeping(steps, i, isHinted)) {
                return false;
            }
        }
        return true;
    }

    private boolean isDeduplicableFilteringStep(JoinInput step) {
        return step.getJoinType().isFiltering()
                && !step.isDependent()
                && step.getHintedBuildSide() == null
                && step.getOnResidual() == null
                && step.getPostJoinFilter() == null
                && step.getKeyFilter() == null
                && step.getKeys().size() > 0
                && step.getInput() != null
                && step.getInput().walkTopDown(SOURCE_READS)
                && !observedFinder.hasObserved(step.getInput())
                && LogicalPlans.isResultStable(step.getInput(), context.isParallelGroupByEnabled(), null);
    }

    private boolean isDuplicateFilteringStep(JoinInput kept, JoinInput candidate) {
        if (kept.getJoinType() != candidate.getJoinType()
                || kept.getNullExtension() != candidate.getNullExtension()
                || kept.getKeys().size() != candidate.getKeys().size()
                || !isDeduplicableFilteringStep(candidate)) {
            return false;
        }
        matcher.clear();
        if (!matcher.isSame(kept.getInput(), candidate.getInput())) {
            return false;
        }
        final ObjList<JoinKey> keptKeys = kept.getKeys();
        final ObjList<JoinKey> candKeys = candidate.getKeys();
        matchedKeptKeys.clear();
        for (int i = 0, n = candKeys.size(); i < n; i++) {
            final JoinKey candKey = candKeys.getQuick(i);
            final int matchedSlaveId = matcher.twinOf(candKey.getSlaveColumnId());
            boolean isFound = false;
            for (int k = 0; k < n; k++) {
                if (matchedKeptKeys.get(k)) {
                    continue;
                }
                final JoinKey keptKey = keptKeys.getQuick(k);
                if (keptKey.getMasterColumnId() == candKey.getMasterColumnId()
                        && keptKey.getSlaveColumnId() == matchedSlaveId) {
                    matchedKeptKeys.set(k);
                    isFound = true;
                    break;
                }
            }
            if (!isFound) {
                return false;
            }
        }
        return true;
    }

    private boolean isReferencedBySourceRead(JoinPlan join, JoinInput target) {
        sourceReadTarget = target;
        try {
            final ObjList<JoinInput> ordered = join.getOrderedInputs();
            for (int i = 0, n = ordered.size(); i < n; i++) {
                final JoinInput other = ordered.getQuick(i);
                if (other != target && other.getInput() != null && !other.getInput().walkTopDown(targetsStep)) {
                    return true;
                }
            }
            return false;
        } finally {
            sourceReadTarget = null;
        }
    }

    private void deduplicateFilteringSteps(JoinPlan join) {
        if (!context.isBatch()) {
            return;
        }
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        if (ordered.size() < 3) {
            return;
        }
        for (int i = 1; i < ordered.size(); i++) {
            final JoinInput kept = ordered.getQuick(i);
            if (!isDeduplicableFilteringStep(kept)) {
                continue;
            }
            for (int j = i + 1; j < ordered.size(); ) {
                final JoinInput cand = ordered.getQuick(j);
                if (cand.getJoinType().isMasterNulling()) {
                    break;
                }
                if (isDuplicateFilteringStep(kept, cand) && !isReferencedBySourceRead(join, cand)) {
                    matcher.replaceOthers();
                    final OutputSchema joinOutput = join.getOutput();
                    final OutputSchema candOutput = cand.getSourceOutput();
                    for (int c = joinOutput.getColumnCount() - 1; c >= 0; c--) {
                        if (candOutput.getColumnIndexById(joinOutput.getColumnId(c)) >= 0) {
                            joinOutput.remove(c);
                        }
                    }
                    join.removeInput(cand);
                } else {
                    j++;
                }
            }
        }
    }

    /**
     * Joins the step at {@code position} as early as it can, if it is a SEMI or ANTI step; returns whether it left the
     * join for the input it reads.
     */
    private boolean placeStep(JoinPlan join, int position, boolean isHinted) {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        final JoinInput step = steps.getQuick(position);
        if (!isMovable(step)) {
            return false;
        }
        reads.of(join, position);
        final int lastRead = reads.getMaxPosition();
        int target = position;
        while (target > Math.max(lastRead, 0) + 1 && isRowKeeping(steps, target - 1, isHinted)) {
            target--;
        }
        if (lastRead > 0 && target == lastRead + 1 && reads.getMinPosition() == lastRead && isFilterable(steps, lastRead, isHinted)) {
            final JoinInput source = steps.getQuick(lastRead);
            final JoinPlan filtered = context.joinOf(source.getInput(), step.getPosition());
            filtered.setRuntimeFilterHint(join.getRuntimeFilterHint());
            join.moveStep(position, filtered);
            source.setInput(filtered);
            return true;
        }
        if (target < position) {
            steps.remove(position);
            steps.insert(target, 1, step);
        }
        return false;
    }

    private LogicalPlan placeSteps(LogicalPlan plan) {
        if (plan instanceof JoinPlan join) {
            deduplicateFilteringSteps(join);
            final boolean isHinted = join.isOrderHinted();
            for (int i = 1; i < join.getOrderedInputs().size(); ) {
                if (!placeStep(join, i, isHinted)) {
                    i++;
                }
            }
        }
        return plan;
    }
}
