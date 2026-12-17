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
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.RowCopy;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Decides for {@link OperatorPlanning} and {@link JoinOperatorPlanning} where a consumer that reads its input's rows
 * by row id or more than once reads a {@link RowCopy} of them, and which node holds the copy: above filters and
 * projections for the fewest and narrowest rows, or beneath a column no copy can hold so the consumer still finds
 * random access or replayability.
 */
final class RowCopyPlanning {
    private final OptimiserContext context;

    RowCopyPlanning(OptimiserContext context) {
        this.context = context;
    }

    /**
     * The algorithm of a consumer of {@code input} that keeps copies of its rows unless they have a value no copy
     * holds: {@code copied} when a copy holds every column of the input, see
     * {@link PlanToFactoryRules#copyRejectedColumn}; else {@code byRowId}, when the consumer has one, which reads the
     * rows back by row id, where the input finds random access, of its own or from a copy under the column no copy
     * holds, see {@link #isRandomAccessible}; else no algorithm of the consumer carries the column, see
     * {@link #copyRejection}.
     */
    static <T> T copyFallback(LogicalPlan input, T copied, @Nullable T byRowId, String action) throws SqlException {
        final int rejectedIndex = PlanToFactoryRules.copyRejectedColumn(input);
        if (rejectedIndex < 0) {
            return copied;
        }
        if (byRowId != null && isRandomAccessible(input)) {
            return byRowId;
        }
        throw copyRejection(input, rejectedIndex, action);
    }

    /**
     * The error for an operator that would {@code action} the rows of {@code input} but can neither keep copies of
     * them nor read them back by row id: the column at {@code rejectedIndex} holds a value no copy holds, see
     * {@link PlanToFactoryRules#copyRejectedColumn}, such as the RECORD of a cursor function in the select list, and
     * no copy gives the input random access under it, see {@link #isRandomAccessCopyable}. It points at the plan the
     * column comes from, through the left branch of a set operation.
     */
    static SqlException copyRejection(LogicalPlan input, int rejectedIndex, String action) {
        final OutputSchema output = input.getOutput();
        return SqlException.position(LogicalPlans.columnSource(input, output.getColumnId(rejectedIndex), true).getPosition())
                .put("cannot ").put(action).put(" rows with a ").put(ColumnType.nameOf(output.getColumnType(rejectedIndex)))
                .put(" column [column=").put(output.getColumnName(rejectedIndex)).put(']');
    }

    /**
     * Has the consumer of {@code input}, which reads the input's rows as {@code read} says, read the copy {@code copy} of
     * them, see {@link LogicalPlan#getOutputCopy()}, at the node {@link #copyTarget} finds; returns whether it does.
     */
    static boolean copyRows(LogicalPlan input, RowCopy copy, PlanToFactoryRules.InputAccess read) {
        final LogicalPlan target = copyTarget(input, read);
        if (target == null) {
            return false;
        }
        target.setOutputCopy(copy);
        return true;
    }

    /**
     * Has the consumer of {@code input}, which reads the input again as {@code read} says, read the copy {@code copy}
     * of the input's rows where rewinding the input computes them again, see {@link #copyRows}. Rows that come through
     * filters, LIMITs and projections from a join or a set operation are joined or combined again from copies of those
     * of its inputs a rewind reads again, see {@link PlanToFactoryRules#isRewoundInput}, when each such input can be
     * replayed: such copies hold fewer rows, see {@link #rereadInputCopy}.
     */
    static void copyRowsForReread(LogicalPlan input, RowCopy copy, PlanToFactoryRules.InputAccess read) {
        if (!isCopyNeeded(input, read)) {
            return;
        }
        final LogicalPlan source = rowSource(input);
        if (!isReplayable(source, read)) {
            copyRows(input, copy, read);
            return;
        }
        for (int i = 0, n = PlanToFactoryRules.accessedInputCount(source); i < n; i++) {
            if (PlanToFactoryRules.isRewoundInput(source, i)) {
                copyRowsForReread(PlanToFactoryRules.accessedInput(source, i), rereadInputCopy(read), read);
            }
        }
    }

    /**
     * The node whose rows a copy of the rows of {@code plan} holds, null when the consumer, which reads the rows as
     * {@code read} says, needs no copy, see {@link #isCopyNeeded}, or none can hold them: the plan, as its consumer
     * reads them, above filters and projections, so the copy holds the fewest and narrowest rows; unless the plan has a
     * value no copy holds, such as a RECORD, see {@link PlanToFactoryRules#copyRejectedColumn}: then the input that
     * still needs the copy. A copy for a read by row id goes only into the input whose random access the operator has,
     * see {@link PhysicalProperties#randomAccessInput}, as under any other it gives the plan none; a copy for a read
     * again goes into the input whose rows a rewind of the operator computes again, see {@link #recomputedInput}. A
     * node whose rows have a copy already holds no other.
     */
    static LogicalPlan copyTarget(LogicalPlan plan, PlanToFactoryRules.InputAccess read) {
        if (!isCopyNeeded(plan, read)) {
            return null;
        }
        while (PlanToFactoryRules.copyRejectedColumn(plan) >= 0) {
            plan = read == PlanToFactoryRules.InputAccess.BY_ROW_ID ? PhysicalProperties.randomAccessInput(plan) : recomputedInput(plan, read);
            if (plan == null || !isCopyNeeded(plan, read)) {
                return null;
            }
        }
        return plan.getOutputCopy() == null ? plan : null;
    }

    /**
     * True when a consumer that reads the rows of the plan as {@code read} says reads a copy of them, see
     * {@link #copyRows}: by row id, the plan lacks random access because a stream GROUP BY under it does, see
     * {@link PhysicalProperties#isRandomAccessLostToStream}; again, rewinding it computes them again. A consumer that
     * reads them once more takes a copy only where no copy holds them on their way, see
     * {@link PhysicalProperties#rewindRecomputesUncopied}: a copy under the plan that replays them already spares the
     * second run while it holds them, which is all another such copy could do. A consumer that reads them again for
     * each row of another input takes one wherever they come from a copy that may read its input again, see
     * {@link PhysicalProperties#rewindRecomputes}. The copy stands in for the map of a hash GROUP BY, which gives row
     * ids, replays its rows and only the query memory limit bounds.
     */
    static boolean isCopyNeeded(LogicalPlan plan, PlanToFactoryRules.InputAccess read) {
        return switch (read) {
            case BY_ROW_ID -> PhysicalProperties.isRandomAccessLostToStream(plan);
            case REREAD -> PhysicalProperties.rewindRecomputesUncopied(plan);
            case REWOUND -> PhysicalProperties.rewindRecomputes(plan);
            case ONCE, MAYBE_BY_ROW_ID -> throw new IllegalStateException("no copy serves a read of the rows once");
        } == PhysicalProperties.Capability.YES;
    }

    static boolean isRandomAccess(LogicalPlan plan) {
        return PhysicalProperties.supportsRandomAccess(plan) == PhysicalProperties.Capability.YES;
    }

    /**
     * True when a consumer that reads the rows of the plan by row id reads them from a copy, see {@link #copyRows}.
     */
    static boolean isRandomAccessCopyable(LogicalPlan plan) {
        return copyTarget(plan, PlanToFactoryRules.InputAccess.BY_ROW_ID) != null;
    }

    /**
     * True when a consumer that reads the rows of the plan by row id finds random access: the plan has it, or a copy
     * gives it, see {@link #isRandomAccessCopyable}.
     */
    static boolean isRandomAccessible(LogicalPlan plan) {
        return isRandomAccess(plan) || isRandomAccessCopyable(plan);
    }

    /**
     * True when the plan returns at most one row whatever its input holds: a LIMIT of at most one row bounds it, see
     * {@link PhysicalProperties#rowBoundLimit}, or it is an aggregate without keys, under projections and filters.
     */
    private static boolean isAtMostOneRow(LogicalPlan plan) {
        return PhysicalProperties.rowBoundLimit(plan) <= 1
                || LogicalPlans.skipProjectsAndFilters(plan) instanceof AggregatePlan aggregate && aggregate.isSingleGroup();
    }

    /**
     * True when the plan is a join or a set operation each of whose inputs a rewind reads again, see
     * {@link PlanToFactoryRules#isRewoundInput}, computes no rows again for the read or can be replayed, see
     * {@link #copyRowsForReread}.
     */
    private static boolean isReplayable(LogicalPlan plan, PlanToFactoryRules.InputAccess read) {
        if (!(plan instanceof JoinPlan) && !(plan instanceof SetOperationPlan)) {
            return false;
        }
        for (int i = 0, n = PlanToFactoryRules.accessedInputCount(plan); i < n; i++) {
            if (PlanToFactoryRules.isRewoundInput(plan, i)) {
                final LogicalPlan input = PlanToFactoryRules.accessedInput(plan, i);
                if (isCopyNeeded(input, read) && !isReplayable(rowSource(input), read) && copyTarget(input, read) == null) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * The first input a rewind of the plan reads again, see {@link PlanToFactoryRules#isRewoundInput}, that computes
     * its rows again for the read, see {@link #isCopyNeeded}; null when the plan computes them again itself, as a
     * stream GROUP BY does.
     */
    private static @Nullable LogicalPlan recomputedInput(LogicalPlan plan, PlanToFactoryRules.InputAccess read) {
        LogicalPlan recomputed = null;
        for (int i = 0, n = PlanToFactoryRules.accessedInputCount(plan); i < n && recomputed == null; i++) {
            if (PlanToFactoryRules.isRewoundInput(plan, i) && isCopyNeeded(PlanToFactoryRules.accessedInput(plan, i), read)) {
                recomputed = PlanToFactoryRules.accessedInput(plan, i);
            }
        }
        return recomputed;
    }

    /**
     * The copy that holds the rows of an input of a join or a set operation a consumer that reads its rows again as
     * {@code read} says replays, see {@link #copyRowsForReread}: one that replays them for a consumer that reads them
     * once more, and one with row ids, which fails at the memory limit, for a consumer that reads them again for each
     * row of another input.
     */
    private static RowCopy rereadInputCopy(PlanToFactoryRules.InputAccess read) {
        return read == PlanToFactoryRules.InputAccess.REREAD ? RowCopy.REPLAY : RowCopy.RANDOM_ACCESS;
    }

    /**
     * The node the plan passes on the rows of, see {@link PhysicalProperties#isRowPassedThrough}.
     */
    private static LogicalPlan rowSource(LogicalPlan plan) {
        while (PhysicalProperties.isRowPassedThrough(plan)) {
            plan = plan.inputAt(0);
        }
        return plan;
    }

    /**
     * Has the consumer read a copy of the rows of its input {@code index}, see {@link PlanToFactoryRules#accessedInput},
     * where it reads them otherwise than once, see {@link PlanToFactoryRules#inputAccess}, and the input serves that
     * read only by computing its rows again or not at all. It reads them by row id from a copy with row ids, see
     * {@link #copyRows}, which a light hash join takes in batches, of its master as of its slave, and a light temporal
     * join copies a slave without random access within the join budget, as a SPLICE join copies an input a join gives,
     * see {@link #isJoinCopied}. It reads them once more from copies that
     * replay them, see {@link #copyRowsForReread}, falling back to computing them once more at the memory limit, unless
     * it passes their row ids on to its own consumer, see {@link PlanToFactoryRules#isInputRowIdPassedOn}; a LIMIT
     * reads a copy of its input itself, see {@link #copyRows}. It reads
     * them again for each row of another input from strict copies, which fail at the memory limit, as the map of a hash
     * GROUP BY would, instead of computing them again for each row, and a nested loop also caches, within the join
     * budget, a slave whose rewind computes its rows again, such as a join or a filtered scan, see
     * {@link #isSlaveMaterialized}.
     */
    void copyInput(LogicalPlan consumer, int index) {
        final LogicalPlan input = PlanToFactoryRules.accessedInput(consumer, index);
        final ObjList<JoinInput> ordered = consumer instanceof JoinPlan join ? join.getOrderedInputs() : null;
        final JoinInput step = ordered != null && index > 0 ? ordered.getQuick(index) : null;
        switch (PlanToFactoryRules.inputAccess(consumer, index)) {
            case BY_ROW_ID -> {
                // the first step reads the master by row id
                final JoinInput reader = ordered != null ? ordered.getQuick(Math.max(index, 1)) : null;
                final boolean isBatched = reader != null && reader.getAlgorithm() == JoinInput.Algorithm.LIGHT_HASH;
                if (!copyRows(input, isBatched ? RowCopy.RANDOM_ACCESS_IN_BATCHES : RowCopy.RANDOM_ACCESS, PlanToFactoryRules.InputAccess.BY_ROW_ID)
                        && reader != null && isJoinCopied(reader, index, input) && input.getOutputCopy() == null
                        && !isRandomAccess(input)) {
                    input.setOutputCopy(RowCopy.JOIN_RANDOM_ACCESS);
                }
            }
            case REREAD -> {
                final RowCopy copy = PlanToFactoryRules.isInputRowIdPassedOn(consumer) ? RowCopy.RANDOM_ACCESS : RowCopy.REPLAY;
                if (consumer instanceof LimitPlan) {
                    // The LIMIT counts the rows and reads them again, which a copy of its input replays, as the legacy
                    // planner does; copies of the inputs of a join would run the join and its filters again.
                    copyRows(input, copy, PlanToFactoryRules.InputAccess.REREAD);
                } else {
                    copyRowsForReread(input, copy, PlanToFactoryRules.InputAccess.REREAD);
                }
            }
            case REWOUND -> {
                copyRowsForReread(input, RowCopy.RANDOM_ACCESS, PlanToFactoryRules.InputAccess.REWOUND);
                if (step != null && input.getOutputCopy() == null && isSlaveMaterialized((JoinPlan) consumer, index, step)) {
                    input.setOutputCopy(RowCopy.JOIN_CACHE);
                }
            }
            case ONCE -> {
            }
            case MAYBE_BY_ROW_ID ->
                    throw new IllegalStateException("input read is undecided after its consumer is planned");
        }
    }

    /**
     * Has the join read copies of the inputs whose reads the step at ordered position {@code index} decides once its
     * algorithm is set, see {@link #copyInput}: its slave, and its master, which a SPLICE or markout first step and a
     * later SPLICE step read by row id. The first step reads a copy of the first input, a later step one of the join of
     * the inputs before it, see {@link #copyMaster}.
     */
    void copyStepInputs(JoinPlan join, int index) {
        if (index == 1) {
            copyInput(join, 0);
        } else {
            copyMaster(join, index);
        }
        copyInput(join, index);
    }

    /**
     * Has the SPLICE step at ordered position {@code index}, after the second input, read a strict copy of its master,
     * the join of the inputs before it, see {@link JoinInput#getMasterCopy()}, when a copy carries every column of it,
     * see {@link PlanToFactoryRules#masterCopyRejectedColumn}: the step reads its master back by row id, which no join
     * gives, see {@link PhysicalProperties#masterSupportsRandomAccess}. The copy keeps the order and the designated
     * timestamp of the join, which the step relies on, and fails the query past the join budget or the query memory
     * limit. Full-fat mode rejects the SPLICE step, so the step takes no copy there. Every other step that reads its
     * master by row id runs only over a master with random access, see {@link JoinOperatorPlanning#isMasterRandomAccessible}.
     */
    private void copyMaster(JoinPlan join, int index) {
        final JoinInput step = join.getOrderedInputs().getQuick(index);
        final boolean isCopied = step.getAlgorithm() == JoinInput.Algorithm.SPLICE && !context.isFullFatJoins()
                && PlanToFactoryRules.masterCopyRejectedColumn(join, index) < 0;
        step.setMasterCopy(isCopied ? RowCopy.JOIN_RANDOM_ACCESS : null);
    }

    /**
     * True when the step {@code reader} reads a copy with row ids of its input {@code index}, which has no random
     * access and which no copy gives it otherwise, see {@link #copyRows}: a light temporal step its slave, within the
     * join budget, and a SPLICE step an input whose rows a join gives and a copy carries every column of, see
     * {@link PlanToFactoryRules#copyRejectedColumn}, as it reads a copy of the join of the inputs before it, see
     * {@link #copyMaster}. Full-fat mode rejects the SPLICE step, so the step takes no copy there.
     */
    private boolean isJoinCopied(JoinInput reader, int index, LogicalPlan input) {
        return switch (reader.getAlgorithm()) {
            case TEMPORAL -> index > 0;
            case SPLICE -> !context.isFullFatJoins() && rowSource(input) instanceof JoinPlan
                    && PlanToFactoryRules.copyRejectedColumn(input) < 0;
            case null, default -> false;
        };
    }

    /**
     * True when the step at ordered position {@code index} of the join {@link PlanToFactoryRules#isSlaveMaterializable
     * may cache its slave rows}, a copy carries every column of the slave, see
     * {@link PlanToFactoryRules#copyRejectedColumn}, and the slave {@link LogicalPlans#isResultStable yields the same
     * rows on every evaluation}, so every rewind replays its rows. A step that memoizes its match filter, see
     * {@link PlanToFactoryRules#isMatchMemoized}, reads a slave whose rewind computes no rows again, so it takes no
     * cache. The first step over a master of at most one row, see {@link #isAtMostOneRow}, reads its slave once per
     * pass and keeps it uncached.
     */
    private boolean isSlaveMaterialized(JoinPlan join, int index, JoinInput step) {
        final LogicalPlan slave = step.getInput();
        return PlanToFactoryRules.isSlaveMaterializable(step) && PlanToFactoryRules.copyRejectedColumn(slave) < 0
                && LogicalPlans.isResultStable(slave, context.isParallelGroupByEnabled(), null)
                && !(index == 1 && isAtMostOneRow(join.getOrderedInputs().getQuick(0).getInput()));
    }

}
