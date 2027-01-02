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
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.DomainReadPlan;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
import io.questdb.griffin.plan.logical.HashJoinAggregation;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.HorizonJoinSlave;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OrderProof;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ParquetPushdown;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ReadPlan;
import io.questdb.griffin.plan.logical.RowCopy;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationKind;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SharedReadPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.SourceReadPlan;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import java.util.Objects;

/**
 * Checks the physical choices operator planning records on plan nodes against the rules the planner and the generator
 * decide them by, including that every input a choice reads back by row id derives random access, that every input a
 * choice reads again does not compute its rows again where a copy could hold them, and that every copy of the rows of
 * a node gives what the node lacks, see {@link LogicalPlan#getOutputCopy()}. Each check returns the
 * {@link PlanVerifier} invariant the node violates, or null; under access path planning's output, {@code isPlanned},
 * every choice the generator builds the node by is recorded.
 */
final class PhysicalChoiceVerifier {
    private PhysicalChoiceVerifier() {
    }

    private static boolean areInputTimestampsDesignated(LogicalPlan plan) {
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            final LogicalPlan input = plan.inputAt(i);
            if (!isTimestampDesignated(input, input.getOutput().getTimestampColumnId())) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the keys of an ASOF, LT or HORIZON JOIN that operator planning planned, {@code isPlanned}, record the
     * lookups it decides, see {@link OperatorPlanning#lookupKeyIndex}, and every other key none, and whether the join
     * has a key check, {@code keyCheck}, exactly when it checks a key whose master column differs from the master column
     * of the key it looks up instead, see {@link JoinInput#getKeyCheck}.
     */
    private static boolean areKeyLookupsPlanned(ObjList<JoinKey> keys, OutputSchema master, boolean isPlanned, BoundExpression keyCheck) {
        boolean hasKeyCheck = false;
        for (int k = 0, n = keys.size(); k < n; k++) {
            final JoinKey key = keys.getQuick(k);
            final int lookupKeyIndex = key.getLookupKeyIndex();
            if (lookupKeyIndex != (isPlanned ? JoinOperatorPlanning.lookupKeyIndex(keys, k, master) : -1)) {
                return false;
            }
            hasKeyCheck |= lookupKeyIndex > -1 && keys.getQuick(lookupKeyIndex).getMasterColumnId() != key.getMasterColumnId();
        }
        return hasKeyCheck == (keyCheck != null);
    }

    /**
     * Whether the keys of a join step translate only symbol keys the generator can translate, see
     * {@link SymbolKeyTranslationPlanning}: each key it translates is one the join looks up, whose columns share no
     * symbol table, and pairs a SYMBOL column with a static symbol table in the master output {@code master} with one
     * in the slave output {@code slave}, and every other key the join looks up that shares one of its columns is
     * translated over the same two columns, since the sinks write each column one way.
     */
    private static boolean areSymbolKeyTranslationsSound(ObjList<JoinKey> keys, OutputSchema master, OutputSchema slave) {
        for (int k = 0, n = keys.size(); k < n; k++) {
            final JoinKey key = keys.getQuick(k);
            if (!key.isSymbolKeyTranslated()) {
                continue;
            }
            if (key.getLookupKeyIndex() != -1 || key.getMapping() == JoinKey.Mapping.SHARED_SYMBOL_TABLE
                    || !isStaticSymbol(master, key.getMasterColumnId()) || !isStaticSymbol(slave, key.getSlaveColumnId())) {
                return false;
            }
            for (int j = 0; j < n; j++) {
                final JoinKey other = keys.getQuick(j);
                final boolean isMasterShared = other.getMasterColumnId() == key.getMasterColumnId();
                if (other.getLookupKeyIndex() == -1 && (isMasterShared || other.getSlaveColumnId() == key.getSlaveColumnId())
                        && (!other.isSymbolKeyTranslated() || isMasterShared != (other.getSlaveColumnId() == key.getSlaveColumnId()))) {
                    return false;
                }
            }
        }
        return true;
    }

    private static boolean areTemporalTimestampsDesignated(JoinPlan join) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        for (int i = 1, n = ordered.size(); i < n; i++) {
            final JoinInput step = ordered.getQuick(i);
            if (step.getJoinType().isTemporal()) {
                final int masterIndex = PhysicalProperties.masterTimestampIndex(join, i);
                if (masterIndex < 0
                        || ordered.getQuick(i - 1).getOutput().getColumnId(masterIndex) != LogicalPlans.joinTimestampColumnId(join, i)
                        || !isTimestampDesignated(step.getInput(), step.getInput().getOutput().getTimestampColumnId())) {
                    return false;
                }
            }
        }
        return true;
    }

    private static boolean hasRowBound(LogicalPlan plan) {
        return PhysicalProperties.rowBoundScan(plan) != null || PhysicalProperties.rowBoundLimit(plan) < Long.MAX_VALUE;
    }

    /**
     * Whether the join step records the input it hashes as operator planning settles it, see
     * {@link JoinInput#getBuildSide}: none for a step that is not a light hash join; for an outer one the smaller input
     * at execution when its factory can hash its master, see {@link PlanToFactoryRules#isOuterMasterHashable}, and that
     * master supports random access, the slave when only the former holds, and none otherwise. An INNER step
     * whose master side is undecided records none, and one whose master a consumer fixed records
     * {@link BuildSide#FIXED_MASTER}. A step the smaller input drives hashes the slave when its master lacks
     * random access, and records an input to hash only where its master is one input, both inputs have a row bound, see
     * {@link PhysicalProperties#rowBoundScan}, and every LIMIT whose count only execution knows that bounds the other
     * input bounds it too, see {@link PhysicalProperties#hasRuntimeLimitsOf}. Where the row counts of tables give the
     * rows of both inputs, see {@link PhysicalProperties#rowCountScan}, one never holds more rows than the other, so it
     * leaves the choice to execution, {@link BuildSide#SMALLER}, only where such LIMITs differ between them. A step
     * whose slave nothing else carries hashes its master and streams the slave, see
     * {@link OperatorPlanning#isMasterBuildForced}. A step that a leading hint places hashes the input the hint has it
     * build, see {@link JoinInput#getHintedBuildSide}, its master only where no consumer reads the order of that master,
     * which any step records as an INNER one does.
     */
    private static boolean isBuildSideSettled(JoinPlan join, int position, JoinInput step, boolean isBatchEngine) {
        if (!step.isAlgorithmDecided()) {
            return true;
        }
        final BuildSide side = step.getBuildSide();
        final BuildSide hinted = step.getHintedBuildSide();
        if (hinted == BuildSide.MASTER) {
            return side == BuildSide.MASTER || side == BuildSide.FIXED_MASTER;
        }
        if (step.getAlgorithm() != JoinInput.Algorithm.LIGHT_HASH) {
            return side == null;
        }
        final boolean isMasterRandomAccess = position > 0
                && (isBatchEngine || PhysicalProperties.masterSupportsRandomAccess(join, position) == PhysicalProperties.Capability.YES);
        if (PlanToFactoryRules.isOuterMasterHashable(step)) {
            return side == (isMasterRandomAccess && hinted == null ? BuildSide.SMALLER : BuildSide.SLAVE);
        }
        if (step.getJoinType() != JoinKind.INNER || side == null) {
            return side == null;
        }
        final LogicalPlan master = join.getOrderedInputs().getQuick(0).getInput();
        final LogicalPlan slave = step.getInput();
        final boolean isBounded = position == 1 && hasRowBound(master) && hasRowBound(slave);
        return switch (side) {
            case FIXED_MASTER -> true;
            case SMALLER ->
                    hinted == null && isMasterRandomAccess && (!isBounded || PhysicalProperties.rowCountScan(master) == null
                            || PhysicalProperties.rowCountScan(slave) == null
                            || !PhysicalProperties.hasRuntimeLimitsOf(slave, master) || !PhysicalProperties.hasRuntimeLimitsOf(master, slave));
            case SLAVE ->
                    hinted != null || !isMasterRandomAccess || isBounded && PhysicalProperties.hasRuntimeLimitsOf(slave, master);
            case MASTER ->
                    hinted == null && isMasterRandomAccess && isBounded && PhysicalProperties.hasRuntimeLimitsOf(master, slave)
                            || position > 0 && JoinOperatorPlanning.isMasterBuildForced(join, position, step);
        };
    }

    /**
     * Whether the fused GROUP BY of the aggregate is one the generator builds: each orientation reads its inputs as
     * {@link #isHashJoinOrientation} checks, and the other build, when recorded, builds the probe of an INNER join one
     * of whose inputs an interval scan reads, under no gate of its own.
     */
    private static boolean isHashJoin(@Nullable HashJoinAggregation hashJoin) {
        if (hashJoin == null || !isHashJoinOrientation(hashJoin) || hashJoin.getGate() != null && !OperatorPlanning.isGate(hashJoin.getGate())) {
            return false;
        }
        final HashJoinAggregation alternate = hashJoin.getAlternate();
        return alternate == null || hashJoin.getJoinType() == JoinKind.INNER && alternate.getJoinType() == JoinKind.INNER
                && alternate.getBuildSide() != hashJoin.getBuildSide() && alternate.getBuildInput() == hashJoin.getProbeInput()
                && alternate.getProbeInput() == hashJoin.getBuildInput() && alternate.getGate() == null && alternate.getAlternate() == null
                && !hashJoin.getKeys().hasTranslatedSymbol() && isHashJoinOrientation(alternate)
                && (HashJoinAggregationPlanning.frameScan(hashJoin.getProbeInput()).isIntervalScan()
                || HashJoinAggregationPlanning.frameScan(hashJoin.getBuildInput()).isIntervalScan());
    }

    /**
     * Whether one orientation of a fused GROUP BY is one the generator builds: it builds its master or its slave, an
     * outer join builds the input it NULL-extends and alone applies an ON condition on the build, the joined rows pass
     * no gate, and the operator reads each input as {@link HashJoinAggregationPlanning#inputRead} decides.
     */
    private static boolean isHashJoinOrientation(HashJoinAggregation hashJoin) {
        final JoinKind kind = hashJoin.getJoinType();
        final boolean isMasterBuilt = hashJoin.getBuildSide() == BuildSide.MASTER;
        final boolean isBuildFixed = hashJoin.getBuildSide() != BuildSide.SMALLER
                && (kind == JoinKind.INNER || isMasterBuilt == (kind == JoinKind.RIGHT_OUTER));
        final BoundExpression postJoinFilter = hashJoin.getPostJoinFilter();
        return (kind == JoinKind.INNER || kind == JoinKind.LEFT_OUTER || kind == JoinKind.RIGHT_OUTER) && isBuildFixed
                && (kind != JoinKind.INNER || hashJoin.getBuildOnFilter() == null) && hashJoin.getKeys().size() > 0
                && (postJoinFilter == null || !OperatorPlanning.isGate(postJoinFilter))
                && hashJoin.getProbeRead() != null && hashJoin.getProbeRead() == HashJoinAggregationPlanning.inputRead(hashJoin.getProbeInput())
                && hashJoin.getBuildRead() != null && hashJoin.getBuildRead() == HashJoinAggregationPlanning.inputRead(hashJoin.getBuildInput());
    }

    /**
     * Whether the keyed ASOF step at {@code position} records the time-frame scan operator planning chooses from the
     * step's hints and the symbol key it records with the scan, see {@link OperatorPlanning#timeFrameScan}, and whether
     * the mapping recorded on the step's key maps the master's key onto that symbol key, see
     * {@link OperatorPlanning#isSymbolKeyMapped}.
     */
    private static boolean isHintedTimeFrameScan(JoinPlan join, int position, JoinInput step, JoinInput.TimeFrameScan scan) {
        final JoinInput.SymbolKey key = step.getTimeFrameKey();
        return (key == JoinInput.SymbolKey.NONE || JoinOperatorPlanning.isSymbolKeyMapped(step))
                && scan == JoinOperatorPlanning.timeFrameScan(step.getHints(), key);
    }

    private static boolean isLinear(JoinInput step) {
        return (step.getHints() & JoinInput.HINT_ASOF_LINEAR) != 0;
    }

    /**
     * Whether the window join step at {@code index} reads the page frames of the master: every step before it pads the
     * master with NULL, which keeps its page frames.
     */
    private static boolean isMasterPageFrameRead(WindowJoinPlan windowJoin, int index, boolean isPlanned) {
        return windowJoin.getNullExtension(index) == WindowJoinStep.NullExtension.NULL_PADDING
                && !isUnsatisfied(PhysicalProperties.supportsPageFrameCursor(windowJoin.getMaster()), isPlanned);
    }

    /**
     * Whether the LIMIT reads the last rows of the join under it as its application says. A MASTER_SUFFIX LIMIT reads
     * the last rows of the master scan its bounds ask for, see {@link ScanPlan#isMasterSuffixRead}, whose suffix every
     * step of the join emits in master order and rewinds over without reading its slave again, see
     * {@link PlanToFactoryRules#isSlaveReplayedOnRewind}; any other LIMIT leaves the parallel filter of a master scan
     * whose rows the join may drop to return every row.
     */
    private static boolean isMasterSuffixConsistent(LimitPlan limit) {
        final ScanPlan scan = PlanToFactoryRules.masterSuffixScan(limit);
        if (limit.getApplication() == LimitPlan.Application.MASTER_SUFFIX) {
            final JoinPlan join = PlanToFactoryRules.masterSuffixJoin(limit);
            return scan != null && scan.isMasterSuffixRead() && scan.getLimitLo() == limit.getLo() && scan.getLimitHi() == limit.getHi()
                    && scan.getCountedUnnest() == PlanToFactoryRules.countedUnnest(join, scan) && !OperatorPlanning.isMasterOrderLost(join)
                    && !PlanToFactoryRules.isSlaveReplayedOnRewind(join);
        }
        return scan == null || !scan.isMasterSuffixRead() && (scan.getFilterLimit() == null || scan.getResidualAlgorithm() == null
                || !scan.getResidualAlgorithm().isParallel() || LogicalPlans.isMasterRowPreserved(PlanToFactoryRules.masterSuffixJoin(limit)));
    }

    /**
     * Whether the parallel aggregate reads the frames its algorithm names, of its source, the master of a HORIZON JOIN
     * or the GROUP BY's base: the source's page frames, or the frames under the filter it steals from the source, as
     * {@link OperatorPlanning#hasParallelFunctions} and {@link OperatorPlanning#isParallelGroupBy} allow.
     */
    private static boolean isParallelAggregate(AggregatePlan aggregate, AggregatePlan.Algorithm algorithm, boolean isPlanned) {
        final HorizonJoinPlan horizon = PlanToFactoryRules.horizonRead(aggregate);
        final LogicalPlan source = horizon != null ? horizon.getMaster() : PlanToFactoryRules.aggregateBase(aggregate);
        if (horizon != null ? !OperatorPlanning.hasParallelFunctions(aggregate) : !OperatorPlanning.isParallelGroupBy(aggregate, source)) {
            return false;
        }
        return algorithm.isFilterStolen() ? PlanToFactoryRules.stolenFilter(source) != null
                : !isUnsatisfied(PhysicalProperties.supportsPageFrameCursor(source), isPlanned);
    }

    /**
     * Whether the condition of the pushdown at {@code condition} is one the pruner reads over a column of
     * {@code columnType}: IS [NOT] NULL without values where {@link ParquetPushdownPlanning#isNullOpPushable} allows
     * it, a BETWEEN over a timestamp range of a TIMESTAMP or DATE column, and otherwise, over a column other than a
     * LONG256, whose values the pruner cannot encode, an equality over values, a BETWEEN over two and a range
     * comparison over one.
     */
    private static boolean isPushable(ParquetPushdown pushdown, int condition, int columnType) {
        final int operation = pushdown.getOperation(condition);
        final int valueCount = pushdown.getValueCount(condition);
        if (operation == PushdownFilterCondition.OP_IS_NULL || operation == PushdownFilterCondition.OP_IS_NOT_NULL) {
            return valueCount == 0 && ParquetPushdownPlanning.isNullOpPushable(columnType, operation);
        }
        if (valueCount == ParquetPushdown.RANGE) {
            if (ColumnType.isTimestamp(columnType) || columnType == ColumnType.DATE) {
                return operation == PushdownFilterCondition.OP_BETWEEN
                        || operation == PushdownFilterCondition.OP_GE
                        || operation == PushdownFilterCondition.OP_LE;
            }
            return OptimiserPlanChecks.isExactIntegralType(columnType) && (
                    operation == PushdownFilterCondition.OP_BETWEEN
                            || operation == PushdownFilterCondition.OP_GE
                            || operation == PushdownFilterCondition.OP_LE
                            || operation == PushdownFilterCondition.OP_LT
            );
        }
        if (valueCount == ParquetPushdown.UTF8_VALUE) {
            return ColumnType.isSymbolOrStringOrVarchar(columnType) && (
                    operation == PushdownFilterCondition.OP_EQ
                            || operation == PushdownFilterCondition.OP_GE
                            || operation == PushdownFilterCondition.OP_LT
            );
        }
        return columnType != ColumnType.LONG256 && switch (operation) {
            case PushdownFilterCondition.OP_EQ -> valueCount > 0;
            case PushdownFilterCondition.OP_BETWEEN -> valueCount == 2;
            case PushdownFilterCondition.OP_LT, PushdownFilterCondition.OP_LE, PushdownFilterCondition.OP_GT,
                 PushdownFilterCondition.OP_GE -> valueCount == 1;
            default -> false;
        };
    }

    /**
     * Whether the condition of the pushdown at {@code condition} comes from the conjunct, see
     * {@link ParquetPushdownPlanning}: the conjunct reads the column of the condition and holds its values, in order.
     */
    private static boolean isPushdownConjunct(BoundExpression conjunct, ParquetPushdown pushdown, int condition) {
        int valueLo = 0;
        for (int i = 0; i < condition; i++) {
            valueLo += Math.max(pushdown.getValueCount(i), 0);
        }
        final int valueHi = valueLo + Math.max(pushdown.getValueCount(condition), 0);
        return LogicalPlans.readsColumn(conjunct, pushdown.getColumnId(condition)) && matchPushdownValues(conjunct, pushdown, valueLo, valueHi) == valueHi;
    }

    /**
     * Whether the pushdown of a node with output {@code input}, whose source holds its columns at
     * {@code sourceIndexes}, if given, records conditions the pruner reads and that come from the predicate the node
     * reads its rows under, see {@link ParquetPushdownPlanning}, or none when it pushes nothing. The conditions may be
     * fewer than the predicate allows, which prunes less. Whether the execution context enables row-group pruning is no
     * fact of the plan: the generator checks that the pushdown pushes exactly when the context enables it and the node
     * reads its rows under a predicate.
     */
    private static boolean isPushdownPlanned(ParquetPushdown pushdown, @Nullable BoundExpression predicate, OutputSchema input,
                                             @Nullable IntList sourceIndexes) {
        final int conditionCount = pushdown.getConditionCount();
        if (!pushdown.isPushed() || predicate == null) {
            return !pushdown.isPushed() && conditionCount == 0 && pushdown.valueMark() == 0
                    && pushdown.getRangeCount() == 0 && pushdown.getUtf8ValueCount() == 0;
        }
        int valueCount = 0;
        int rangeCount = 0;
        int utf8Count = 0;
        for (int i = 0; i < conditionCount; i++) {
            final int index = input.getColumnIndexById(pushdown.getColumnId(i));
            if (index < 0 || sourceIndexes != null && sourceIndexes.getQuick(index) < 0 || !isPushable(pushdown, i, input.getColumnType(index))) {
                return false;
            }
            final int count = pushdown.getValueCount(i);
            if (count == ParquetPushdown.RANGE) {
                rangeCount++;
            } else if (count == ParquetPushdown.UTF8_VALUE) {
                utf8Count++;
            } else {
                valueCount += count;
            }
        }
        return valueCount == pushdown.valueMark() && rangeCount == pushdown.getRangeCount()
                && utf8Count == pushdown.getUtf8ValueCount()
                && matchPushdownConjuncts(predicate, pushdown, 0) == conditionCount;
    }

    /**
     * Whether the input, which a consumer reads again, computes its rows again although a copy could hold them, see
     * {@link LogicalPlan#getOutputCopy()}: operator planning copies such rows unless they have a value no copy holds,
     * see {@link PlanToFactoryRules#copyRejectedColumn}. A consumer that reads them once more, {@code isReadOnceMore},
     * takes a copy that replays them under the input for one, see {@link PhysicalProperties#rewindRecomputesUncopied};
     * one that reads them again for each row of another input does not, see {@link PhysicalProperties#rewindRecomputes}.
     */
    private static boolean isRecomputedOnRewind(LogicalPlan input, boolean isReadOnceMore) {
        return (isReadOnceMore ? PhysicalProperties.rewindRecomputesUncopied(input) : PhysicalProperties.rewindRecomputes(input))
                == PhysicalProperties.Capability.YES
                && PlanToFactoryRules.copyRejectedColumn(input) < 0;
    }

    private static boolean isStaticSymbol(OutputSchema output, int columnId) {
        final int index = output.getColumnIndexById(columnId);
        return index >= 0 && output.getColumnType(index) == ColumnType.SYMBOL && output.isSymbolTableStatic(index);
    }

    /**
     * Whether the stream choice of the aggregate holds: a GROUP BY that streams is a serial or parallel GROUP BY without
     * grouping sets that streams by one of its keys that never decreases along its input rows, see
     * {@link PhysicalProperties#isAscendingKey}, and reads its rows backward only in parallel or in the batch engine;
     * any other aggregate never does.
     */
    private static boolean isStreamConsistent(AggregatePlan aggregate, AggregatePlan.Algorithm algorithm, PlanToFactoryRules.AggregateFactory factory,
                                              boolean isBatchEngine) {
        final int keyIndex = aggregate.getStreamKeyIndex();
        if (keyIndex < 0) {
            return !aggregate.isStreamBackward() && !aggregate.isStreamInputReversed();
        }
        final boolean isParallel = algorithm.isParallel();
        final boolean isEitherDirection = isParallel || isBatchEngine;
        if (factory != PlanToFactoryRules.AggregateFactory.GROUP_BY || aggregate.hasGroupingSets() || !isParallel && algorithm != AggregatePlan.Algorithm.SERIAL
                || keyIndex >= aggregate.getGroupingExpressions().size() || aggregate.isStreamBackward() && !isEitherDirection
                || aggregate.isStreamInputReversed() && (!isBatchEngine || !aggregate.isStreamBackward())) {
            return false;
        }
        return PhysicalProperties.isAscendingKey(aggregate, aggregate.getGroupingExpressions().getQuick(keyIndex), isEitherDirection, OrderProof.NONE);
    }

    private static boolean isInputLimited(LogicalPlan plan, LimitPlan limit) {
        final FilterPlan filter = (FilterPlan) LogicalPlans.skipProjects(plan);
        if (PlanToFactoryRules.isFusedFilter(filter)) {
            final ScanPlan scan = (ScanPlan) filter.getChild();
            return scan.getLimitLo() == limit.getLo() && scan.getLimitHi() == limit.getHi();
        }
        return limit.getHi() == null && filter.getLimitCount() == limit.getLo();
    }

    /**
     * Whether the ASOF join step steals the filter of its slave, whose factory under the filter serves time frames.
     */
    private static boolean isTimeFrameFilterStolen(JoinInput step, boolean isPlanned) {
        final FilterPlan filter = PlanToFactoryRules.temporalStolenFilter(step.getInput());
        return filter != null && !isUnsatisfied(PhysicalProperties.supportsLeafTimeFrameCursor(filter), isPlanned);
    }

    private static boolean isTimestampDesignated(LogicalPlan input, int columnId) {
        final int index = PhysicalProperties.timestampIndex(input);
        return index >= 0 && input.getOutput().getColumnId(index) == columnId;
    }

    /**
     * Whether a derived capability fails an input requirement: it is absent, or, once every physical choice is
     * recorded, the plan cannot confirm it.
     */
    private static boolean isUnsatisfied(PhysicalProperties.Capability capability, boolean isPlanned) {
        return capability == PhysicalProperties.Capability.NO || isPlanned && capability == PhysicalProperties.Capability.UNKNOWN;
    }

    private static boolean isWindowTimestampDesignated(WindowPlan window) {
        final LogicalPlan input = window.getChild();
        final int timestampId = input.getOutput().getTimestampColumnId();
        if (timestampId < 0) {
            return true;
        }
        for (int i = 0, n = window.getSpecs().size(); i < n; i++) {
            final IntList order = window.getSpecs().getQuick(i).getOrderByColumnIds();
            if ((window.getFunctions().getQuick(i).getFunctionFlags() & BoundExpression.DESIGNATED_TIMESTAMP) != 0
                    && order.size() > 0 && order.getQuick(0) == timestampId) {
                return isTimestampDesignated(input, timestampId);
            }
        }
        return true;
    }

    /**
     * Matches the conditions of the pushdown from {@code condition} on, in order, each with a later conjunct of the
     * predicate than the one before, see {@link #isPushdownConjunct}, and returns the first condition no conjunct
     * matched, the condition count when every one matched.
     */
    private static int matchPushdownConjuncts(BoundExpression predicate, ParquetPushdown pushdown, int condition) {
        if (condition == pushdown.getConditionCount()) {
            return condition;
        }
        if (predicate instanceof FunctionExpression call && call.isAnd()) {
            int next = condition;
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                next = matchPushdownConjuncts(call.argumentAt(i), pushdown, next);
            }
            return next;
        }
        if (!isPushdownConjunct(predicate, pushdown, condition)) {
            return condition;
        }
        int next = condition + 1;
        // Anchored prefix filters emit a lower (OP_GE) and an upper (OP_LT) UTF-8 bound from a single conjunct.
        if (next < pushdown.getConditionCount()
                && pushdown.getValueCount(condition) == ParquetPushdown.UTF8_VALUE
                && pushdown.getOperation(condition) == PushdownFilterCondition.OP_GE
                && pushdown.getValueCount(next) == ParquetPushdown.UTF8_VALUE
                && pushdown.getOperation(next) == PushdownFilterCondition.OP_LT
                && pushdown.getColumnId(next) == pushdown.getColumnId(condition)) {
            next++;
        }
        return next;
    }

    /**
     * Matches the values of the pushdown from {@code value} on, up to {@code valueHi}, with nodes of the expression,
     * depth first, and returns the first value no node matched.
     */
    private static int matchPushdownValues(@Nullable BoundExpression expression, ParquetPushdown pushdown, int value, int valueHi) {
        if (value == valueHi || expression == null) {
            return value;
        }
        if (expression == pushdown.getValue(value)) {
            return value + 1;
        }
        int next = value;
        if (expression instanceof FunctionExpression call) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                next = matchPushdownValues(call.argumentAt(i), pushdown, next, valueHi);
            }
        }
        return next;
    }

    private static String joinSteps(JoinPlan join, boolean isPlanned, boolean isBatchEngine) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        final ObjList<JoinInput> steps = ordered.size() > 0 ? ordered : join.getInputs();
        for (int i = 0, n = steps.size(); i < n; i++) {
            final String violation = joinStep(join, ordered.size() > 0 ? i : -1, steps.getQuick(i), isPlanned, isBatchEngine);
            if (violation != null) {
                return violation;
            }
        }
        return null;
    }

    private static String windowJoinSteps(WindowJoinPlan windowJoin, boolean isPlanned, boolean isBatchEngine) {
        final ObjList<WindowJoinStep> steps = windowJoin.getSteps();
        for (int i = 0, n = steps.size(); i < n; i++) {
            final String violation = windowJoinStep(windowJoin, i, steps.getQuick(i), isPlanned, isBatchEngine);
            if (violation != null) {
                return violation;
            }
        }
        return null;
    }

    /**
     * Checks how the node reads its inputs: an input whose rows its algorithm copies, see
     * {@link PlanToFactoryRules#isInputRowCopied}, has only columns a copy holds, see
     * {@link PlanToFactoryRules#copyRejectedColumn}; an input it decided to read by row id, see
     * {@link PlanToFactoryRules#inputAccess}, has random access, of its own or from its copy, but for an input of a
     * join, which the BATCH engine reads once; and one it reads again computes no rows again where a copy could
     * hold them, see {@link #isRecomputedOnRewind}. A node the generator builds into the node's factory carries no copy,
     * see {@link PlanToFactoryRules#isInlineInputCopied}.
     */
    private static String inputReads(LogicalPlan plan, boolean isPlanned, boolean isBatchEngine) {
        for (int i = 0, n = PlanToFactoryRules.accessedInputCount(plan); i < n; i++) {
            final LogicalPlan input = PlanToFactoryRules.accessedInput(plan, i);
            if (PlanToFactoryRules.isInputRowCopied(plan, i) && PlanToFactoryRules.copyRejectedColumn(input) >= 0
                    && !(isBatchEngine && plan instanceof SortPlan && PlanToFactoryRules.isBatchRecordCopy(input))) {
                return PlanVerifier.INPUT_COPY;
            }
            final PlanToFactoryRules.InputAccess access = PlanToFactoryRules.inputAccess(plan, i);
            switch (access) {
                case BY_ROW_ID -> {
                    // the batch engine reads the rows of a DISTINCT and of every input of a join once
                    if (!(isBatchEngine && (plan instanceof DistinctPlan || plan instanceof JoinPlan || plan instanceof HorizonJoinPlan
                            || PlanToFactoryRules.horizonRead(plan) != null))
                            && isUnsatisfied(PhysicalProperties.supportsRandomAccess(input), isPlanned)) {
                        return PlanVerifier.INPUT_RANDOM_ACCESS;
                    }
                }
                case REREAD, REWOUND -> {
                    if (isRecomputedOnRewind(input, access == PlanToFactoryRules.InputAccess.REREAD)) {
                        return PlanVerifier.INPUT_RECOMPUTED;
                    }
                }
                case MAYBE_BY_ROW_ID, ONCE -> {
                }
            }
        }
        return PlanToFactoryRules.isInlineInputCopied(plan) ? PlanVerifier.OUTPUT_COPY : null;
    }

    /**
     * Checks the copy of the node's rows its consumer reads, see {@link LogicalPlan#getOutputCopy()}: the copy holds
     * every column of the node and gives what the node lacks. A copy outside the join budget stands in for the map of a
     * hash GROUP BY: it gives row ids to a node that lacks random access because a stream GROUP BY under it does, or
     * replays the rows of a node whose rewind computes them again, with row ids for a consumer that reads them again
     * for each row of another input or passes their row ids on; one within it caches the rows of a slave a nested
     * loop reads again whose rewind computes them again, such as a join or a filter, see
     * {@link PlanToFactoryRules#isRewindRecomputingRows}, or gives row ids to a node without random access. A shared
     * copy serves shared cursors to the source reads of a node that serves none, see {@link #sourceRead}.
     */
    private static String outputCopy(LogicalPlan plan) {
        final RowCopy copy = plan.getOutputCopy();
        if (copy == null) {
            return null;
        }
        final boolean isNeeded = switch (copy) {
            case REPLAY ->
                    PhysicalProperties.rewindRecomputesUncopiedWithoutCopy(plan) == PhysicalProperties.Capability.YES;
            case RANDOM_ACCESS ->
                    PhysicalProperties.isRandomAccessLostToStreamWithoutCopy(plan) == PhysicalProperties.Capability.YES
                            || PhysicalProperties.rewindRecomputesWithoutCopy(plan) == PhysicalProperties.Capability.YES;
            case RANDOM_ACCESS_IN_BATCHES ->
                    PhysicalProperties.isRandomAccessLostToStreamWithoutCopy(plan) == PhysicalProperties.Capability.YES;
            case JOIN_CACHE -> PlanToFactoryRules.isRewindRecomputingRows(plan);
            case JOIN_RANDOM_ACCESS ->
                    PhysicalProperties.supportsRandomAccessWithoutCopy(plan) == PhysicalProperties.Capability.NO;
            case SHARED ->
                    PhysicalProperties.supportsSharedCursorsWithoutCopy(plan) == PhysicalProperties.Capability.NO;
        };
        return isNeeded && PlanToFactoryRules.copyRejectedColumn(plan) < 0 ? null : PlanVerifier.OUTPUT_COPY;
    }

    static String aggregate(AggregatePlan aggregate, boolean isPlanned, boolean isBatchEngine) {
        if (aggregate.hasGroupingSets() && aggregate.getSharedConsumerCount() > 0) {
            return PlanVerifier.GROUPING_SET_SHARED;
        }
        if (aggregate.getTimestampColumnId() >= 0 && SampleByLowering.isCursor(aggregate)) {
            return PlanVerifier.SAMPLE_BY_SHAPE;
        }
        final AggregatePlan.Algorithm algorithm = aggregate.getAlgorithm();
        final PlanToFactoryRules.AggregateFactory factory = aggregate.getFactory();
        if (factory == null) {
            return isPlanned ? PlanVerifier.CHOICE_UNPLANNED : null;
        }
        if (factory != PlanToFactoryRules.derivedAggregateFactory(aggregate)) {
            return PlanVerifier.AGGREGATE_ALGORITHM;
        }
        final boolean isHorizon = factory == PlanToFactoryRules.AggregateFactory.HORIZON;
        final boolean hasChoice = isHorizon || factory == PlanToFactoryRules.AggregateFactory.GROUP_BY;
        if (algorithm == null) {
            return isPlanned && hasChoice ? PlanVerifier.CHOICE_UNPLANNED : null;
        }
        final boolean isValid = hasChoice && switch (algorithm) {
            case HASH_JOIN -> !isHorizon && isHashJoin(aggregate.getHashJoin());
            case VECTORISED -> !isHorizon && PlanToFactoryRules.hasVectorShape(aggregate);
            case PARALLEL, PARALLEL_STOLEN_FILTER -> isParallelAggregate(aggregate, algorithm, isPlanned);
            case SERIAL -> true;
        };
        if (!isValid) {
            return PlanVerifier.AGGREGATE_ALGORITHM;
        }
        return isStreamConsistent(aggregate, algorithm, factory, isBatchEngine) ? null : PlanVerifier.AGGREGATE_STREAM;
    }

    /**
     * The invariant that a physical choice operator planning records on the node breaks, or null: the choices of the node
     * and of the parts it owns, and the timestamps and the order they read from its inputs.
     */
    static String check(LogicalPlan plan, boolean isPlanned, boolean isBatchEngine) {
        final String copy = outputCopy(plan);
        if (copy != null) {
            return copy;
        }
        final String violation = switch (plan) {
            case AggregatePlan aggregate -> aggregate(aggregate, isPlanned, isBatchEngine);
            case DistinctPlan distinct -> distinct(distinct, isPlanned);
            case DomainReadPlan read -> domainRead(read, isPlanned);
            case FillPlan fill -> fill(fill, isPlanned);
            case FilterPlan filter -> filter(filter, isPlanned);
            case HorizonJoinPlan horizon -> horizon(horizon, isPlanned, isBatchEngine);
            case JoinPlan join -> joinSteps(join, isPlanned, isBatchEngine);
            case LatestByPlan latest -> latestBy(latest, isPlanned);
            case LimitPlan limit -> limit(limit, isPlanned);
            case SampleByPlan sample -> sampleBy(sample, isPlanned);
            case ScanPlan scan -> scan(scan, isPlanned);
            case SetOperationPlan operation -> setOperation(operation, isPlanned);
            case SharedReadPlan read -> sharedRead(read, isPlanned, isBatchEngine);
            case SortPlan sort -> sort(sort, isPlanned, isBatchEngine);
            case SourceReadPlan read -> sourceRead(read, isPlanned);
            case WindowJoinPlan windowJoin -> windowJoinSteps(windowJoin, isPlanned, isBatchEngine);
            case WindowPlan window -> window(window, isPlanned);
            case FunctionSourcePlan _, GuardedReadPlan _, ProjectPlan _ -> null;
        };
        if (violation != null) {
            return violation;
        }
        final String inputRead = inputReads(plan, isPlanned, isBatchEngine);
        if (inputRead != null) {
            return inputRead;
        }
        final String timestampRead = timestampReads(plan, isPlanned);
        return timestampRead == null && plan instanceof WindowPlan window ? windowOrder(window, isBatchEngine) : timestampRead;
    }

    /**
     * Checks the algorithm operator planning records for the DISTINCT, see {@link DistinctPlan.Algorithm}: the
     * time-series one over an input that keeps the rows of each designated timestamp together, see
     * {@link PhysicalProperties#isTimeSeriesInput}, whose random access {@link #inputReads} checks, and the hash one
     * where the input lacks either.
     */
    static String distinct(DistinctPlan distinct, boolean isPlanned) {
        final DistinctPlan.Algorithm algorithm = distinct.getAlgorithm();
        if (algorithm == null) {
            return isPlanned ? PlanVerifier.CHOICE_UNPLANNED : null;
        }
        final LogicalPlan input = distinct.getChild();
        if (PhysicalProperties.timestampIndex(input) == PhysicalProperties.UNKNOWN_TIMESTAMP) {
            return null;
        }
        final boolean isTimeSeriesInput = PhysicalProperties.isTimeSeriesInput(distinct, OrderProof.NONE);
        final boolean isValid = switch (algorithm) {
            case TIME_SERIES -> isTimeSeriesInput;
            case HASH ->
                    !isTimeSeriesInput || PhysicalProperties.supportsRandomAccess(input) != PhysicalProperties.Capability.YES;
        };
        return isValid ? null : PlanVerifier.DISTINCT_ALGORITHM;
    }

    /**
     * Checks how a domain read reads its producer: through a shared cursor exactly when the producer's GROUP BY serves
     * them, else by building the producer's plan again, which only a producer that holds nothing the generator builds
     * once allows, see {@link LogicalPlans#holdsOnceBuiltNode}: building it again consumes no shared id and registers no
     * decorrelation domain twice.
     */
    static String domainRead(DomainReadPlan read, boolean isPlanned) {
        final ReadPlan.Algorithm algorithm = read.getAlgorithm();
        if (algorithm == null) {
            return isPlanned ? PlanVerifier.CHOICE_UNPLANNED : null;
        }
        final AggregatePlan producer = read.getProducer();
        final boolean isServed = PhysicalProperties.supportsSharedCursors(producer) == PhysicalProperties.Capability.YES;
        final boolean isValid = switch (algorithm) {
            case SHARED -> isServed;
            case REGENERATED -> !isServed && !LogicalPlans.holdsOnceBuiltNode(producer.getChild());
        };
        return isValid ? null : PlanVerifier.DOMAIN_READ_ALGORITHM;
    }

    /**
     * Checks the algorithm operator planning records for a fill: it reads the rows of a SAMPLE BY cursor exactly where
     * its input is one that fills no bucket, reads the buckets in the order its input delivers only where the plan
     * proves that order, and records how it sorts them, by row id of its input or by copies of its rows, exactly where
     * it sorts them; {@link #inputReads} checks what each read needs of the input.
     */
    static String fill(FillPlan fill, boolean isPlanned) {
        final FillPlan.Algorithm algorithm = fill.getAlgorithm();
        if (algorithm == null) {
            return isPlanned ? PlanVerifier.CHOICE_UNPLANNED : null;
        }
        final int inputTimestampIndex = PhysicalProperties.timestampIndex(fill.getChild());
        final SortPlan.Algorithm sortAlgorithm = fill.getSortAlgorithm();
        if ((algorithm == FillPlan.Algorithm.SAMPLE_BY_ROWS) != OperatorPlanning.isSampleByRowsFill(fill)
                || (algorithm == FillPlan.Algorithm.SORTED) != (sortAlgorithm != null)
                || sortAlgorithm != null && sortAlgorithm != SortPlan.Algorithm.LIGHT && sortAlgorithm != SortPlan.Algorithm.MATERIALIZED) {
            return PlanVerifier.FILL_ALGORITHM;
        }
        if (inputTimestampIndex == PhysicalProperties.UNKNOWN_TIMESTAMP) {
            return null;
        }
        final boolean isValid = algorithm == FillPlan.Algorithm.SAMPLE_BY_ROWS
                ? inputTimestampIndex == fill.derivedTimestampIndex()
                : algorithm != FillPlan.Algorithm.INPUT_ORDER || PhysicalProperties.isFillBucketOrdered(fill, OrderProof.NONE);
        return isValid ? null : PlanVerifier.FILL_ALGORITHM;
    }

    /**
     * Checks the algorithm operator planning records for a filter that is not fused into the scan under it, and that
     * it records the filter as one the JIT may compile, see {@link FilterPlan#isJitEligible}, only where it runs the
     * filter in parallel.
     */
    static String filter(FilterPlan filter, boolean isPlanned) {
        final boolean isFused = PlanToFactoryRules.isFusedFilter(filter);
        final FilterPlan.Algorithm algorithm = filter.getAlgorithm();
        if (algorithm == null && isPlanned && !isFused) {
            return PlanVerifier.CHOICE_UNPLANNED;
        }
        if (filter.isJitEligible() && algorithm != FilterPlan.Algorithm.PARALLEL) {
            return PlanVerifier.FILTER_ALGORITHM;
        }
        if (filter.getChild() instanceof FunctionSourcePlan source
                && !isPushdownPlanned(source.getPushdown(), filter.getPredicate(), source.getOutput(), source.getSourceColumnIndexes())) {
            return PlanVerifier.PARQUET_PUSHDOWN;
        }
        if (algorithm == null) {
            return null;
        }
        if (isFused) {
            return PlanVerifier.FILTER_ALGORITHM;
        }
        final FilterPlan.Algorithm folded = OperatorPlanning.foldedAlgorithm(filter.getPredicate(), true);
        return folded != null ? algorithm != folded ? PlanVerifier.FILTER_ALGORITHM : null
                : !algorithm.isFiltering() || (algorithm == FilterPlan.Algorithm.WINDOW_KEEP_FLAG) != PlanToFactoryRules.isWindowKeepFlag(filter)
                  ? PlanVerifier.FILTER_ALGORITHM : null;
    }

    /**
     * Checks the slaves of a HORIZON JOIN, whose rows it matches through time-frame cursors once planned, except in the
     * BATCH engine, and how it reads its master: a fused aggregate records no choice on the join, a projection records the
     * one the master serves, see {@link OperatorPlanning}.
     */
    static String horizon(HorizonJoinPlan horizon, boolean isPlanned, boolean isBatchEngine) {
        for (int i = 0, n = horizon.getSlaves().size(); i < n; i++) {
            final HorizonJoinSlave slave = horizon.getSlaves().getQuick(i);
            if (!areKeyLookupsPlanned(slave.getKeys(), horizon.getMaster().getOutput(), isPlanned, slave.getKeyCheck())) {
                return PlanVerifier.JOIN_KEY_LOOKUP;
            }
            if (!areSymbolKeyTranslationsSound(slave.getKeys(), horizon.getMaster().getOutput(), slave.getInput().getOutput())) {
                return PlanVerifier.JOIN_KEY_TRANSLATION;
            }
        }
        for (int i = 0, n = horizon.getSlaves().size(); isPlanned && !isBatchEngine && i < n; i++) {
            if (isUnsatisfied(PhysicalProperties.supportsHorizonSlaveTimeFrameCursor(horizon.getSlaves().getQuick(i).getInput()), true)) {
                return PlanVerifier.HORIZON_SLAVE_TIME_FRAME;
            }
        }
        final HorizonJoinPlan.Algorithm algorithm = horizon.getAlgorithm();
        if (horizon.getConsumer() == HorizonJoinPlan.Consumer.AGGREGATE) {
            return algorithm == null ? null : PlanVerifier.HORIZON_ALGORITHM;
        }
        if (algorithm == null) {
            return isPlanned ? PlanVerifier.CHOICE_UNPLANNED : null;
        }
        final LogicalPlan master = horizon.getMaster();
        final boolean isValid = switch (algorithm) {
            case SERIAL -> true;
            case PARALLEL, PARALLEL_STOLEN_FILTER -> (PlanToFactoryRules.isHorizonWithinSlotCap(horizon)
                    || PhysicalProperties.supportsRandomAccess(master) != PhysicalProperties.Capability.YES)
                    && (!algorithm.isFilterStolen()
                    ? !isUnsatisfied(PhysicalProperties.supportsPageFrameCursor(master), isPlanned)
                    : PlanToFactoryRules.stolenFilter(master) != null);
        };
        return isValid ? null : PlanVerifier.HORIZON_ALGORITHM;
    }

    /**
     * Whether the step records the memo keys of its match filter that {@link PlanToFactoryRules#isMatchMemoized} gives
     * it, see {@link JoinInput#getMemoKeyColumnIds}, under the parallel GROUP BY setting operator planning ran under,
     * which the verifier does not know: a step memoized with parallel GROUP BY enabled, the stricter setting, is
     * memoized with it disabled too.
     */
    private static boolean isMemoPlanned(JoinPlan join, int position, JoinInput step) {
        final IntList keys = step.getMemoKeyColumnIds();
        if (keys.size() == 0) {
            return !PlanToFactoryRules.isMatchMemoized(join, position, true);
        }
        return PlanToFactoryRules.isMatchMemoized(join, position, false)
                && memoKeyOrder(step.getMatchFilter(), join.getOrderedInputs().getQuick(position - 1).getOutput(), keys, 0) == keys.size();
    }

    /**
     * How many of the memo keys {@code keys} the master columns {@code expression} reads, each once, in the order the
     * expression first reads them, see {@link PlanToFactoryRules#memoKeyColumnIds}, account for, from {@code matched}
     * that earlier expressions account for; -1 when the expression reads a master column out of that order.
     */
    private static int memoKeyOrder(BoundExpression expression, OutputSchema master, IntList keys, int matched) {
        if (expression instanceof ColumnExpression column) {
            final int columnId = column.getColumnId();
            if (master.getColumnIndexById(columnId) < 0 || keys.indexOf(columnId, 0, matched) >= 0) {
                return matched;
            }
            return matched < keys.size() && keys.getQuick(matched) == columnId ? matched + 1 : -1;
        }
        if (expression instanceof FunctionExpression call) {
            for (int i = 0, n = call.getArgumentCount(); i < n && matched >= 0; i++) {
                matched = memoKeyOrder(call.argumentAt(i), master, keys, matched);
            }
        }
        return matched;
    }

    /**
     * Whether the step records the NULL key gate {@link PlanToFactoryRules#nullKeyGateStep} finds, see
     * {@link JoinInput#getNullKeyGate}, over a gate step whose input is a filtered scan, see
     * {@link io.questdb.griffin.plan.logical.LogicalPlans#isScanShaped}, under the parallel GROUP BY setting operator
     * planning ran under, which the
     * verifier does not know: a gate step found with parallel GROUP BY enabled, the stricter setting, is found with it
     * disabled too. A gate filters the input of its step as a filter does, and only a parallel filter may run the JIT.
     * {@code keyTableReads} are the key table reads the rule gives the step, see {@link PlanToFactoryRules#keyTableReads}.
     */
    private static boolean isNullKeyGatePlanned(JoinPlan join, int position, JoinInput step, int keyTableReads) {
        final JoinInput gateStep = step.getNullKeyGateStep();
        final JoinInput strictGateStep = PlanToFactoryRules.nullKeyGateStep(join, position, keyTableReads, true);
        if (gateStep == null) {
            return step.getNullKeyGate() == null && step.getNullKeyGateAlgorithm() == null && !step.isNullKeyGateJitEligible()
                    && strictGateStep == null;
        }
        final FilterPlan.Algorithm algorithm = step.getNullKeyGateAlgorithm();
        return step.getNullKeyGate() != null && algorithm != null
                && (gateStep == strictGateStep || gateStep == PlanToFactoryRules.nullKeyGateStep(join, position, keyTableReads, false))
                && (algorithm == FilterPlan.Algorithm.PARALLEL || algorithm == FilterPlan.Algorithm.SERIAL || algorithm.isFolded())
                && (!step.isNullKeyGateJitEligible() || algorithm == FilterPlan.Algorithm.PARALLEL);
    }

    /**
     * Checks the join step at ordered position {@code position}, -1 for a step of a join without an order.
     */
    static String joinStep(JoinPlan join, int position, JoinInput step, boolean isPlanned, boolean isBatchEngine) {
        if (isPlanned && position > 0 && !step.isAlgorithmDecided()) {
            return PlanVerifier.CHOICE_UNPLANNED;
        }
        if (isPlanned && step.getKeyFilter() != null) {
            return PlanVerifier.JOIN_KEY_FILTER;
        }
        final JoinInput.Algorithm algorithm = step.getAlgorithm();
        if (algorithm == null) {
            return null;
        }
        final JoinKind joinType = step.getJoinType();
        final boolean isValid = switch (algorithm) {
            case UNNEST -> joinType == JoinKind.UNNEST;
            case TEMPORAL, FULL_FAT_TEMPORAL -> joinType == JoinKind.ASOF || joinType == JoinKind.LT;
            case TEMPORAL_TIME_FRAME ->
                    !isLinear(step) && (joinType == JoinKind.ASOF || joinType == JoinKind.LT && position > 0
                            && !LogicalPlans.isKeyedTemporalJoin(step, join.getOrderedInputs().getQuick(position - 1).getOutput(),
                            PhysicalProperties.masterTimestampIndex(join, position), PhysicalProperties.timestampIndex(step.getInput())))
                            && !isUnsatisfied(PhysicalProperties.supportsTimeFrameCursor(step.getInput()), isPlanned);
            case TEMPORAL_STOLEN_FILTER ->
                    joinType == JoinKind.ASOF && !isLinear(step) && isTimeFrameFilterStolen(step, isPlanned);
            case SPLICE -> joinType == JoinKind.SPLICE;
            case MARKOUT -> position > 0 && PhysicalProperties.isMarkoutEligible(join, position, step, OrderProof.NONE);
            case NESTED_LOOP -> step.isNestedLoop();
            case HASH, LIGHT_HASH -> joinType.isRelational() && step.isKeyed();
        };
        if (!isValid) {
            return PlanVerifier.JOIN_ALGORITHM;
        }
        if (position > 0 && !areKeyLookupsPlanned(step.getKeys(), join.getOrderedInputs().getQuick(position - 1).getOutput(),
                joinType == JoinKind.ASOF || joinType == JoinKind.LT, step.getKeyCheck())) {
            return PlanVerifier.JOIN_KEY_LOOKUP;
        }
        if (position > 0 && step.getKeys().size() > 0 && !areSymbolKeyTranslationsSound(step.getKeys(), join.getOrderedInputs().getQuick(position - 1).getOutput(),
                step.getInput().getOutput())) {
            return PlanVerifier.JOIN_KEY_TRANSLATION;
        }
        if ((step.getNullKeyCheck() != null) != PlanToFactoryRules.isMasterNullKeyChecked(step)
                || (step.getSlaveNullKeyCheck() != null) != PlanToFactoryRules.isSlaveNullKeyChecked(step)) {
            return PlanVerifier.JOIN_NULL_KEY_CHECK;
        }
        if (step.getMatchFilter() != (PlanToFactoryRules.isOnResidualFiltered(step) ? null : step.getOnResidual())) {
            return PlanVerifier.JOIN_MATCH_FILTER;
        }
        if (step.getNullKeyMatch() != PlanToFactoryRules.nullKeyMatch(step)) {
            return PlanVerifier.JOIN_NULL_KEY_MATCH;
        }
        if (position > 0 && step.isAlgorithmDecided() && step.getMatchFilterScope() != PlanToFactoryRules.matchFilterScope(join, position)) {
            return PlanVerifier.JOIN_MATCH_FILTER_SCOPE;
        }
        if (step.getFilterAlgorithm() != JoinOperatorPlanning.joinFilterAlgorithm(step)) {
            return PlanVerifier.FILTER_ALGORITHM;
        }
        if (algorithm == JoinInput.Algorithm.FULL_FAT_TEMPORAL && PlanToFactoryRules.fullFatTemporalRejectedColumn(step) >= 0) {
            return PlanVerifier.JOIN_SLAVE_VALUE_TYPE;
        }
        final RowCopy slaveCopy = step.getInput() != null ? step.getInput().getOutputCopy() : null;
        if (slaveCopy != null && (PlanToFactoryRules.isSlaveEmptied(step)
                || slaveCopy == RowCopy.JOIN_CACHE && !PlanToFactoryRules.isSlaveMaterializable(step))) {
            return PlanVerifier.OUTPUT_COPY;
        }
        final RowCopy masterCopy = step.getMasterCopy();
        // only a SPLICE step after the second input reads its master, a join without random access, by a copy
        if (masterCopy != null && (masterCopy != RowCopy.JOIN_RANDOM_ACCESS || algorithm != JoinInput.Algorithm.SPLICE || position < 2
                || PlanToFactoryRules.masterCopyRejectedColumn(join, position) >= 0)) {
            return PlanVerifier.OUTPUT_COPY;
        }
        final JoinInput.TimeFrameScan scan = step.getTimeFrameScan();
        final boolean hasScanChoice = algorithm == JoinInput.Algorithm.TEMPORAL_TIME_FRAME && joinType == JoinKind.ASOF && position > 0
                && LogicalPlans.isKeyedTemporalJoin(step, join.getOrderedInputs().getQuick(position - 1).getOutput(),
                PhysicalProperties.masterTimestampIndex(join, position), PhysicalProperties.timestampIndex(step.getInput()));
        if (scan == null && isPlanned && hasScanChoice) {
            return PlanVerifier.CHOICE_UNPLANNED;
        }
        if (scan != null && (!hasScanChoice || !isHintedTimeFrameScan(join, position, step, scan))) {
            return PlanVerifier.JOIN_ALGORITHM;
        }
        if (!isBuildSideSettled(join, position, step, isBatchEngine)) {
            return PlanVerifier.JOIN_BUILD_SIDE;
        }
        // the join of the batch engine reads neither the key table of a later step nor a gate
        final int keyTablePosition = position > 0 && !isBatchEngine ? PlanToFactoryRules.keyTableStepPosition(join, position) : -1;
        if (step.getKeyTableStep() != (keyTablePosition < 0 ? null : join.getOrderedInputs().getQuick(keyTablePosition))) {
            return PlanVerifier.JOIN_KEY_TABLE;
        }
        final int keyTableReads = keyTablePosition < 0 ? 0 : PlanToFactoryRules.keyTableReads(join, position, keyTablePosition);
        if (step.getKeyTableReads() != keyTableReads) {
            return PlanVerifier.JOIN_KEY_TABLE_READS;
        }
        if (isBatchEngine ? step.getNullKeyGateStep() != null : !isNullKeyGatePlanned(join, position, step, keyTableReads)) {
            return PlanVerifier.JOIN_NULL_KEY_GATE;
        }
        if (step.isAlgorithmDecided() && step.getDeferredNullKeyBatchRows() != 0
                && (step.getDeferredNullKeyBatchRows() < 0 || step.getDeferredNullKeyBatchRows() > PlanToFactoryRules.MAX_DEFERRED_NULL_KEY_BATCH_ROWS
                || !PlanToFactoryRules.isNullKeyMatchDeferrable(join, position))) {
            return PlanVerifier.JOIN_NULL_KEY_DEFERRAL;
        }
        if (step.isAlgorithmDecided() && !isMemoPlanned(join, position, step)) {
            return PlanVerifier.JOIN_MEMO_KEYS;
        }
        // The first step reads the first input, an input of the join, see PlanToFactoryRules.inputAccess.
        return position > 1 && !isBatchEngine && PlanToFactoryRules.isMasterReadByRowId(step)
                && isUnsatisfied(PhysicalProperties.masterSupportsRandomAccess(join, position), isPlanned)
                ? PlanVerifier.INPUT_RANDOM_ACCESS : null;
    }

    /**
     * Checks the selections that keep the designated timestamp of their input, see
     * {@link ProjectPlan#isInputTimestampKept}, the node reads, or the node itself at the root of the plan: a sort reads
     * one exactly where its algorithm and keys let it, see {@link PlanToFactoryRules#isSortInputTimestampKept}, as the
     * timestamp of the factory any other consumer reads, or the statement at the root, would change what it reads.
     */
    static String keptInputTimestamps(LogicalPlan plan, boolean isRoot) {
        if (isRoot && plan instanceof ProjectPlan project && project.isInputTimestampKept()) {
            return PlanVerifier.PROJECT_TIMESTAMP_KEPT;
        }
        if (plan instanceof SortPlan sort) {
            return sort.getChild() instanceof ProjectPlan project && project.isInputTimestampKept() != PlanToFactoryRules.isSortInputTimestampKept(sort)
                    ? PlanVerifier.PROJECT_TIMESTAMP_KEPT : null;
        }
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            if (plan.inputAt(i) instanceof ProjectPlan project && project.isInputTimestampKept()) {
                return PlanVerifier.PROJECT_TIMESTAMP_KEPT;
            }
        }
        return null;
    }

    /**
     * Checks the algorithm operator planning records for a LATEST BY that does not scan a table: the ascending one,
     * which takes the last row of each key as its latest, over an input whose ascending timestamp order the plan
     * proves, see {@link PhysicalProperties#isAscendingLatestBy}; the one that reads its input again over an input
     * that yields the same values again, see {@link LogicalPlans#isRewindStable}, unless no copy holds its rows.
     */
    static String latestBy(LatestByPlan latest, boolean isPlanned) {
        final LatestByPlan.Algorithm algorithm = latest.getAlgorithm();
        final boolean isScanned = LogicalPlans.latestByScan(latest) != null;
        if (algorithm != null && isScanned) {
            return PlanVerifier.LATEST_BY_ALGORITHM;
        }
        if (algorithm == null) {
            return isPlanned && !isScanned ? PlanVerifier.CHOICE_UNPLANNED : null;
        }
        if (algorithm == LatestByPlan.Algorithm.MATERIALIZED && !LogicalPlans.isRewindStable(latest.getChild())
                && PlanToFactoryRules.copyRejectedColumn(latest.getChild()) < 0) {
            return PlanVerifier.LATEST_BY_REREAD;
        }
        return algorithm == LatestByPlan.Algorithm.ASCENDING_LIGHT && !PhysicalProperties.isAscendingLatestBy(latest, OrderProof.NONE)
                ? PlanVerifier.LATEST_BY_ORDER : null;
    }

    static String limit(LimitPlan limit, boolean isPlanned) {
        final LimitPlan.Application application = limit.getApplication();
        if (application == null) {
            return isPlanned ? PlanVerifier.CHOICE_UNPLANNED : null;
        }
        final JoinInput deferred = PlanToFactoryRules.deferredNullKeyStep(limit);
        if (deferred != null && deferred.getDeferredNullKeyBatchRows() != PlanToFactoryRules.limitedNullKeyBatchRows(limit, PlanToFactoryRules.MAX_DEFERRED_NULL_KEY_BATCH_ROWS)) {
            return PlanVerifier.JOIN_NULL_KEY_DEFERRAL;
        }
        final LogicalPlan limited = limit.getChild();
        final SortPlan sort = LogicalPlans.hasSortUnderStableProjects(limited) ? (SortPlan) LogicalPlans.skipProjects(limited) : null;
        final boolean isInput = OperatorPlanning.isInputLimit(sort != null ? sort.getChild() : limited);
        if ((application == LimitPlan.Application.INPUT) != isInput || isInput && !isInputLimited(sort != null ? sort.getChild() : limited, limit)
                || !isMasterSuffixConsistent(limit)) {
            return PlanVerifier.LIMIT_APPLICATION;
        }
        final SortPlan.Algorithm algorithm = sort != null ? sort.getAlgorithm() : null;
        if ((application == LimitPlan.Application.SORT) != (algorithm != null && algorithm.isBounded())) {
            return PlanVerifier.LIMIT_APPLICATION;
        }
        if (sort == null || application != LimitPlan.Application.SORT) {
            return null;
        }
        if (algorithm.isRowCopied()) {
            return PhysicalProperties.supportsRandomAccess(sort.getChild()) == PhysicalProperties.Capability.YES
                    || algorithm == SortPlan.Algorithm.PRESORTED_COPIED_LIMITED && (!PhysicalProperties.isCopiedPresorted(sort, OrderProof.NONE)
                    || sort.isScanAgainstOrder() != PhysicalProperties.isScanAgainstOrder(sort))
                    ? PlanVerifier.LIMIT_APPLICATION : null;
        }
        return algorithm == SortPlan.Algorithm.PRESORTED_LIMITED && !PhysicalProperties.isTimestampOrdered(sort, OrderProof.NONE)
                || algorithm.isTopK() && !OperatorPlanning.isTopKCount(limit.getLo(), limit.getHi())
                ? PlanVerifier.LIMIT_APPLICATION : null;
    }

    static String sampleBy(SampleByPlan sample, boolean isPlanned) {
        if (!SampleByLowering.isCursor(sample)) {
            return PlanVerifier.SAMPLE_BY_SHAPE;
        }
        final SampleByPlan.Algorithm algorithm = sample.getAlgorithm();
        if (algorithm == null) {
            return isPlanned ? PlanVerifier.CHOICE_UNPLANNED : null;
        }
        final boolean isValid = (algorithm == SampleByPlan.Algorithm.INTERPOLATE) == OperatorPlanning.isLinearFill(sample)
                && (sample.getPreAggregation() == null || algorithm == SampleByPlan.Algorithm.INTERPOLATE && isPreAggregationValid(sample, isPlanned))
                && switch (algorithm) {
            case INTERPOLATE -> true;
            case FIRST_LAST_INDEX ->
                    OperatorPlanning.firstLastIndexScan(sample, PlanToFactoryRules.sampleByBase(sample)) != null;
            case FILL_NONE -> sample.isFillNone();
            case FILL_VALUE -> !sample.isFillNone();
        };
        return isValid ? null : PlanVerifier.SAMPLE_BY_ALGORITHM;
    }

    /**
     * Whether the stream GROUP BY under the interpolating SAMPLE BY may aggregate its buckets, see
     * {@link SampleByPlan#getPreAggregation()}: the SAMPLE BY binds the bucket, every aggregate keeps a fixed-size state
     * whole in its map value and is stable within the execution, and a parallel one has parallel functions over page
     * frames or the filter it steals.
     */
    private static boolean isPreAggregationValid(SampleByPlan sample, boolean isPlanned) {
        final BoundExpression bucket = sample.getBucket();
        if (bucket == null) {
            return false;
        }
        final int required = BoundExpression.SELF_CONTAINED_STATE | BoundExpression.STABLE_WITHIN_EXECUTION | BoundExpression.SCALAR_STATE;
        final ObjList<FunctionExpression> aggregates = sample.getAggregates();
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            if ((aggregates.getQuick(i).getFunctionFlags() & required) != required) {
                return false;
            }
        }
        final LogicalPlan base = PlanToFactoryRules.sampleByBase(sample);
        return switch (sample.getPreAggregation()) {
            case SERIAL -> true;
            case PARALLEL ->
                    OperatorPlanning.hasParallelFunctions(sample) && (bucket.getFunctionFlags() & BoundExpression.NO_PARALLELISM) == 0
                            && !isUnsatisfied(PhysicalProperties.supportsPageFrameCursor(base), isPlanned);
            case PARALLEL_STOLEN_FILTER ->
                    OperatorPlanning.hasParallelFunctions(sample) && (bucket.getFunctionFlags() & BoundExpression.NO_PARALLELISM) == 0
                            && PlanToFactoryRules.stolenFilter(base) != null;
            case HASH_JOIN, VECTORISED -> false;
        };
    }

    static String scan(ScanPlan scan, boolean isPlanned) {
        final ScanPlan.AccessPath accessPath = scan.getAccessPath();
        if (accessPath == null) {
            return isPlanned ? PlanVerifier.ACCESS_PATH_UNPLANNED : null;
        }
        if (scan.getIndexRead() != ScanPlan.IndexRead.NONE && scan.getIndexColumnId() < 0) {
            return PlanVerifier.ACCESS_PATH;
        }
        final boolean hasChoice = OperatorPlanning.hasResidualFilterChoice(scan);
        final FilterPlan.Algorithm algorithm = scan.getResidualAlgorithm();
        if (algorithm == null && isPlanned && hasChoice) {
            return PlanVerifier.CHOICE_UNPLANNED;
        }
        if (scan.isResidualJitEligible() && !OperatorPlanning.isJitResidualShape(scan) && !OperatorPlanning.isJitLatestByResidualShape(scan)) {
            return PlanVerifier.FILTER_ALGORITHM;
        }
        if (!isPushdownPlanned(scan.getPushdown(), PlanToFactoryRules.pushdownPredicate(scan), scan.getOutput(), null)) {
            return PlanVerifier.PARQUET_PUSHDOWN;
        }
        if (algorithm == null) {
            return null;
        }
        final FilterPlan.Algorithm folded = accessPath == ScanPlan.AccessPath.PAGE_FRAMES ? OperatorPlanning.foldedAlgorithm(scan.getResidual(), true) : null;
        return !hasChoice || (folded != null ? algorithm != folded : !algorithm.isFiltering() || algorithm == FilterPlan.Algorithm.WINDOW_KEEP_FLAG)
                ? PlanVerifier.FILTER_ALGORITHM : null;
    }

    /**
     * Checks the merge operator planning records for a set operation: only a UNION ALL merges its branches, by the
     * column {@link PhysicalProperties#mergeColumnIndex} names, in the order the plan proves its left branch emits, see
     * {@link PhysicalProperties#orderOf}, and its right branch too, unless the merge sorts that branch, which only a merge
     * does and only where {@link OperatorPlanning#isRightBranchSortable} allows, by row id or by copies of the rows.
     */
    static String setOperation(SetOperationPlan operation, boolean isPlanned) {
        final SortPlan.Algorithm rightSort = operation.getRightBranchSort();
        if ((operation.isMerged() || rightSort != null) && operation.getOperation() != SetOperationKind.UNION_ALL
                || rightSort != null && rightSort != SortPlan.Algorithm.LIGHT && rightSort != SortPlan.Algorithm.MATERIALIZED
                || rightSort == null && operation.isEncoded()) {
            return PlanVerifier.SET_OPERATION_MERGE;
        }
        if (!operation.isMerged()) {
            return rightSort != null ? PlanVerifier.SET_OPERATION_MERGE_ORDER : null;
        }
        final int orderIndex = PhysicalProperties.mergeColumnIndex(operation);
        if (orderIndex < 0) {
            return PlanVerifier.SET_OPERATION_MERGE_ORDER;
        }
        final PhysicalProperties.ScanDirection requested = PhysicalProperties.ScanDirection.of(operation.getRequestedOrderDirection());
        final boolean isRightRead = rightSort != null ? OperatorPlanning.isRightBranchSortable(operation, orderIndex)
                : PhysicalProperties.orderOf(operation.getRight(), orderIndex) == requested;
        return isRightRead && PhysicalProperties.orderOf(operation.getLeft(), orderIndex) == requested
                ? null : PlanVerifier.SET_OPERATION_MERGE_ORDER;
    }

    /**
     * Checks how a shared read reads the plan that the query holds twice: from the rows that the batch engine computes once.
     */
    static String sharedRead(SharedReadPlan read, boolean isPlanned, boolean isBatchEngine) {
        final ReadPlan.Algorithm algorithm = read.getAlgorithm();
        if (algorithm == null) {
            return isPlanned ? PlanVerifier.CHOICE_UNPLANNED : null;
        }
        return algorithm == ReadPlan.Algorithm.SHARED && isBatchEngine ? null : PlanVerifier.SHARED_READ_ALGORITHM;
    }

    /**
     * Checks the algorithm operator planning records for a sort: one that builds no sort is the one the input delivers,
     * see {@link PhysicalProperties#deliveredSortAlgorithm}, which declares the sort's designated timestamp only for a
     * consumer that requires it; one that moves NULLs compares encoded keys, see {@link SortPlan#getNullPlacement}, and
     * is no long top-K; a bounded one sorts under a LIMIT, and the filtered parallel top-K steals a filter.
     */
    static String sort(SortPlan sort, boolean isPlanned, boolean isBatchEngine) {
        final SortPlan.Algorithm algorithm = sort.getAlgorithm();
        if (algorithm == null) {
            return isPlanned ? PlanVerifier.CHOICE_UNPLANNED : null;
        }
        return algorithm.isInputOrder() && algorithm != PhysicalProperties.deliveredSortAlgorithm(sort,
                algorithm == SortPlan.Algorithm.TIMESTAMP_DECLARATION, isBatchEngine, OrderProof.NONE)
                || sort.hasNullPlacement() && (algorithm == SortPlan.Algorithm.LONG_TOP_K || !sort.isEncoded())
                || algorithm.isBounded() && !sort.isLimited()
                || algorithm.isFilterStolen() && PlanToFactoryRules.stolenFilter(PlanToFactoryRules.parallelTopKSource(sort)) == null
                ? PlanVerifier.SORT_ALGORITHM : null;
    }

    /**
     * Checks how a source read reads its source: through a shared cursor exactly when the source's factory serves them,
     * its own or that of a copy of its rows, see {@link RowCopy#SHARED}; else by building the source's plan again,
     * which only the shape operator planning recorded for the read allows, see
     * {@link SourceReadPlan.Shape#isRebuilt()}, of a plan the generator may build again for it, see
     * {@link LogicalPlans#isRebuildableForSourceRead}.
     */
    static String sourceRead(SourceReadPlan read, boolean isPlanned) {
        final ReadPlan.Algorithm algorithm = read.getAlgorithm();
        if (algorithm == null) {
            return isPlanned ? PlanVerifier.CHOICE_UNPLANNED : null;
        }
        final LogicalPlan input = read.getSource().getInput();
        final LogicalPlan head = read.getSharedHead();
        final boolean isValid = switch (algorithm) {
            case SHARED ->
                    PhysicalProperties.supportsSharedCursors(input) == PhysicalProperties.Capability.YES && head == null;
            case REGENERATED ->
                    read.getShape().isRebuilt() && LogicalPlans.isRebuildableForSourceRead(input) && (head == null
                            || head == PhysicalProperties.sharedHead(input) && Objects.requireNonNull(LogicalPlans.leadingOperation(input)).isHeadShared());
        };
        return isValid ? null : PlanVerifier.SOURCE_READ_ALGORITHM;
    }

    /**
     * Checks a consumer that reads the designated timestamp of its input against the factory of the input once every
     * master side is decided: the input must still designate the timestamp the consumer bound. The consumers are a
     * SAMPLE BY over its input's designated timestamp, the master and the slave of each temporal join step, the master
     * and the slaves of a horizon or window join, and a window whose function relies on its ordering by the input's
     * designated timestamp.
     */
    static String timestampReads(LogicalPlan plan, boolean isPlanned) {
        if (!isPlanned) {
            return null;
        }
        final boolean isBound = switch (plan) {
            case SampleByPlan sample ->
                    !sample.isTimestampRequired() || isTimestampDesignated(sample.getChild(), sample.getTimestampColumnId());
            case JoinPlan join -> areTemporalTimestampsDesignated(join);
            case HorizonJoinPlan _, WindowJoinPlan _ -> areInputTimestampsDesignated(plan);
            case WindowPlan window -> isWindowTimestampDesignated(window);
            case AggregatePlan _, DistinctPlan _, DomainReadPlan _, FillPlan _, FilterPlan _, FunctionSourcePlan _,
                 GuardedReadPlan _, LatestByPlan _, LimitPlan _, ProjectPlan _, ScanPlan _, SetOperationPlan _,
                 SharedReadPlan _, SortPlan _, SourceReadPlan _ -> true;
        };
        return isBound ? null : PlanVerifier.TIMESTAMP_READ;
    }

    static String window(WindowPlan window, boolean isPlanned) {
        final WindowPlan.Algorithm algorithm = window.getAlgorithm();
        if (algorithm == null) {
            return isPlanned ? PlanVerifier.CHOICE_UNPLANNED : null;
        }
        boolean isStreamed = true;
        for (int i = 0, n = window.getSpecs().size(); i < n; i++) {
            isStreamed &= OperatorPlanning.isStreamedWindow(window.getSpecs().getQuick(i), window.getFunctions().getQuick(i));
        }
        return (algorithm == WindowPlan.Algorithm.STREAMING) != isStreamed
                || algorithm == WindowPlan.Algorithm.CACHED_LIGHT && !OperatorPlanning.isCachedLightShape(window)
                ? PlanVerifier.WINDOW_ALGORITHM : null;
    }

    static String windowJoinStep(WindowJoinPlan windowJoin, int index, WindowJoinStep step, boolean isPlanned, boolean isBatchEngine) {
        final WindowJoinStep.NullExtension nullExtension = step.getNullExtension();
        final WindowJoinStep.Algorithm algorithm = step.getAlgorithm();
        if (algorithm == null) {
            return isPlanned && nullExtension == WindowJoinStep.NullExtension.NONE ? PlanVerifier.CHOICE_UNPLANNED : null;
        }
        final boolean isValid = nullExtension == WindowJoinStep.NullExtension.NONE
                && step.isVectorized() == JoinOperatorPlanning.isWindowJoinVectorized(step)
                && switch (algorithm) {
            case PARALLEL_STOLEN_FILTER ->
                    index == 0 && PlanToFactoryRules.stolenFilter(windowJoin.getMaster()) != null && JoinOperatorPlanning.isParallelWindowJoinStep(step);
            case PARALLEL ->
                    isMasterPageFrameRead(windowJoin, index, isPlanned) && JoinOperatorPlanning.isParallelWindowJoinStep(step);
            case SERIAL ->
                    isBatchEngine || !isUnsatisfied(PhysicalProperties.supportsTimeFrameCursor(step.getSlave()), isPlanned);
        };
        return isValid ? null : PlanVerifier.WINDOW_JOIN_ALGORITHM;
    }

    /**
     * Checks the order a window that operator planning planned reads from its input once every master side is decided,
     * after {@link #timestampReads}: each function whose order planning records as delivered, see
     * {@link WindowSpec#isOrderDelivered}, reads it from the input.
     */
    static String windowOrder(WindowPlan window, boolean isBatchEngine) {
        if (window.getAlgorithm() == null) {
            return null;
        }
        final LogicalPlan input = window.getChild();
        final boolean isAdviceDelivered = PhysicalProperties.isOrderAdviceDelivered(input, OrderProof.NONE);
        for (int i = 0, n = window.getSpecs().size(); i < n; i++) {
            final WindowSpec spec = window.getSpecs().getQuick(i);
            if (spec.isOrderDelivered() && (!isBatchEngine && !spec.isLegacyOrderDelivered()
                    || !(isAdviceDelivered && spec.isOrderedByQueryOrder(window.getQueryOrder())
                    || PhysicalProperties.isTimestampKeyOrdered(input, spec, isBatchEngine, OrderProof.NONE)
                    || isBatchEngine && PhysicalProperties.isWindowOrdered(input, spec, OrderProof.NONE)))) {
                return PlanVerifier.WINDOW_ORDER;
            }
        }
        return null;
    }
}
