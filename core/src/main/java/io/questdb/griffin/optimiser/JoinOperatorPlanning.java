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
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.TableAccessInfo;
import io.questdb.cairo.sql.TableRowCountProbe;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.SqlHints;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.BuildSideRule;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.DomainReadPlan;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.HorizonJoinSlave;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinNullExtension;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OrderProof;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SharedReadPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.SourceReadPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Decides for {@link OperatorPlanning} how the generator implements relational joins, time-series joins (ASOF, LT,
 * SPLICE), WINDOW JOINs and HORIZON JOINs: the algorithm, build side, key mappings, key lookups, time-frame scan and
 * post-join filter of each step, and settles undecided light-hash build sides once order-dependent consumers above
 * have pinned the steps they rely on.
 */
final class JoinOperatorPlanning implements Mutable {
    private final BoundExpressionRewriter.ConjunctSplit conjunctSplit = new BoundExpressionRewriter.ConjunctSplit();
    private final OptimiserContext context;
    private final BoundExpressionRewriter.ConjunctTest keepResidualConjunct;
    private final IntHashSet keyColumnIds = new IntHashSet();
    private final SymbolKeyTranslationPlanning keyTranslations = new SymbolKeyTranslationPlanning();
    private final IntList outerLightInputIndexes = new IntList();
    private final ObjList<JoinPlan> outerLightJoins = new ObjList<>();
    private final ObjList<JoinInput> outerLightSteps = new ObjList<>();
    private final OrderProof proof;
    // The outer hash join steps NULL-extended by their ON residual, whose key table and NULL key gate settleJoinSteps()
    // plans once the build sides of the later steps are settled.
    private final IntList residualInputIndexes = new IntList();
    private final ObjList<JoinPlan> residualJoins = new ObjList<>();
    private final ObjList<JoinInput> residualSteps = new ObjList<>();
    private final RowCopyPlanning rowCopyPlanning;
    private final BoundExpressionRewriter.ConjunctTest slaveConjuncts = this::isSlaveConjunct;
    // The slave column a slave filter reads in place of each column its conjuncts may read: that of a key of the step for a
    // master column, and the column itself for a slave one, which slaveConjunctReads adds.
    private final IntIntHashMap slaveColumnIds = new IntIntHashMap();
    private final IntList undecidedInputIndexes = new IntList();
    private final ObjList<JoinPlan> undecidedJoins = new ObjList<>();
    private final ObjList<JoinInput> undecidedSteps = new ObjList<>();
    // The conjuncts that are keys of the window join step at hand, and the columns that each equates.
    private final ObjList<BoundExpression> windowKeyConjuncts = new ObjList<>();
    private final ExpressionVisitor windowKeyFinder = this::findWindowJoinKey;
    private final IntList windowMasterKeyColumnIds = new IntList();
    private final IntList windowSlaveKeyColumnIds = new IntList();
    private boolean hasSlaveGate;
    private boolean isSlaveConjunctLeading;
    private boolean isSlaveGateMoved;
    private OutputSchema slaveFilterOutput;
    private final ExpressionVisitor slaveConjunctReads = expression -> {
        if (expression instanceof ColumnExpression column) {
            final int columnId = column.getColumnId();
            if (slaveFilterOutput.getColumnIndexById(columnId) >= 0) {
                slaveColumnIds.put(columnId, columnId);
            }
            return slaveColumnIds.keyIndex(columnId) < 0 ? TreeWalk.CONTINUE : TreeWalk.STOP;
        }
        return expression instanceof CursorExpression ? TreeWalk.STOP : TreeWalk.CONTINUE;
    };
    // The id of the column columnSource() stopped at, in the plan it returned.
    private int sourceColumnId;
    // The window join step whose keys planWindowJoinKeys() looks for, and the join it belongs to.
    private WindowJoinPlan windowJoin;
    private WindowJoinStep windowJoinStep;

    JoinOperatorPlanning(OptimiserContext context, RowCopyPlanning rowCopyPlanning, OrderProof proof) {
        this.context = context;
        this.rowCopyPlanning = rowCopyPlanning;
        this.proof = proof;
        this.keepResidualConjunct = conjunct -> !windowKeyConjuncts.contains(conjunct) && LogicalPlans.constantTruth(conjunct) != 1;
    }

    @Override
    public void clear() {
        keyColumnIds.clear();
        slaveFilterOutput = null;
        slaveColumnIds.clear();
        clearWindowJoinKeys();
        undecidedInputIndexes.clear();
        undecidedJoins.clear();
        undecidedSteps.clear();
        outerLightInputIndexes.clear();
        outerLightJoins.clear();
        outerLightSteps.clear();
        residualInputIndexes.clear();
        residualJoins.clear();
        residualSteps.clear();
    }

    /**
     * True when the INNER hash join step at {@code inputIndex} hashes its master and streams its slave, see
     * {@link BuildSide#MASTER}, as no other hash join carries the slave: the slave has a column no copy holds, see
     * {@link PlanToFactoryRules#copyRejectedColumn}, and finds no random access, see
     * {@link RowCopyPlanning#isRandomAccessible}, while its master does, see {@link #isMasterRandomAccessible}.
     */
    static boolean isMasterBuildForced(JoinPlan join, int inputIndex, JoinInput step) {
        final LogicalPlan slave = step.getInput();
        return step.getJoinType() == JoinKind.INNER && PlanToFactoryRules.copyRejectedColumn(slave) >= 0
                && !RowCopyPlanning.isRandomAccessible(slave) && isMasterRandomAccessible(join, inputIndex);
    }

    /**
     * True when a join step at {@code inputIndex} that reads its master, the first {@code inputIndex} ordered inputs,
     * by row id finds random access: the master has it, or, for the first step, a copy gives it to the first input,
     * see {@link RowCopyPlanning#copyStepInputs}.
     */
    static boolean isMasterRandomAccessible(JoinPlan join, int inputIndex) {
        return PhysicalProperties.masterSupportsRandomAccess(join, inputIndex) == PhysicalProperties.Capability.YES
                || inputIndex == 1 && RowCopyPlanning.isRandomAccessCopyable(join.getOrderedInputs().getQuick(0).getInput());
    }

    /**
     * True when the window join step runs in parallel once it reads the master's page frames: its aggregate functions
     * support parallelism and its slave serves concurrent time frames.
     */
    static boolean isParallelWindowJoinStep(WindowJoinStep step) {
        return !OperatorPlanning.hasNoParallelism(step.getAggregates())
                && OperatorPlanning.isKnownYes(PhysicalProperties.supportsConcurrentTimeFrameCursor(step.getSlave()));
    }

    /**
     * Whether the generator maps the master's value of the single key the ASOF join step looks up onto the symbol table
     * of the slave, as {@link JoinKey.Mapping#isSlaveSymbolKey} records it for the step's key.
     */
    static boolean isSymbolKeyMapped(JoinInput step) {
        return JoinKey.lookupKeyCount(step.getKeys()) == 1 && step.getKeys().getQuick(0).getMapping().isSlaveSymbolKey();
    }

    static boolean isWindowJoinSlaveOnly(BoundExpression expression, OutputSchema scope, int splitIndex) {
        if (expression instanceof ColumnExpression column) {
            return scope.getColumnIndexById(column.getColumnId()) >= splitIndex;
        }
        if (expression instanceof FunctionExpression call) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                if (!isWindowJoinSlaveOnly(call.argumentAt(i), scope, splitIndex)) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * Whether the window join step computes its aggregates in batches over contiguous slave column buffers: no residual
     * filter remains, the step computes at least one aggregate, and every aggregate supports batch computation and
     * reads only slave columns.
     */
    static boolean isWindowJoinVectorized(WindowJoinStep step) {
        if (step.getResidualFilter() != null) {
            return false;
        }
        final ObjList<FunctionExpression> aggregates = step.getAggregates();
        if (aggregates.size() == 0) {
            return false;
        }
        final OutputSchema scope = step.getScope();
        final int splitIndex = scope.getColumnCount() - step.getSlave().getOutput().getColumnCount();
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            final FunctionExpression aggregate = aggregates.getQuick(i);
            if ((aggregate.getFunctionFlags() & BoundExpression.BATCH_COMPUTATION) == 0
                    || !isWindowJoinSlaveOnly(aggregate, scope, splitIndex)) {
                return false;
            }
        }
        return true;
    }

    /**
     * How the generator applies the filter over the rows the join step joins, see {@link JoinInput#getFilterAlgorithm}:
     * on one thread, after folding a constant as {@link PlanToFactoryRules#isPostJoinFilterFolded} decides, or gating a
     * runtime constant; null when the step has no such filter.
     */
    static FilterPlan.Algorithm joinFilterAlgorithm(JoinInput step) {
        final BoundExpression filter = step.getJoinedRowFilter();
        if (filter == null) {
            return null;
        }
        final FilterPlan.Algorithm folded = OperatorPlanning.foldedAlgorithm(filter, PlanToFactoryRules.isPostJoinFilterFolded(step, filter));
        return folded != null ? folded : FilterPlan.Algorithm.SERIAL;
    }

    /**
     * Keeps a choice to hash {@code built}, bounded by {@code builtRows} rows, and probe it with {@code probe}, which the
     * choice takes to hold {@code probeRows} rows: the row count of the table {@code probeScan} reads, capped by the
     * LIMITs of constant bounds along the way, see {@link PhysicalProperties#rowBoundLimit}, and 0 when no table gives
     * them, {@code probeScan} null. The choice holds while the hashed input holds at most twice the rows of the other
     * one. The scan whose table bounds the hashed input, see {@link PhysicalProperties#rowBoundScan}, and
     * {@code probeScan} keep the row counts that guarantee it: the probed one at least half its rows and at least the
     * square root of half the product of the two, and the hashed one at most twice that, so it may grow to at least the
     * rows of the probed one. A cursor open past them compiles the statement again, and a compile at the same row
     * counts keeps them. Inputs whose rows one table gives record none when the LIMITs of the hashed one allow no more
     * rows than those of the other, as its row bound then never exceeds the other's. A fused GROUP BY over a hash join
     * keeps its choice this way, as its choice shapes the factory, and so does a stream GROUP BY, which reads the order
     * the choice gives a light hash join; any other light hash join makes its choice again at each cursor open, see
     * {@link BuildSideRule}.
     */
    static void keepBuildSide(LogicalPlan built, long builtRows, LogicalPlan probe, @Nullable ScanPlan probeScan, long probeRows) {
        final ScanPlan builtScan = PhysicalProperties.rowBoundScan(built);
        final long builtLimit = PhysicalProperties.rowBoundLimit(built);
        if (builtScan != null && probeScan != null && builtScan.getTableToken().equals(probeScan.getTableToken())
                && builtLimit <= PhysicalProperties.rowBoundLimit(probe)) {
            return;
        }
        final long minProbeRows = Math.max((long) Math.ceil(Math.sqrt((double) builtRows * probeRows / 2)), (probeRows + 1) / 2);
        final long maxBuiltRows = 2 * minProbeRows;
        if (builtScan != null && builtLimit > maxBuiltRows) {
            builtScan.keepRowCountWithin(0, maxBuiltRows);
        }
        if (probeScan != null) {
            probeScan.keepRowCountWithin(minProbeRows, Long.MAX_VALUE);
        }
    }

    /**
     * The index of the key an ASOF, LT or HORIZON JOIN looks up instead of the key at {@code keyIndex}, whose index it
     * records as the key's {@link JoinKey#getLookupKeyIndex}, or -1 when it looks that key up: the first earlier key it
     * looks up on the same slave column, when the two keys match only where the equality of their master columns holds,
     * see {@link LogicalPlans#isKeyEqualityType}. The join then looks up one key per slave column and answers a master
     * row whose columns differ with no slave row, as the keys it no longer looks up would. {@code master} is the output
     * the master columns of the keys come from; the earlier keys hold their decision.
     */
    static int lookupKeyIndex(ObjList<JoinKey> keys, int keyIndex, OutputSchema master) {
        final JoinKey key = keys.getQuick(keyIndex);
        final int masterType = master.getColumnType(master.getColumnIndexById(key.getMasterColumnId()));
        for (int i = 0; i < keyIndex; i++) {
            final JoinKey lookup = keys.getQuick(i);
            if (lookup.getLookupKeyIndex() == -1 && lookup.getSlaveColumnId() == key.getSlaveColumnId()
                    && LogicalPlans.isKeyEqualityType(master.getColumnType(master.getColumnIndexById(lookup.getMasterColumnId())), masterType)) {
                return i;
            }
        }
        return -1;
    }

    /**
     * How a keyed ASOF join step with the {@code hints}, which navigates the time frames of its slave, finds the slave
     * row of each master row, given what the slave exposes of its single symbol key, see {@link #singleSymbolKey}: the
     * dense scan the {@code asof_dense} hint asks for, of the single symbol key when the step joins on one; over a
     * single symbol key, the index scan the {@code asof_index} hint asks for when the slave's key column has an index,
     * else the memoized scan the {@code asof_memoized} hints ask for; the fast scan otherwise.
     */
    static JoinInput.TimeFrameScan timeFrameScan(int hints, JoinInput.SymbolKey key) {
        if ((hints & JoinInput.HINT_ASOF_DENSE) != 0) {
            return key == JoinInput.SymbolKey.NONE ? JoinInput.TimeFrameScan.DENSE : JoinInput.TimeFrameScan.DENSE_SINGLE_SYMBOL;
        }
        if (key == JoinInput.SymbolKey.NONE) {
            return JoinInput.TimeFrameScan.FAST;
        }
        if ((hints & JoinInput.HINT_ASOF_INDEX) != 0 && key == JoinInput.SymbolKey.INDEXED_STATIC) {
            return JoinInput.TimeFrameScan.INDEXED;
        }
        if ((hints & JoinInput.HINT_ASOF_MEMOIZED_DRIVEBY) != 0) {
            return JoinInput.TimeFrameScan.MEMOIZED_DRIVEBY;
        }
        return (hints & JoinInput.HINT_ASOF_MEMOIZED) != 0 ? JoinInput.TimeFrameScan.MEMOIZED : JoinInput.TimeFrameScan.FAST;
    }

    /**
     * What a factory that computes column {@code columnId} of the plan exposes of its symbol table: the one the plan
     * records for it, without an index.
     */
    private static JoinInput.SymbolKey computedSymbolKey(LogicalPlan plan, int columnId) {
        final OutputSchema output = plan.getOutput();
        return output.isSymbolTableStatic(output.getColumnIndexById(columnId)) ? JoinInput.SymbolKey.STATIC : JoinInput.SymbolKey.NONE;
    }

    /**
     * True when a join key of the step has another type on the master than on the slave.
     */
    private static boolean hasMixedKeyTypes(OutputSchema master, JoinInput step) {
        final OutputSchema slave = step.getInput().getOutput();
        for (int i = 0, n = step.getKeys().size(); i < n; i++) {
            final JoinKey key = step.getKeys().getQuick(i);
            if (master.getColumnType(master.getColumnIndexById(key.getMasterColumnId()))
                    != slave.getColumnType(slave.getColumnIndexById(key.getSlaveColumnId()))) {
                return true;
            }
        }
        return false;
    }

    /**
     * True when the factory of the projection selects columns of its input: a selection, or the projection over a
     * window join.
     */
    private static boolean isColumnSelection(ProjectPlan project) {
        return switch (PlanToFactoryRules.projectionFactory(project)) {
            case SELECTION, WINDOW_JOIN -> true;
            case WINDOW, VIRTUAL -> false;
        };
    }

    /**
     * True when the temporal join step at {@code inputIndex} of the join's ordered inputs matches on keys, see
     * {@link PlanToFactoryRules#isKeyedTemporalJoin}.
     */
    private static boolean isKeyedTemporalStep(JoinPlan join, int inputIndex, JoinInput step) {
        return PlanToFactoryRules.isKeyedTemporalJoin(step, join.getOrderedInputs().getQuick(inputIndex - 1).getOutput(),
                PhysicalProperties.masterTimestampIndex(join, inputIndex), OperatorPlanning.timestampIndex(step.getInput()));
    }

    /**
     * True when an ASOF join steals the filter of its slave, read directly or through the selection the generator
     * builds the slave from.
     */
    private static boolean isStolenTemporalFilter(LogicalPlan slave) {
        final FilterPlan filter = PlanToFactoryRules.temporalStolenFilter(slave);
        return filter != null && OperatorPlanning.isStolenFilter(filter, OperatorPlanning.FilterConsumer.TEMPORAL_JOIN);
    }

    /**
     * The probe the scan reports its table's row count to at each cursor open when a rule {@code isObserved}, else one no
     * scan reports to; null for no scan.
     */
    private static @Nullable TableRowCountProbe rowCountProbe(@Nullable ScanPlan scan, boolean isObserved) {
        if (scan == null) {
            return null;
        }
        return isObserved ? scan.observeRowCount() : new TableRowCountProbe();
    }

    /**
     * Rejects the full-fat temporal join step whose map value cannot hold a slave column, see
     * {@link PlanToFactoryRules#fullFatTemporalRejectedColumn}.
     */
    private static void validateFullFatTemporalSlave(JoinInput step) throws SqlException {
        final int rejectedIndex = PlanToFactoryRules.fullFatTemporalRejectedColumn(step);
        if (rejectedIndex >= 0) {
            throw SqlException.position(step.getPosition()).put("right side column '")
                    .put(PlanToFactoryRules.factoryColumnName(step.getInput(), rejectedIndex)).put("' is of unsupported type");
        }
    }

    /**
     * Leaves the input that the step at {@code inputIndex} hashes to {@link #settleJoinSteps}.
     */
    private void addUndecidedStep(JoinPlan join, int inputIndex, JoinInput step) {
        undecidedSteps.add(step);
        undecidedJoins.add(join);
        undecidedInputIndexes.add(inputIndex);
    }

    private boolean isMasterHashable(JoinPlan join, int inputIndex) {
        return context.isBatch()
                || PhysicalProperties.masterSupportsRandomAccess(join, inputIndex) == PhysicalProperties.Capability.YES;
    }

    /**
     * The rule that picks the input the light INNER hash join step at {@code inputIndex} hashes from the row counts of the
     * tables that bound its two inputs; null when its master, the first {@code inputIndex} ordered inputs, joins several
     * inputs or lacks the random access a hashed master needs, or when an input has no row bound. The scans report the
     * row counts of their tables to the rule at each cursor open when it {@code isObserved}.
     */
    private @Nullable BuildSideRule buildSideRule(JoinPlan join, int inputIndex, JoinInput step, boolean isObserved) {
        if (inputIndex != 1 || !isMasterHashable(join, inputIndex)) {
            return null;
        }
        final LogicalPlan master = join.getOrderedInputs().getQuick(0).getInput();
        final LogicalPlan slave = step.getInput();
        final ScanPlan masterScan = PhysicalProperties.rowBoundScan(master);
        final ScanPlan slaveScan = PhysicalProperties.rowBoundScan(slave);
        final long masterLimit = PhysicalProperties.rowBoundLimit(master);
        final long slaveLimit = PhysicalProperties.rowBoundLimit(slave);
        if (masterScan == null && masterLimit == Long.MAX_VALUE || slaveScan == null && slaveLimit == Long.MAX_VALUE) {
            return null;
        }
        return new BuildSideRule(
                rowCountProbe(masterScan, isObserved),
                masterLimit,
                PhysicalProperties.rowCountScan(master) != null,
                PhysicalProperties.hasRuntimeLimitsOf(master, slave),
                rowCountProbe(slaveScan, isObserved),
                slaveLimit,
                PhysicalProperties.rowCountScan(slave) != null,
                PhysicalProperties.hasRuntimeLimitsOf(slave, master)
        );
    }

    /**
     * The plan whose factory reads or computes column {@code columnId} of {@code plan}: down the factories that pass the
     * column on from their input, filters, guarded reads, sorts, LIMITs, LATEST BYs, single-input joins, selections and the master
     * columns of window joins, to the scan that reads it from its table or the plan that computes it. Leaves the id of
     * the column in that plan in {@link #sourceColumnId}.
     */
    private LogicalPlan columnSource(LogicalPlan plan, int columnId) {
        while (true) {
            switch (plan) {
                case FilterPlan filter -> plan = filter.getChild();
                case GuardedReadPlan read -> plan = read.getOpen();
                case SortPlan sort -> plan = sort.getChild();
                case LimitPlan limit -> plan = limit.getChild();
                case LatestByPlan latest -> plan = latest.getChild();
                case JoinPlan join when join.getOrderedInputs().size() == 1 ->
                        plan = join.getOrderedInputs().getQuick(0).getInput();
                case ProjectPlan project when isColumnSelection(project) -> {
                    final ColumnExpression passed = LogicalPlans.passedColumn(project, columnId);
                    assert passed != null;
                    columnId = passed.getColumnId();
                    plan = project.getChild();
                }
                case WindowJoinPlan windowJoin -> {
                    if (windowJoin.getMaster().getOutput().getColumnIndexById(columnId) < 0) {
                        sourceColumnId = columnId;
                        return plan;
                    }
                    plan = windowJoin.getMaster();
                }
                case AggregatePlan _, DistinctPlan _, DomainReadPlan _, FunctionSourcePlan _, HorizonJoinPlan _,
                     JoinPlan _, ProjectPlan _, SampleByPlan _, ScanPlan _, SetOperationPlan _, SharedReadPlan _,
                     SourceReadPlan _, WindowPlan _, FillPlan _ -> {
                    sourceColumnId = columnId;
                    return plan;
                }
            }
        }
    }

    /**
     * How the generator reads the master of the HORIZON JOIN: in parallel over its page frames, or over the frames
     * under a filter it steals from the master, when the functions of its consumer support parallelism and a
     * projection over a master with random access stays {@link PlanToFactoryRules#isHorizonWithinSlotCap within the
     * slot cap}; by row id otherwise, from a copy of a master whose random access a stream GROUP BY lost, see
     * {@link RowCopyPlanning#copyInput}. Any other master without random access fails, except in the BATCH engine, which
     * reads the rows of a master once.
     */
    private HorizonJoinPlan.Algorithm horizonAlgorithm(HorizonJoinPlan horizon, boolean hasParallelFunctions) throws SqlException {
        final LogicalPlan master = horizon.getMaster();
        final boolean isRandomAccess = RowCopyPlanning.isRandomAccessible(master);
        HorizonJoinPlan.Algorithm algorithm = HorizonJoinPlan.Algorithm.SERIAL;
        if (isParallelHorizon(horizon, hasParallelFunctions, isRandomAccess)) {
            if (OperatorPlanning.isPageFrameSource(master)) {
                algorithm = HorizonJoinPlan.Algorithm.PARALLEL;
            } else if (OperatorPlanning.isStolenFilter(master, OperatorPlanning.FilterConsumer.FRAME_REDUCER)) {
                algorithm = HorizonJoinPlan.Algorithm.PARALLEL_STOLEN_FILTER;
            }
        }
        if (algorithm == HorizonJoinPlan.Algorithm.SERIAL && !isRandomAccess && !context.isBatch()) {
            throw SqlException.$(horizon.getSlaves().getQuick(0).getPosition(), "left-hand side of HORIZON JOIN can only be a table with an optional filter");
        }
        return algorithm;
    }

    /**
     * True when every step {@code proof} relies on hashes its slave, in the order of its master, even when no consumer
     * pins it, see {@link #unpinnedBuildSide}, so reading that order costs no join the smaller hash. A step that would
     * hash its master fails the test, and so does one that leaves the choice to execution, unless its master is the
     * first ordered input and {@code isMasterSizeless}: a scan whose cursor reports no row count, as one of an interval
     * does, so the cursors of the join hash the slave too, see {@link BuildSide#smaller}, until the row counts of the
     * tables prove the master the smaller input, which {@link #keepBuildSides} keeps from happening unseen.
     */
    boolean isBuildSideKept(OrderProof proof, boolean isMasterSizeless) {
        final ObjList<JoinInput> steps = proof.getSteps();
        for (int i = 0, n = steps.size(); i < n; i++) {
            final JoinInput step = steps.getQuick(i);
            final int index = undecidedSteps.indexOf(step);
            assert index > -1 : "order proof holds a step operator planning does not settle";
            final JoinPlan join = undecidedJoins.getQuick(index);
            final int inputIndex = undecidedInputIndexes.getQuick(index);
            final BuildSide buildSide = unpinnedBuildSide(join, inputIndex, step, buildSideRule(join, inputIndex, step, false));
            // isMasterSizeless tells of the first ordered input alone: a later step that leaves its choice to execution,
            // as one over a master that an earlier step folded to no rows does, fails the test
            if (buildSide != BuildSide.SLAVE && (buildSide != BuildSide.SMALLER || !isMasterSizeless || inputIndex != 1)) {
                return false;
            }
        }
        return true;
    }

    /**
     * True when the HORIZON JOIN reads the page frames of its master, or the frames under a filter it steals from the
     * master, in parallel once the master offers them, see {@link #horizonAlgorithm}: its slaves serve the concurrent
     * time frames its workers read.
     */
    boolean isParallelHorizon(HorizonJoinPlan horizon, boolean hasParallelFunctions, boolean isRandomAccessMaster) {
        if (!context.isParallelHorizonJoinEnabled() || !hasParallelFunctions
                || horizon.getConsumer() != HorizonJoinPlan.Consumer.AGGREGATE && isRandomAccessMaster && !PlanToFactoryRules.isHorizonWithinSlotCap(horizon)) {
            return false;
        }
        final ObjList<HorizonJoinSlave> slaves = horizon.getSlaves();
        for (int i = 0, n = slaves.size(); i < n; i++) {
            if (!OperatorPlanning.isKnownYes(PhysicalProperties.supportsHorizonSlaveConcurrentTimeFrameCursor(slaves.getQuick(i).getInput()))) {
                return false;
            }
        }
        return true;
    }

    private void clearWindowJoinKeys() {
        windowJoin = null;
        windowJoinStep = null;
        windowKeyConjuncts.clear();
        windowMasterKeyColumnIds.clear();
        windowSlaveKeyColumnIds.clear();
    }

    /**
     * True when column {@code masterId} of {@code master} and column {@code slaveId} of {@code slave} pass on the same
     * column of the same table, see {@link #columnSource}, whose symbol table both factories then read.
     */
    private boolean isSameTableColumn(LogicalPlan master, int masterId, LogicalPlan slave, int slaveId) {
        if (!(columnSource(master, masterId) instanceof ScanPlan masterScan)) {
            return false;
        }
        final int masterIndex = tableColumnIndex(masterScan, sourceColumnId);
        return columnSource(slave, slaveId) instanceof ScanPlan slaveScan && masterIndex >= 0
                && masterScan.getTableToken().equals(slaveScan.getTableToken()) && masterIndex == tableColumnIndex(slaveScan, sourceColumnId);
    }

    /**
     * See {@link PlanToFactoryRules#isSelfJoin}. The batch engine also reads the symbol keys of a table through a
     * projection of its columns, as {@link ColumnPruning} puts over the input of a hash build.
     */
    private boolean isSelfJoin(JoinPlan join, int inputIndex) {
        if (PlanToFactoryRules.isSelfJoin(join, inputIndex)) {
            return true;
        }
        final TableToken master = context.isBatch()
                ? PhysicalProperties.masterTableToken(join, inputIndex) : null;
        return master != null && master.equals(PhysicalProperties.tableToken(
                LogicalPlans.unwrapColumnProjections(join.getOrderedInputs().getQuick(inputIndex).getInput())));
    }

    /**
     * Whether an INNER light hash join step evaluates the conjunct of the filter over the rows it joins itself, see
     * {@link JoinInput#getSlaveFilter}. No conjunct behind one that fails this joins it there, as the first may guard
     * the second. A conjunct qualifies when it takes the same value for a row on every evaluation and reads no columns
     * but {@link #slaveColumnIds}. One that reads no column at all takes one value for the whole execution: it stays in
     * the filter after the join without holding back the conjuncts behind it, unless {@link #isSlaveGateMoved}.
     */
    private boolean isSlaveConjunct(BoundExpression conjunct) {
        isSlaveConjunctLeading = isSlaveConjunctLeading && LogicalPlans.isOrderIndependent(conjunct)
                && !(context.isBatch() && SqlExecutionRequirements.isObserved(conjunct))
                && conjunct.walk(slaveConjunctReads);
        if (isSlaveConjunctLeading && LogicalPlans.columnReads(conjunct, slaveFilterOutput) == 0) {
            hasSlaveGate = true;
            return isSlaveGateMoved;
        }
        return isSlaveConjunctLeading;
    }

    /**
     * Whether the column of the scope of a window join step that its master has at {@code masterIndex} has a static symbol table.
     */
    private boolean isWindowMasterSymbolTableStatic(OutputSchema scope, int masterIndex, int masterId) {
        final LogicalPlan master = windowJoin.getMaster();
        return master.getOutput().getColumnIndexById(masterId) >= 0
                ? symbolKey(master, masterId) != JoinInput.SymbolKey.NONE : scope.isSymbolTableStatic(masterIndex);
    }

    /**
     * Keeps the choice of each step of {@code proof} to hash its slave, see {@link #isBuildSideKept}, for a consumer that
     * pins it, see {@link #keepBuildSide}: a pinned step does not choose again at the next cursor open. With
     * {@code isMasterSizeless}, the step over the first ordered input hashes its slave because its master reports no row
     * count, and the rule of the step would pick the master only once the table of the master holds no more rows than
     * the slave, whose table then gives its rows, and only when every LIMIT whose count only execution knows that bounds
     * the slave bounds the master too, see {@link BuildSideRule}. That choice is kept over the row count of the master's
     * table, which bounds the master. It needs no keeping when no table gives the rows of the slave, or when such a
     * LIMIT bounds the slave alone: the rule then never picks the master, whatever the row counts, and row counts kept
     * for a slave that already holds more than twice the rows of the master would outdate every compile of the plan.
     */
    void keepBuildSides(OrderProof proof, boolean isMasterSizeless) {
        final ObjList<JoinInput> steps = proof.getSteps();
        for (int i = 0, n = steps.size(); i < n; i++) {
            final JoinInput step = steps.getQuick(i);
            if (step.getHintedBuildSide() != null) {
                continue;
            }
            final int index = undecidedSteps.indexOf(step);
            final JoinPlan join = undecidedJoins.getQuick(index);
            // only the step over the first ordered input has a rule, see buildSideRule()
            if (buildSideRule(join, undecidedInputIndexes.getQuick(index), step, false) != null) {
                final LogicalPlan master = join.getOrderedInputs().getQuick(0).getInput();
                final LogicalPlan slave = step.getInput();
                if (isMasterSizeless) {
                    if (PhysicalProperties.rowCountScan(slave) != null && PhysicalProperties.hasRuntimeLimitsOf(master, slave)) {
                        keepBuildSide(slave, context.rowBound(slave), master, PhysicalProperties.rowBoundScan(master), context.rowBound(master));
                    }
                } else {
                    final ScanPlan masterScan = PhysicalProperties.rowCountScan(master);
                    keepBuildSide(slave, context.rowBound(slave), master, masterScan, context.rowFloor(master, masterScan));
                }
            }
        }
    }

    /**
     * The predicate over {@code output}, the output of the master or of the slave, that the columns of the keys it holds
     * all hold the values a NULL record reads for them, one check per column, see {@link JoinInput#getNullKeyCheck} and
     * {@link JoinInput#getSlaveNullKeyCheck}.
     */
    private BoundExpression nullKeyCheck(JoinInput step, OutputSchema output) throws SqlException {
        final ObjList<JoinKey> keys = step.getKeys();
        keyColumnIds.clear();
        BoundExpression nullKeyCheck = null;
        for (int k = 0, n = keys.size(); k < n; k++) {
            final JoinKey key = keys.getQuick(k);
            final int columnId = output.getColumnIndexById(key.getMasterColumnId()) >= 0 ? key.getMasterColumnId() : key.getSlaveColumnId();
            if (keyColumnIds.add(columnId)) {
                nullKeyCheck = context.getRewriter().combineConjunction(nullKeyCheck,
                        context.bindNullValueCheck(columnId, output, key.getPosition()), key.getPosition());
            }
        }
        return nullKeyCheck;
    }

    /**
     * Records the NULL key gate of the step at {@code inputIndex}, see {@link JoinInput#getNullKeyGate}, over the input of
     * the later step {@link PlanToFactoryRules#nullKeyGateStep} finds from the key table reads the step recorded, see
     * {@link JoinInput#getKeyTableReads}, if any: the conjunction of the checks that each column of
     * that input its gate keys read, see {@link PlanToFactoryRules#isNullKeyGateKey}, holds the value a NULL record
     * reads for it. The generator filters the input as a filter over it runs: folded when the conjunction is constant,
     * else in parallel over its page frames when the parallel filter is enabled and the input offers them, which the JIT
     * may compile, else serially.
     */
    private void planNullKeyGate(JoinPlan join, int inputIndex, JoinInput step) throws SqlException {
        final JoinInput gateStep = PlanToFactoryRules.nullKeyGateStep(join, inputIndex, step.getKeyTableReads(), context.isParallelGroupByEnabled());
        if (gateStep == null) {
            return;
        }
        final LogicalPlan input = gateStep.getInput();
        final ObjList<JoinKey> keys = gateStep.getKeys();
        keyColumnIds.clear();
        BoundExpression gate = null;
        for (int k = 0, n = keys.size(); k < n; k++) {
            final JoinKey key = keys.getQuick(k);
            if (PlanToFactoryRules.isNullKeyGateKey(step, gateStep, key) && keyColumnIds.add(key.getSlaveColumnId())) {
                gate = context.getRewriter().combineConjunction(gate,
                        context.bindNullValueCheck(key.getSlaveColumnId(), input.getOutput(), key.getPosition()), key.getPosition());
            }
        }
        final FilterPlan.Algorithm folded = OperatorPlanning.foldedAlgorithm(gate, true);
        final boolean isParallel = folded == null && context.isParallelFilterEnabled()
                && OperatorPlanning.isKnownYes(PhysicalProperties.supportsPageFrameCursor(input));
        final FilterPlan.Algorithm algorithm = folded != null ? folded : isParallel ? FilterPlan.Algorithm.PARALLEL : FilterPlan.Algorithm.SERIAL;
        step.setNullKeyGate(gateStep, gate, algorithm, isParallel && context.isJitApplicable(LogicalPlans.hasUpdateScan(input)));
    }

    /**
     * Records the input the undecided join step at {@code inputIndex} that no consumer pinned hashes, see
     * {@link #unpinnedBuildSide}, with the rule that picked it, which the join applies again at each cursor open.
     */
    private void planBuildSide(JoinPlan join, int inputIndex, JoinInput step) {
        final BuildSideRule rule = step.getHintedBuildSide() == null ? buildSideRule(join, inputIndex, step, true) : null;
        step.setBuildSide(unpinnedBuildSide(join, inputIndex, step, rule), rule);
    }

    /**
     * Decides how the generator reads the master of a HORIZON JOIN whose rows a projection reads; the projection
     * evaluates its expressions on the thread that reads the rows, so they never stop the join running in parallel.
     */
    void planHorizon(HorizonJoinPlan horizon) throws SqlException {
        if (horizon.getConsumer() != HorizonJoinPlan.Consumer.PROJECTION) {
            throw new IllegalStateException("fused horizon join is planned by its aggregate");
        }
        validateHorizonInputs(horizon);
        planHorizonKeyLookups(horizon);
        horizon.setAlgorithm(horizonAlgorithm(horizon, true));
        rowCopyPlanning.copyInput(horizon, 0);
    }

    /**
     * Decides how the generator runs a fused aggregate over a HORIZON JOIN.
     */
    void planHorizonAggregate(AggregatePlan aggregate, HorizonJoinPlan horizon) throws SqlException {
        validateHorizonInputs(horizon);
        planHorizonKeyLookups(horizon);
        OperatorPlanning.validateTimestampAggregates(aggregate.getAggregates(), horizon.getOutput(),
                OperatorPlanning.timestampIndex(horizon.getMaster()), false);
        aggregate.setAlgorithm(switch (horizonAlgorithm(horizon, OperatorPlanning.hasParallelFunctions(aggregate))) {
            case SERIAL -> AggregatePlan.Algorithm.SERIAL;
            case PARALLEL -> AggregatePlan.Algorithm.PARALLEL;
            case PARALLEL_STOLEN_FILTER -> AggregatePlan.Algorithm.PARALLEL_STOLEN_FILTER;
        });
        rowCopyPlanning.copyInput(aggregate, 0);
    }

    private void planHorizonKeyLookups(HorizonJoinPlan horizon) throws SqlException {
        final OutputSchema master = horizon.getMaster().getOutput();
        final ObjList<HorizonJoinSlave> slaves = horizon.getSlaves();
        for (int i = 0, n = slaves.size(); i < n; i++) {
            final HorizonJoinSlave slave = slaves.getQuick(i);
            slave.setKeyCheck(planKeyLookups(slave.getKeys(), master));
            keyTranslations.plan(slave.getKeys(), master, slave.getInput().getOutput());
        }
    }

    void planJoin(JoinPlan join) throws SqlException {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        for (int i = 0, n = ordered.size(); i < n; i++) {
            final JoinInput step = ordered.getQuick(i);
            if (step.getInput() != null && LogicalPlans.consumesInputTimestamp(join, i)) {
                OperatorPlanning.validateConsumedTimestamp(step.getInput());
            }
        }
        SymbolTablePropagation.syncJoinStepOutput(null, ordered.getQuick(0));
        for (int i = 1, n = ordered.size(); i < n; i++) {
            final JoinInput step = ordered.getQuick(i);
            final OutputSchema masterOutput = ordered.getQuick(i - 1).getOutput();
            SymbolTablePropagation.syncJoinStepOutput(masterOutput, step);
            final LogicalPlan slave = step.getInput();
            if (step.getJoinType().isRelational()) {
                planRelationalStep(join, i, step);
            } else {
                switch (step.getJoinType()) {
                    case UNNEST -> step.setAlgorithm(JoinInput.Algorithm.UNNEST);
                    case ASOF, LT -> {
                        validateTimeSeriesOrders(join, i, slave, step.getPosition());
                        final JoinInput.Algorithm algorithm = temporalAlgorithm(join, i, step);
                        if (algorithm == JoinInput.Algorithm.FULL_FAT_TEMPORAL) {
                            validateFullFatTemporalSlave(step);
                        }
                        step.setAlgorithm(algorithm);
                    }
                    case SPLICE -> {
                        validateTimeSeriesOrders(join, i, slave, step.getPosition());
                        step.setAlgorithm(JoinInput.Algorithm.SPLICE);
                    }
                    case CROSS, INNER, LEFT_OUTER, RIGHT_OUTER, FULL_OUTER, OUTER_CROSS, OUTER_LEFT ->
                            throw new IllegalStateException("relational join handled above: " + step.getJoinType());
                }
            }
            if (step.getAlgorithm() == JoinInput.Algorithm.FULL_FAT_TEMPORAL) {
                SymbolTablePropagation.applyFullFatTemporalKeys(masterOutput, step);
            }
            // The slave copy depends on whether the step memoizes its match filter.
            step.setMatchFilter(PlanToFactoryRules.isOnResidualFiltered(step) ? null : step.getOnResidual());
            rowCopyPlanning.copyStepInputs(join, i);
            // The random access SPLICE needs and the tables the time-frame scan maps symbol keys by include the copies.
            planKeyMappings(join, i, step);
            switch (step.getJoinType()) {
                case ASOF, LT -> {
                    step.setKeyCheck(planKeyLookups(step.getKeys(), ordered.getQuick(i - 1).getOutput()));
                    if (step.getAlgorithm() == JoinInput.Algorithm.TEMPORAL_TIME_FRAME && step.getJoinType() == JoinKind.ASOF
                            && isKeyedTemporalStep(join, i, step)) {
                        final JoinInput.SymbolKey key = singleSymbolKey(step);
                        step.setTimeFrameScan(timeFrameScan(step.getHints(), key), key);
                    } else {
                        step.setTimeFrameScan(null, null);
                    }
                }
                case SPLICE -> validateSplice(join, i, step);
                case CROSS, INNER, LEFT_OUTER, RIGHT_OUTER, FULL_OUTER, OUTER_CROSS, OUTER_LEFT, UNNEST -> {
                }
            }
            if (step.getKeys().size() > 0) {
                keyTranslations.plan(step.getKeys(), masterOutput, slave.getOutput());
            }
            step.setNullKeyMatch(PlanToFactoryRules.nullKeyMatch(step));
            step.setMatchFilterScope(PlanToFactoryRules.matchFilterScope(join, i));
            step.setMemoKeys(PlanToFactoryRules.isMatchMemoized(join, i, context.isParallelGroupByEnabled()) ? step.getMatchFilter() : null,
                    masterOutput);
            planJoinedRowFilter(step, masterOutput);
            step.setFilterAlgorithm(joinFilterAlgorithm(step));
            step.setDeferredNullKeyBatchRows(PlanToFactoryRules.deferredNullKeyBatchRows(join, i));
        }
        final OutputSchema lastOutput = ordered.getLast().getOutput();
        final OutputSchema joinOutput = join.getOutput();
        for (int i = 0, n = joinOutput.getColumnCount(); i < n; i++) {
            final int index = lastOutput.getColumnIndexById(joinOutput.getColumnId(i));
            if (index >= 0) {
                joinOutput.setSymbolTableStatic(i, lastOutput.isSymbolTableStatic(index));
            }
        }
    }

    /**
     * Decides which keys of an ASOF, LT or HORIZON JOIN the join looks up, see {@link #lookupKeyIndex}, and returns its
     * key check over {@code master}, the output the master columns of the keys come from, see
     * {@link JoinInput#getKeyCheck}.
     */
    private BoundExpression planKeyLookups(ObjList<JoinKey> keys, OutputSchema master) throws SqlException {
        BoundExpression keyCheck = null;
        for (int k = 0, n = keys.size(); k < n; k++) {
            final JoinKey key = keys.getQuick(k);
            final int lookupKeyIndex = lookupKeyIndex(keys, k, master);
            key.setLookupKeyIndex(lookupKeyIndex);
            if (lookupKeyIndex > -1) {
                final int lookupId = keys.getQuick(lookupKeyIndex).getMasterColumnId();
                if (lookupId != key.getMasterColumnId()) {
                    keyCheck = context.getRewriter().combineConjunction(keyCheck,
                            context.bindEquality(lookupId, key.getMasterColumnId(), master, key.getPosition()), key.getPosition());
                }
            }
        }
        return keyCheck;
    }

    /**
     * Records how the join step at {@code inputIndex} compares each key, see {@link JoinKey#getMapping}: by symbol key
     * when both columns pass on the same SYMBOL column of a self-join's table, see {@link PlanToFactoryRules#isSelfJoin}
     * and {@link #isSameTableColumn}, unless the step is a full-fat temporal join, which reads slave key symbols back
     * from its map as text; by the slave's symbol key when the step maps master values onto the static symbol tables
     * of its slave, see {@link JoinInput#isSlaveSymbolKeyMapped}, the slave column is a SYMBOL with one, see
     * {@link #symbolKey}, and the master column a SYMBOL, STRING or VARCHAR; by value otherwise.
     */
    private void planKeyMappings(JoinPlan join, int inputIndex, JoinInput step) {
        final ObjList<JoinKey> keys = step.getKeys();
        if (keys.size() == 0) {
            return;
        }
        final OutputSchema master = join.getOrderedInputs().getQuick(inputIndex - 1).getOutput();
        final LogicalPlan slave = step.getInput();
        final OutputSchema slaveOutput = slave.getOutput();
        final boolean isSymbolTableShareable = isSelfJoin(join, inputIndex)
                && step.getAlgorithm() != JoinInput.Algorithm.FULL_FAT_TEMPORAL;
        final boolean isSlaveSymbolKeyMapped = step.isSlaveSymbolKeyMapped();
        for (int k = 0, n = keys.size(); k < n; k++) {
            final JoinKey key = keys.getQuick(k);
            final int masterType = master.getColumnType(master.getColumnIndexById(key.getMasterColumnId()));
            JoinKey.Mapping mapping = JoinKey.Mapping.VALUE;
            if (slaveOutput.getColumnType(slaveOutput.getColumnIndexById(key.getSlaveColumnId())) == ColumnType.SYMBOL) {
                if (masterType == ColumnType.SYMBOL && isSymbolTableShareable
                        && isSameTableColumn(join.getOrderedInputs().getQuick(0).getInput(), key.getMasterColumnId(), slave, key.getSlaveColumnId())) {
                    mapping = JoinKey.Mapping.SHARED_SYMBOL_TABLE;
                } else if (isSlaveSymbolKeyMapped && symbolKey(slave, key.getSlaveColumnId()) != JoinInput.SymbolKey.NONE) {
                    mapping = switch (masterType) {
                        case ColumnType.SYMBOL -> JoinKey.Mapping.SYMBOL_TO_SYMBOL;
                        case ColumnType.STRING -> JoinKey.Mapping.STRING_TO_SYMBOL;
                        case ColumnType.VARCHAR, ColumnType.VARCHAR_SLICE -> JoinKey.Mapping.VARCHAR_TO_SYMBOL;
                        default -> JoinKey.Mapping.VALUE;
                    };
                }
            }
            key.setMapping(mapping);
        }
    }

    /**
     * Records the filter the generator applies over the rows the join step joins, see
     * {@link JoinInput#getJoinedRowFilter}, and the leading conjuncts an INNER light hash join step evaluates itself
     * instead, see {@link #isSlaveConjunct}, over the slave columns of its keys, see {@link JoinInput#getSlaveFilter}.
     */
    private void planJoinedRowFilter(JoinInput step, OutputSchema master) throws SqlException {
        final BoundExpression onResidual = step.getOnResidual();
        final BoundExpression filter = PlanToFactoryRules.isOnResidualFiltered(step)
                ? context.getRewriter().combineConjunction(onResidual, step.getPostJoinFilter(), onResidual.getPosition())
                : step.getPostJoinFilter();
        if (filter == null || step.getJoinType() != JoinKind.INNER || step.getAlgorithm() != JoinInput.Algorithm.LIGHT_HASH) {
            step.setJoinedRowFilter(filter);
            step.setSlaveFilter(null);
            return;
        }
        slaveFilterOutput = step.getSourceOutput();
        slaveColumnIds.clear();
        final ObjList<JoinKey> keys = step.getKeys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final JoinKey key = keys.getQuick(i);
            final int masterType = master.getColumnType(master.getColumnIndexById(key.getMasterColumnId()));
            if (masterType == slaveFilterOutput.getColumnType(slaveFilterOutput.getColumnIndexById(key.getSlaveColumnId()))
                    && LogicalPlans.isKeyMatchType(masterType, masterType)) {
                slaveColumnIds.put(key.getMasterColumnId(), key.getSlaveColumnId());
            }
        }
        try {
            splitSlaveConjuncts(filter, false);
            if (hasSlaveGate && conjunctSplit.getMatched() != null && !OperatorPlanning.isGate(conjunctSplit.getRemainder())) {
                // The filter after the join evaluates the conjuncts that read no column for each row, too late for
                // them to guard those the step evaluates, so they move along. A gate evaluates them before the join.
                splitSlaveConjuncts(filter, true);
            }
            final BoundExpression slaveFilter = conjunctSplit.getMatched();
            step.setJoinedRowFilter(conjunctSplit.getRemainder());
            step.setSlaveFilter(slaveFilter != null ? context.getRewriter().copyRemappedColumns(slaveFilter, slaveColumnIds) : null);
        } finally {
            conjunctSplit.clear();
            slaveFilterOutput = null;
        }
    }

    /**
     * Records the input a light hash join step hashes, see {@link JoinInput#getBuildSide}: an INNER step over a master
     * without random access hashes the slave in the master's order, and any other INNER step waits for
     * {@link #settleJoinSteps}; a FULL or RIGHT step whose factory can hash its master, see
     * {@link PlanToFactoryRules#isOuterMasterHashable}, hashes the smaller input at execution when its master has random
     * access and no leading hint places the step, and the slave otherwise.
     */
    private void planLightBuildSide(JoinPlan join, int inputIndex, JoinInput step) {
        final PhysicalProperties.Capability isMasterRandomAccess = context.isBatch()
                ? PhysicalProperties.Capability.YES
                : PhysicalProperties.masterSupportsRandomAccess(join, inputIndex);
        switch (step.getJoinType()) {
            case INNER -> {
                if (isMasterRandomAccess == PhysicalProperties.Capability.NO) {
                    step.setBuildSide(BuildSide.FIXED_MASTER);
                } else {
                    addUndecidedStep(join, inputIndex, step);
                }
            }
            case FULL_OUTER, RIGHT_OUTER -> {
                if (PlanToFactoryRules.isOuterMasterHashable(step)) {
                    if (isMasterRandomAccess == PhysicalProperties.Capability.YES && step.getHintedBuildSide() == null) {
                        step.setBuildSide(BuildSide.SMALLER);
                    } else {
                        step.setBuildSide(BuildSide.SLAVE);
                        if (step.getHintedBuildSide() == null) {
                            outerLightJoins.add(join);
                            outerLightInputIndexes.add(inputIndex);
                            outerLightSteps.add(step);
                        }
                    }
                }
            }
            case CROSS, LEFT_OUTER, SEMI, ANTI, OUTER_CROSS, OUTER_LEFT, ASOF, LT, SPLICE, UNNEST -> {
            }
        }
    }

    /**
     * Decides how the relational join step at {@code inputIndex} joins: by the markout join, see
     * {@link PhysicalProperties#isMarkoutEligible}, over a master that finds random access, see
     * {@link #isMasterRandomAccessible}, by a nested loop without keys, else by a light hash join over a slave it reads
     * back by row id, see {@link RowCopyPlanning#isRandomAccessible}, or one that hashes its master and streams a slave
     * nothing else carries, see {@link #isMasterBuildForced}, or by a hash join that keeps copies of the slave rows,
     * see {@link RowCopyPlanning#copyFallback}.
     */
    private void planRelationalStep(JoinPlan join, int inputIndex, JoinInput step) throws SqlException {
        final LogicalPlan slave = step.getInput();
        final OutputSchema master = join.getOrderedInputs().getQuick(inputIndex - 1).getOutput();
        step.setNullKeyCheck(PlanToFactoryRules.isMasterNullKeyChecked(step) ? nullKeyCheck(step, master) : null);
        final OrderProof proof = this.proof.open();
        if (proof.pinIf(!step.isMasterBuildHinted() && PhysicalProperties.isMarkoutEligible(join, inputIndex, step, proof)
                && isMasterRandomAccessible(join, inputIndex))) {
            step.setAlgorithm(JoinInput.Algorithm.MARKOUT);
        } else if (!step.isKeyed()) {
            step.setAlgorithm(JoinInput.Algorithm.NESTED_LOOP);
        } else {
            final boolean isSlaveEmptied = PlanToFactoryRules.isSlaveEmptied(step);
            if (!context.isFullFatJoins() && (isSlaveEmptied || RowCopyPlanning.isRandomAccessible(slave)
                    || context.isBatch() && PlanToFactoryRules.copyRejectedColumn(slave) < 0)) {
                step.setAlgorithm(JoinInput.Algorithm.LIGHT_HASH);
                if (!step.isMasterBuildHinted()) {
                    planLightBuildSide(join, inputIndex, step);
                }
            } else if (!context.isFullFatJoins() && isMasterBuildForced(join, inputIndex, step)) {
                step.setAlgorithm(JoinInput.Algorithm.LIGHT_HASH);
                step.setBuildSide(BuildSide.MASTER);
            } else {
                step.setAlgorithm(isSlaveEmptied ? JoinInput.Algorithm.HASH
                        : RowCopyPlanning.copyFallback(slave, JoinInput.Algorithm.HASH, null, "join"));
            }
        }
        if (step.isMasterBuildHinted()) {
            if (step.getJoinType().isMasterNulling()) {
                // the rows that a RIGHT or FULL step NULL-extends have no place in the order of its master
                step.setBuildSide(BuildSide.MASTER);
            } else {
                addUndecidedStep(join, inputIndex, step);
            }
        }
        step.setSlaveNullKeyCheck(PlanToFactoryRules.isSlaveNullKeyChecked(step) ? nullKeyCheck(step, slave.getOutput()) : null);
        step.setKeyTable(null, 0);
        step.setNullKeyGate(null, null, null, false);
        // the join of the batch engine finds the matches of a NULL key in the rows it builds
        if (!context.isBatch() && step.getNullExtension() == JoinNullExtension.BY_ON_RESIDUAL
                && (step.getAlgorithm() == JoinInput.Algorithm.HASH || step.getAlgorithm() == JoinInput.Algorithm.LIGHT_HASH)) {
            residualSteps.add(step);
            residualJoins.add(join);
            residualInputIndexes.add(inputIndex);
        }
    }

    /**
     * A step joins in parallel when it reads the page frames of the master, or steals the master's parallel filter,
     * its aggregate functions support parallelism and its slave serves time frames. A step whose filter is constant
     * false null-extends the master instead, keeping its page frames for the next step when it pads with NULL, see
     * {@link WindowJoinStep.NullExtension#NULL_PADDING}; a step that joins leaves neither page frames nor a filter to the
     * next.
     */
    void planWindowJoin(WindowJoinPlan windowJoin) throws SqlException {
        final LogicalPlan master = windowJoin.getMaster();
        OperatorPlanning.validateConsumedTimestamp(master);
        for (int i = 0, n = windowJoin.getSteps().size(); i < n; i++) {
            OperatorPlanning.validateConsumedTimestamp(windowJoin.getSteps().getQuick(i).getSlave());
        }
        final int masterTimestampIndex = OperatorPlanning.timestampIndex(master);
        final boolean isPageFrameMaster = OperatorPlanning.isPageFrameSource(master);
        for (int i = 0, n = windowJoin.getSteps().size(); i < n; i++) {
            final WindowJoinStep step = windowJoin.getSteps().getQuick(i);
            validateTimeSeriesOrders(master, step.getSlave(), step.getPosition());
            OperatorPlanning.validateTimestampAggregates(step.getAggregates(), step.getScope(), masterTimestampIndex, false);
            planWindowJoinKeys(windowJoin, step);
            if (step.getNullExtension() != WindowJoinStep.NullExtension.NONE) {
                continue;
            }
            final boolean hasPageFrames = isPageFrameMaster && windowJoin.getNullExtension(i) == WindowJoinStep.NullExtension.NULL_PADDING;
            final boolean isFilterStolen = i == 0 && !isPageFrameMaster && OperatorPlanning.isStolenFilter(master, OperatorPlanning.FilterConsumer.WINDOW_JOIN);
            final boolean isParallel = context.isParallelWindowJoinEnabled() && (hasPageFrames || isFilterStolen)
                    && isParallelWindowJoinStep(step);
            // the BATCH engine collects any input
            if (!context.isBatch() && !isParallel && !OperatorPlanning.isKnownYes(PhysicalProperties.supportsTimeFrameCursor(step.getSlave()))) {
                final ScanPlan expiring = step.isTableSource() ? LogicalPlans.expiringScan(step.getSlave()) : null;
                if (expiring != null) {
                    throw SqlException.position(expiring.getPosition())
                            .put("right side of window join cannot be materialized view '").put(expiring.getTableToken().getTableName())
                            .put("' because its EXPIRE ROWS policy is not a cutoff on the designated timestamp");
                }
                throw SqlException.position(step.getPosition()).put("right side of window join must be a table, not sub-query");
            }
            step.setAlgorithm(!isParallel ? WindowJoinStep.Algorithm.SERIAL
                            : isFilterStolen ? WindowJoinStep.Algorithm.PARALLEL_STOLEN_FILTER : WindowJoinStep.Algorithm.PARALLEL,
                    isWindowJoinVectorized(step));
        }
    }

    /**
     * Records the keys of the window join step, see {@link #findWindowJoinKey}, and the filter it evaluates besides,
     * dropping constant-true conjuncts, see {@link WindowJoinStep#getResidualFilter}. Outside the batch engine a step
     * with a dynamic window bound has no key.
     */
    private void planWindowJoinKeys(WindowJoinPlan windowJoin, WindowJoinStep step) throws SqlException {
        try {
            BoundExpression residual = step.getFilter();
            if (residual != null) {
                if (!step.isDynamic() || context.isBatch()) {
                    this.windowJoin = windowJoin;
                    this.windowJoinStep = step;
                    LogicalPlans.walkConjuncts(residual, windowKeyFinder);
                }
                residual = context.getRewriter().retainConjuncts(residual, keepResidualConjunct);
            }
            step.setKeys(windowMasterKeyColumnIds, windowSlaveKeyColumnIds, residual);
        } finally {
            clearWindowJoinKeys();
        }
    }

    /**
     * Bounds the batches of the NULL key chain the RIGHT or FULL hash join under the LIMIT matches per pass over its
     * probed rows once the probe ends, see {@link PlanToFactoryRules#deferredNullKeyStep}, by the rows the LIMIT
     * reads, see {@link PlanToFactoryRules#limitedNullKeyBatchRows}: the batches grow with the work of the passes, and
     * a batch larger than the rows the LIMIT reads would only match rows the LIMIT never reads. A LIMIT that reads the
     * last rows reads every row, which the join then matches as it probes, without passes.
     */
    static void planDeferredNullKeyMatch(LimitPlan limit) {
        final JoinInput step = PlanToFactoryRules.deferredNullKeyStep(limit);
        if (step != null) {
            step.setDeferredNullKeyBatchRows(PlanToFactoryRules.limitedNullKeyBatchRows(limit, step.getDeferredNullKeyBatchRows()));
        }
    }

    /**
     * Lets the smaller input drive every light INNER hash join that no decision pinned since
     * {@link OperatorPlanning#planOperators} planned it, recording the input {@link #planBuildSide} decides it hashes;
     * a decision that acted on an order the step's master gave pinned it to {@link BuildSide#FIXED_MASTER}, see
     * {@link OrderProof#pin}. Then records the key table and the NULL key gate of each outer hash join step
     * NULL-extended by its ON residual, which read the build sides of the later steps, see
     * {@link PlanToFactoryRules#keyTableStepPosition}; the gate reads the key table reads the step records.
     */
    void settleJoinSteps() throws SqlException {
        for (int i = 0, n = undecidedSteps.size(); i < n; i++) {
            final JoinInput step = undecidedSteps.getQuick(i);
            final JoinPlan join = undecidedJoins.getQuick(i);
            if (!step.isAlgorithmDecided()) {
                planBuildSide(join, undecidedInputIndexes.getQuick(i), step);
            } else if (step.isMasterBuildHinted() && step.getBuildSide() == BuildSide.FIXED_MASTER) {
                context.getPlanHints().remark(SqlHints.LEADING_HINT, join, step.getJoinType().isFiltering()
                        ? "the " + step.getJoinType() + " join builds its sub-query, as the query reads the order of the rows it filters"
                        : "the join builds " + step.getBindingAlias() + ", as the query reads the order of the rows it joins " + step.getBindingAlias() + " to");
            }
        }
        undecidedInputIndexes.clear();
        undecidedJoins.clear();
        undecidedSteps.clear();
        for (int i = 0, n = outerLightSteps.size(); i < n; i++) {
            final JoinPlan join = outerLightJoins.getQuick(i);
            final int inputIndex = outerLightInputIndexes.getQuick(i);
            final JoinInput step = outerLightSteps.getQuick(i);
            if (isMasterHashable(join, inputIndex)) {
                step.setBuildSide(BuildSide.SMALLER);
                step.setSlaveNullKeyCheck(PlanToFactoryRules.isSlaveNullKeyChecked(step) ? nullKeyCheck(step, step.getInput().getOutput()) : null);
                step.setMatchFilterScope(PlanToFactoryRules.matchFilterScope(join, inputIndex));
                if (step.getDeferredNullKeyBatchRows() != 0 && !PlanToFactoryRules.isNullKeyMatchDeferrable(join, inputIndex)) {
                    step.setDeferredNullKeyBatchRows(0);
                }
            }
        }
        outerLightInputIndexes.clear();
        outerLightJoins.clear();
        outerLightSteps.clear();
        for (int i = 0, n = residualSteps.size(); i < n; i++) {
            final JoinPlan join = residualJoins.getQuick(i);
            final int inputIndex = residualInputIndexes.getQuick(i);
            final JoinInput step = residualSteps.getQuick(i);
            final int keyTablePosition = PlanToFactoryRules.keyTableStepPosition(join, inputIndex);
            if (keyTablePosition < 0) {
                step.setKeyTable(null, 0);
            } else {
                step.setKeyTable(join.getOrderedInputs().getQuick(keyTablePosition),
                        PlanToFactoryRules.keyTableReads(join, inputIndex, keyTablePosition));
            }
            planNullKeyGate(join, inputIndex, step);
        }
        residualInputIndexes.clear();
        residualJoins.clear();
        residualSteps.clear();
    }

    /**
     * The slave column of the single symbol key of the ASOF join step, see {@link #symbolKey}: the one key the join
     * looks up, when the generator maps the master's value onto the slave's symbol table, see
     * {@link #isSymbolKeyMapped}. {@link JoinInput.SymbolKey#NONE} otherwise.
     */
    private JoinInput.SymbolKey singleSymbolKey(JoinInput step) {
        return isSymbolKeyMapped(step) ? symbolKey(step.getInput(), step.getKeys().getQuick(0).getSlaveColumnId()) : JoinInput.SymbolKey.NONE;
    }

    /**
     * What the factory of a plan exposes of the symbol table and the index of its SYMBOL column {@code columnId}: those
     * of the table column of the scan the factories under it pass the column on from, see {@link #columnSource}; a
     * column a factory computes has the symbol table the plan records for it and no index.
     */
    private JoinInput.SymbolKey symbolKey(LogicalPlan plan, int columnId) {
        final LogicalPlan source = columnSource(plan, columnId);
        if (source instanceof ScanPlan scan) {
            final TableAccessInfo table = context.getTableAccessInfo(scan);
            final int columnIndex = tableColumnIndex(scan, sourceColumnId);
            return !table.isSymbolTableStatic(columnIndex) ? JoinInput.SymbolKey.NONE
                    : table.isIndexed(columnIndex) ? JoinInput.SymbolKey.INDEXED_STATIC : JoinInput.SymbolKey.STATIC;
        }
        return computedSymbolKey(source, sourceColumnId);
    }

    private void splitSlaveConjuncts(BoundExpression filter, boolean isGateMoved) throws SqlException {
        hasSlaveGate = false;
        isSlaveConjunctLeading = true;
        isSlaveGateMoved = isGateMoved;
        context.getRewriter().splitConjuncts(filter, slaveConjuncts, conjunctSplit);
    }

    /**
     * The index of column {@code columnId} of the scan among the columns of the table it reads, -1 for none.
     */
    private int tableColumnIndex(ScanPlan scan, int columnId) {
        final OutputSchema output = scan.getOutput();
        return context.getTableAccessInfo(scan).getColumnIndex(output.getColumnName(output.getColumnIndexById(columnId)));
    }

    /**
     * The row count the compile read of the table the scan reads, 0 for no scan.
     */
    private long tableRowCount(@Nullable ScanPlan scan) {
        return scan != null ? context.getTableAccessInfo(scan).getRowCount() : 0;
    }

    /**
     * The ASOF or LT join the generator builds: full-fat when full-fat joins are asked for. Over a slave without random
     * access, a linear scan of a copy of the slave, see {@link RowCopyPlanning#copyInput}, in place of a full-fat join
     * whose map value cannot hold a slave column, see {@link PlanToFactoryRules#fullFatTemporalRejectedColumn}, or,
     * over the rows of a stream GROUP BY, would expose slave keys of another type than the master's in the master's
     * type; full-fat otherwise. Both keep copies of the slave rows, so a slave column no copy holds leaves the linear
     * scan over a copy that gives the slave random access under that column, see {@link RowCopyPlanning#copyFallback}.
     * Over a slave with random access, one that steals the filter of its slave, one that reads the time frames of its
     * slave unless the {@code asof_linear} hint asks for a linear scan or an LT join is keyed, and a linear scan of the
     * slave otherwise.
     */
    private JoinInput.Algorithm temporalAlgorithm(JoinPlan join, int inputIndex, JoinInput step) throws SqlException {
        final LogicalPlan slave = step.getInput();
        if (context.isFullFatJoins()) {
            return RowCopyPlanning.copyFallback(slave, JoinInput.Algorithm.FULL_FAT_TEMPORAL, null, "join");
        }
        if (!RowCopyPlanning.isRandomAccess(slave)) {
            final boolean isValueRejected = PlanToFactoryRules.fullFatTemporalRejectedColumn(step) >= 0;
            if ((isValueRejected || hasMixedKeyTypes(join.getOrderedInputs().getQuick(inputIndex - 1).getOutput(), step))
                    && RowCopyPlanning.isRandomAccessCopyable(slave)) {
                return JoinInput.Algorithm.TEMPORAL;
            }
            return RowCopyPlanning.copyFallback(slave, isValueRejected ? JoinInput.Algorithm.TEMPORAL : JoinInput.Algorithm.FULL_FAT_TEMPORAL,
                    JoinInput.Algorithm.TEMPORAL, "join");
        }
        if ((step.getHints() & JoinInput.HINT_ASOF_LINEAR) != 0) {
            return JoinInput.Algorithm.TEMPORAL;
        }
        if (step.getJoinType() == JoinKind.ASOF) {
            if (isStolenTemporalFilter(slave)) {
                return JoinInput.Algorithm.TEMPORAL_STOLEN_FILTER;
            }
        } else if (isKeyedTemporalStep(join, inputIndex, step)) {
            return JoinInput.Algorithm.TEMPORAL;
        }
        return OperatorPlanning.isKnownYes(PhysicalProperties.supportsTimeFrameCursor(slave))
                ? JoinInput.Algorithm.TEMPORAL_TIME_FRAME : JoinInput.Algorithm.TEMPORAL;
    }

    /**
     * The input the undecided join step at {@code inputIndex} hashes when no consumer reads the order of its master:
     * the one a leading hint has it build in the batch engine, see {@link JoinInput#getHintedBuildSide}; else, as a light
     * INNER hash join, the slave when the master, the first {@code inputIndex} ordered inputs, lacks the random access a
     * hashed master needs; the execution's choice, {@link BuildSide#SMALLER}, without a {@code rule}, see
     * {@link #buildSideRule}; else the input the rule picks from the row counts of the tables. The rule picks the input
     * proven never to hold more rows than the other, and leaves the choice to execution where neither is, such as where
     * a filter, an interval or a GROUP BY leaves an unknown part of the table of each input.
     */
    private BuildSide unpinnedBuildSide(JoinPlan join, int inputIndex, JoinInput step, @Nullable BuildSideRule rule) {
        if (step.getHintedBuildSide() != null) {
            return step.getHintedBuildSide();
        }
        if (!isMasterHashable(join, inputIndex)) {
            return BuildSide.SLAVE;
        }
        return rule == null ? BuildSide.SMALLER
                : rule.choose(tableRowCount(PhysicalProperties.rowBoundScan(join.getOrderedInputs().getQuick(0).getInput())),
                tableRowCount(PhysicalProperties.rowBoundScan(step.getInput())));
    }

    /**
     * Rejects a HORIZON JOIN input the join consumes the designated timestamp of when its factory designates none, an
     * input that does not deliver ascending designated timestamp order, and a slave whose rows the join cannot match
     * through time-frame cursors; the BATCH engine takes the rows of any input in any order.
     */
    private void validateHorizonInputs(HorizonJoinPlan horizon) throws SqlException {
        final LogicalPlan master = horizon.getMaster();
        OperatorPlanning.validateConsumedTimestamp(master);
        final ObjList<HorizonJoinSlave> slaves = horizon.getSlaves();
        for (int i = 0, n = slaves.size(); i < n; i++) {
            final HorizonJoinSlave slave = slaves.getQuick(i);
            OperatorPlanning.validateConsumedTimestamp(slave.getInput());
            validateTimeSeriesOrders(master, slave.getInput(), slave.getPosition());
        }
        if (context.isBatch()) {
            return;
        }
        for (int i = 0, n = slaves.size(); i < n; i++) {
            final HorizonJoinSlave slave = slaves.getQuick(i);
            if (!OperatorPlanning.isKnownYes(PhysicalProperties.supportsHorizonSlaveTimeFrameCursor(slave.getInput()))) {
                final ScanPlan expiring = slave.isTableSource() ? LogicalPlans.expiringScan(slave.getInput()) : null;
                if (expiring != null) {
                    // A join that takes a per-row filter off its right-hand side accepts a value WHEN policy, so the
                    // cause it reports is a KEEP or window-function policy, which has no per-row filter to take.
                    throw SqlException.position(expiring.getPosition())
                            .put("right-hand side of HORIZON JOIN cannot be materialized view '").put(expiring.getTableToken().getTableName())
                            .put("' because its EXPIRE ROWS policy uses KEEP or a window function");
                }
                throw SqlException.$(slave.getPosition(), "right-hand side of HORIZON JOIN can only be a table with an optional filter");
            }
        }
    }

    /**
     * Rejects a time series join slave that does not emit its rows in ascending designated timestamp order, where
     * {@code isOrderRequired}, else pins the steps that order and the master's order the caller read relies on, see
     * {@link OrderProof#pin}.
     */
    private void validateSlaveOrder(LogicalPlan slave, int position, OrderProof proof, boolean isOrderRequired) throws SqlException {
        if (OperatorPlanning.scanDirection(slave, proof) != PhysicalProperties.ScanDirection.FORWARD && isOrderRequired) {
            throw SqlException.$(position, "right side of time series join doesn't have ASC timestamp order");
        }
        proof.pin();
    }

    /**
     * Rejects a SPLICE step whose master or slave factory lacks random access, which the SPLICE join reads both back
     * by, and a SPLICE step under full-fat joins.
     */
    private void validateSplice(JoinPlan join, int inputIndex, JoinInput step) throws SqlException {
        if (context.isBatch()) {
            // it reads each side once and keeps the rows it needs again
            return;
        }
        if (!OperatorPlanning.isKnownYes(PhysicalProperties.masterSupportsRandomAccess(join, inputIndex))) {
            throw SqlException.$(step.getPosition(), "left side of splice join doesn't support random access");
        }
        if (!OperatorPlanning.isKnownYes(PhysicalProperties.supportsRandomAccess(step.getInput()))) {
            throw SqlException.$(step.getPosition(), "right side of splice join doesn't support random access");
        }
        if (context.isFullFatJoins()) {
            throw SqlException.$(step.getPosition(), "splice join doesn't support full fat mode");
        }
    }

    /**
     * Rejects a time series join step whose master, the first {@code inputCount} ordered inputs of the join,
     * designates no timestamp, which binding defers for a master ordered by a key that is not a timestamp, or whose
     * master or slave does not emit its rows in ascending designated timestamp order. Of the steps of the BATCH engine
     * only a SPLICE reads its inputs in this order, which {@link TimeOrder} sorts them for, unless a step before it loses
     * the order.
     */
    private void validateTimeSeriesOrders(JoinPlan join, int inputCount, LogicalPlan slave, int position) throws SqlException {
        final boolean isOrderRequired = !context.isBatch() || join.getOrderedInputs().getQuick(inputCount).getJoinType() == JoinKind.SPLICE;
        if (LogicalPlans.joinTimestampColumnId(join, inputCount) < 0) {
            throw LogicalPlans.missingTimestamp("left", position, context.getExecutionContext().getQueryEngine());
        }
        if (PhysicalProperties.masterTimestampIndex(join, inputCount) == -1) {
            throw LogicalPlans.missingTimestamp("left", position, context.getExecutionContext().getQueryEngine());
        }
        final OrderProof proof = this.proof.open();
        if (OperatorPlanning.validatedDirection(PhysicalProperties.masterScanDirection(join, inputCount, proof))
                != PhysicalProperties.ScanDirection.FORWARD && isOrderRequired) {
            throw SqlException.$(position, "left side of time series join doesn't have ASC timestamp order");
        }
        validateSlaveOrder(slave, position, proof, isOrderRequired);
    }

    /**
     * Rejects a step of a WINDOW or HORIZON JOIN whose master designates no timestamp, as for the join above, or whose
     * master or slave does not emit its rows in ascending designated timestamp order, in which the BATCH engine reads
     * neither.
     */
    private void validateTimeSeriesOrders(LogicalPlan master, LogicalPlan slave, int position) throws SqlException {
        if (OperatorPlanning.timestampIndex(master) < 0) {
            throw LogicalPlans.missingTimestamp("left", position, context.getExecutionContext().getQueryEngine());
        }
        final OrderProof proof = this.proof.open();
        final boolean isOrderRequired = !context.isBatch();
        if (OperatorPlanning.scanDirection(master, proof) != PhysicalProperties.ScanDirection.FORWARD && isOrderRequired) {
            throw SqlException.$(position, "left side of time series join doesn't have ASC timestamp order");
        }
        validateSlaveOrder(slave, position, proof, isOrderRequired);
    }

    /**
     * Adds {@code conjunct}, a conjunct of the filter of the window join step, to the keys of the step when it equates a
     * column of the master, before the step's slave in its scope, with one of the slave. The batch engine keys the step
     * on every such conjunct whose types have an exact equality, see {@link LogicalPlans#isExactKeyType}. Outside it the first one
     * of two SYMBOL columns with static symbol tables is the key: a column of the master of the window join and a slave
     * column have the symbol table of their source, see {@link #symbolKey}, and an aggregate of an earlier step the one
     * its scope records.
     */
    private TreeWalk findWindowJoinKey(BoundExpression conjunct) {
        if (!(conjunct instanceof FunctionExpression call) || !call.isEquality()
                || !(call.argumentAt(0) instanceof ColumnExpression left) || !(call.argumentAt(1) instanceof ColumnExpression right)) {
            return TreeWalk.CONTINUE;
        }
        final OutputSchema scope = windowJoinStep.getScope();
        final int splitIndex = scope.getColumnCount() - windowJoinStep.getSlave().getOutput().getColumnCount();
        final int leftIndex = scope.getColumnIndexById(left.getColumnId());
        final int rightIndex = scope.getColumnIndexById(right.getColumnId());
        if (leftIndex < 0 || rightIndex < 0 || (leftIndex < splitIndex) == (rightIndex < splitIndex)) {
            return TreeWalk.CONTINUE;
        }
        final int masterIndex = Math.min(leftIndex, rightIndex);
        final int slaveIndex = Math.max(leftIndex, rightIndex);
        final int masterId = scope.getColumnId(masterIndex);
        final int slaveId = scope.getColumnId(slaveIndex);
        final int masterType = scope.getColumnType(masterIndex);
        final int slaveType = scope.getColumnType(slaveIndex);
        if (context.isBatch()) {
            if (left.isCast() || right.isCast() || !LogicalPlans.isExactKeyType(masterType, slaveType)) {
                return TreeWalk.CONTINUE;
            }
        } else if (masterType != ColumnType.SYMBOL || slaveType != ColumnType.SYMBOL
                || !isWindowMasterSymbolTableStatic(scope, masterIndex, masterId)
                || symbolKey(windowJoinStep.getSlave(), slaveId) == JoinInput.SymbolKey.NONE) {
            return TreeWalk.CONTINUE;
        }
        windowKeyConjuncts.add(conjunct);
        windowMasterKeyColumnIds.add(masterId);
        windowSlaveKeyColumnIds.add(slaveId);
        return context.isBatch() ? TreeWalk.CONTINUE : TreeWalk.STOP;
    }
}
