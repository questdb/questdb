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

import io.questdb.griffin.batch.BatchDelivery;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.ChainTraits;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.PhysicalConcat;
import io.questdb.griffin.batch.expr.PhysicalCast;
import io.questdb.griffin.batch.expr.SharedDictionaries;
import io.questdb.griffin.batch.join.JoinKeyColumns;
import io.questdb.griffin.batch.join.JoinScan;
import io.questdb.griffin.batch.join.JoinStepRules;
import io.questdb.griffin.batch.join.TimeRight;
import io.questdb.griffin.batch.join.TimeSide;
import io.questdb.griffin.batch.sort.PhysicalMerge;
import io.questdb.griffin.batch.sort.PhysicalParallelMerge;
import io.questdb.griffin.batch.sort.PhysicalSort;
import io.questdb.griffin.batch.sort.PhysicalSortedInput;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationKind;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.std.BitSet;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import org.jetbrains.annotations.Nullable;

import java.util.function.IntPredicate;

import static io.questdb.griffin.batch.plan.PlanRules.firstUnstable;
import static io.questdb.griffin.batch.plan.PlanRules.requiresLiveGetters;

/**
 * Plans the set operations for {@link BatchPlanGenerator}.
 */
final class BatchSetPlanner {
    private final CastColumnPredicate castColumnPredicate = new CastColumnPredicate();
    private final BatchPlanGenerator generator;
    private final ObjList<SetOperationPlan> perBatchSymbolOps = new ObjList<>();
    private final ObjList<IntList> perBatchSymbolCols = new ObjList<>();
    private final IntList perBatchSymbolDrivers = new IntList();
    private final ObjList<PlanRows> perBatchSymbolPlans = new ObjList<>();
    private final GenerationState state;
    private final BitSet symbolColumnsBuf = new BitSet();

    BatchSetPlanner(BatchPlanGenerator generator) {
        this.generator = generator;
        this.state = generator.state;
    }

    int perBatchSymbolMark() {
        return perBatchSymbolOps.size();
    }

    void pushPerBatchSymbolColumns(SetOperationPlan operation, IntList columns, int expectedDrivers) {
        perBatchSymbolOps.add(operation);
        perBatchSymbolCols.add(columns);
        perBatchSymbolDrivers.add(expectedDrivers);
    }

    void popPerBatchSymbolColumns(int mark) {
        perBatchSymbolOps.setPos(mark);
        perBatchSymbolCols.setPos(mark);
        perBatchSymbolDrivers.setPos(mark);
        if (mark == 0) {
            perBatchSymbolPlans.clear();
        }
    }

    private @Nullable IntList perBatchSymbolColumns(SetOperationPlan operation) {
        for (int i = perBatchSymbolOps.size() - 1; i >= 0; i--) {
            if (perBatchSymbolOps.getQuick(i) == operation) {
                return perBatchSymbolCols.getQuick(i);
            }
        }
        return null;
    }

    private int perBatchSymbolExpectedDrivers(SetOperationPlan operation) {
        for (int i = perBatchSymbolOps.size() - 1; i >= 0; i--) {
            if (perBatchSymbolOps.getQuick(i) == operation) {
                return perBatchSymbolDrivers.getQuick(i);
            }
        }
        return -1;
    }

    private boolean isPerBatchSymbolPlan(PlanRows rows) {
        for (int i = perBatchSymbolPlans.size() - 1; i >= 0; i--) {
            if (perBatchSymbolPlans.getQuick(i) == rows) {
                return true;
            }
        }
        return false;
    }

    private static boolean isDirectDriverRows(PlanRows rows, int drivers) {
        return rows instanceof DriverRows driven && !driven.isSerial() && driven.getDrivers() == drivers;
    }

    private static GenericRecordMetadata castMetadata(SetOperationPlan operation, @Nullable ObjList<Handle<SharedDictionaries.Common>> dictionaries) {
        return castMetadata(operation, dictionaries, null);
    }

    /**
     * The columns of {@code operation}, which casts its branches: those that have one of {@code dictionaries} or
     * preserve per-branch dictionaries in {@code perBatchSymbols} are SYMBOL.
     */
    private static GenericRecordMetadata castMetadata(
            SetOperationPlan operation,
            @Nullable ObjList<Handle<SharedDictionaries.Common>> dictionaries,
            @Nullable IntList perBatchSymbols
    ) {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        for (int i = 0, n = operation.getOutput().getColumnCount(); i < n; i++) {
            final String name = Chars.toString(operation.getOutput().getColumnName(i));
            final boolean isSymbol = (dictionaries != null && dictionaries.getQuick(i) != null)
                    || (perBatchSymbols != null && perBatchSymbols.contains(i));
            metadata.add(isSymbol
                    ? new TableColumnMetadata(name, ColumnType.SYMBOL, IndexType.NONE, 0, false, null)
                    : new TableColumnMetadata(name, operation.getCastTypes().getQuick(i)));
        }
        return metadata;
    }

    private static boolean isCast(RecordMetadata from, RecordMetadata to) {
        for (int i = 0, n = from.getColumnCount(); i < n; i++) {
            if (from.getColumnType(i) != to.getColumnType(i)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether readers compute rows of {@code rows} as they read them, which only one consumer on the drivers' owner may.
     */
    private static boolean isDeferred(PlanRows rows) {
        return rows instanceof Subplan subplan && subplan.pipeline().hasDeferredProjection();
    }

    private static boolean isDriven(PlanRows rows, int drivers) {
        return drivers > 1 && rows instanceof DriverRows driven && driven.getDrivers() == drivers;
    }

    private PlanRows unionBranch(LogicalPlan plan, boolean deferProjects, boolean result) throws SqlException {
        if (!deferProjects || generator.sharedResults.isShared(plan)) {
            return generator.rows(plan);
        }
        if (result && requiresLiveGetters(plan)) {
            return generator.deferredInput(plan);
        }
        if (plan instanceof SetOperationPlan operation) {
            return setOperationRows(operation, state.chain.size(), true);
        }
        if (!(plan instanceof ProjectPlan project) || firstUnstable(project.getExpressions()) == null) {
            return generator.rows(plan);
        }
        return generator.deferredProjection(project, unionBranch(project.getChild(), true, false).serial(), true);
    }

    /**
     * The rows of {@code branch}, those of {@code plan}, with their columns cast to the types of {@code metadata} and the
     * SYMBOL columns that have one of {@code dictionaries} to its keys, which the drivers of the branch compute if any. An
     * array cast fails at {@code position}. The branch stays the caller's on failure.
     */
    private PlanRows cast(PlanRows branch, LogicalPlan plan, RecordMetadata metadata, @Nullable ObjList<Handle<SharedDictionaries.Common>> dictionaries,
                          int position) throws SqlException {
        final RecordMetadata base = branch.metadata();
        // a branch that is a UNION of the same chain took the keys from the dictionaries in its own branches
        final ObjList<Handle<SharedDictionaries.Common>> missing = state.unionDictionaries.get(plan) == dictionaries ? null : dictionaries;
        if (missing == null && !isCast(base, metadata)) {
            return branch;
        }
        final Subplan serial = branch instanceof Subplan subplan ? subplan : null;
        final PhysicalCast cast = PhysicalCast.of(base, metadata, position, serial != null && serial.pipeline().hasDeferredProjection(), missing,
                state.scope());
        boolean isCastOwned = true;
        try {
            try {
                cast.show(generator.explainer.explainCast(plan.getOutput(), metadata, castColumnPredicate.of(base, metadata, missing)));
            } finally {
                castColumnPredicate.clear();
            }
            if (serial != null) {
                final ObjList<PhysicalOperator<?>> stages = new ObjList<>(1);
                stages.add(cast);
                final PhysicalPipeline pipeline = PhysicalPipeline.of(serial.pipeline(), stages);
                isCastOwned = false;
                return new Subplan(pipeline, metadata);
            }
            ((DriverRows) branch).add(cast, metadata, plan.getOutput());
            isCastOwned = false;
            return branch;
        } catch (Throwable th) {
            if (isCastOwned) {
                Misc.free(cast, th);
            }
            throw th;
        }
    }

    /**
     * The dictionaries of the SYMBOL columns of {@code operation}, a UNION, by column, null for another column; null when
     * it carries none as SYMBOL. A UNION carries a column that both branches read as SYMBOL with keys of one dictionary,
     * which the branches share: each translates the keys of its column, so that whatever reads the UNION compares keys.
     * The UNIONs of a chain, which restores the SYMBOLs at its end, use the dictionaries of the last.
     */
    private @Nullable ObjList<Handle<SharedDictionaries.Common>> dictionaries(
            SetOperationPlan operation,
            @Nullable IntList perBatchSymbols
    ) {
        ObjList<Handle<SharedDictionaries.Common>> dictionaries = state.unionDictionaries.get(operation);
        if (dictionaries == null) {
            final IntList symbolColumns = operation.getSymbolColumns();
            if (!operation.isSymbolRestorationRequired() || symbolColumns.size() == 0) {
                return null;
            }
            for (int i = 0, n = symbolColumns.size(); i < n; i++) {
                final int colIdx = symbolColumns.getQuick(i);
                if (perBatchSymbols != null && perBatchSymbols.contains(colIdx)) {
                    continue;
                }
                if (dictionaries == null) {
                    dictionaries = new ObjList<>();
                    dictionaries.setAll(operation.getOutput().getColumnCount(), null);
                }
                dictionaries.setQuick(colIdx, new Handle<>("dictionary of a UNION"));
            }
            if (dictionaries != null) {
                state.unionDictionaries.put(operation, dictionaries);
            }
        }
        if (dictionaries != null) {
            for (int i = 0, n = operation.inputCount(); i < n; i++) {
                if (operation.inputAt(i) instanceof SetOperationPlan branch && !branch.isSymbolRestorationRequired() && !generator.sharedResults.isShared(branch)) {
                    state.unionDictionaries.put(branch, dictionaries);
                }
            }
        }
        return dictionaries;
    }

    /**
     * Generates a set operation and the chain above it over the rows of its branches, each cast to the column types
     * of the operation, a UNION ALL, in which it keeps its SYMBOL columns, see {@link #dictionaries}. It concatenates or
     * merges the branches. Where drivers put out the rows of a branch,
     * they put out those of the other one too, and the stages above run in them, see {@link DriverRows#ofUnion}.
     */
    PlanRows setOperationRows(SetOperationPlan operation, int base, boolean deferOutput) throws SqlException {
        assert operation.getOperation() == SetOperationKind.UNION_ALL : "the optimiser lowers every other set operation";
        final int top = state.chain.size() - 1;
        final int orderIndex = operation.isMerged() || operation.getRightBranchSort() != null
                ? operation.getOutput().getColumnIndexById(operation.getRequestedOrderColumnId())
                : -1;
        final boolean isDescending = operation.getRequestedOrderDirection() == SortDirection.DESCENDING;
        final BatchDelivery delivery = operation.isMerged() || operation.getRightBranchSort() != null
                ? generator.deliveries.of(operation)
                : null;
        if (operation.isMerged()) {
            final PlanRows parallel = tryParallelMerge(operation, base, top, orderIndex, isDescending, delivery);
            if (parallel != null) {
                return parallel;
            }
        }
        final LogicalPlan consumer = top >= base ? state.chain.getLast() : null;
        final IntList perBatchSymbols = operation.isMerged() ? null : perBatchSymbolColumns(operation);
        final int perBatchDrivers = perBatchSymbols != null ? perBatchSymbolExpectedDrivers(operation) : -1;
        final ObjList<Handle<SharedDictionaries.Common>> dictionaries = dictionaries(operation, perBatchSymbols);
        final int nestedPerBatchMark = perBatchSymbolMark();
        if (perBatchSymbols != null) {
            for (int i = 0, n = operation.inputCount(); i < n; i++) {
                if (operation.inputAt(i) instanceof SetOperationPlan branch
                        && !branch.isMerged()
                        && !branch.isSymbolRestorationRequired()
                        && !generator.sharedResults.isShared(branch)) {
                    pushPerBatchSymbolColumns(branch, perBatchSymbols, perBatchDrivers);
                }
            }
        }
        PlanRows left = null;
        PlanRows right = null;
        PhysicalSource<?> source = null;
        try {
            final boolean deferProjects = !operation.isMerged() && operation.getRightBranchSort() == null
                    && dictionaries == null && perBatchSymbols == null
                    && (deferOutput || consumer instanceof ProjectPlan || consumer instanceof FilterPlan);
            final boolean result = operation == state.deferredResultStage;
            left = unionBranch(operation.getLeft(), deferProjects, result);
            right = unionBranch(operation.getRight(), deferProjects, result);
            if (operation.getRightBranchSort() != null) {
                if (state.parallelism().isParallel()
                        && !delivery.isBrief()
                        && !isDeferred(right)
                        && !JoinStepRules.hasObservedDrivingPlan(operation.getRight(), state.observedDrivingPlans)) {
                    final PlanRows unsorted = right;
                    right = null;
                    right = parallelSorted(unsorted, operation.getRight(), orderIndex, isDescending, state.parallelism().getDrivers());
                } else {
                    right = right.serial();
                    right = sorted((Subplan) right, operation.getRight().getOutput(), orderIndex, isDescending);
                }
            }
            final int drivers = state.parallelism().getDrivers();
            final boolean canBeParallelUnion = !operation.isMerged()
                    && !JoinStepRules.hasObservedDrivingPlan(operation, state.observedDrivingPlans)
                    && (isDriven(left, drivers) || isDriven(right, drivers)) && !isDeferred(left) && !isDeferred(right);
            // At T=1 with per-batch SYMBOL keys, build PhysicalConcat (Subplan) directly so the join does not wrap
            // DriverRows(1) in DriverSegment.deliveredView (which overwrites branch 1+'s SymbolTable with branch 0's).
            final boolean useParallelUnion = canBeParallelUnion && !(perBatchSymbols != null && perBatchDrivers == 1);
            // Per-branch SYMBOL dictionaries are safe ONLY when neither this union nor any per-batch child crosses
            // FanOutInput or a DriverSegment gather boundary.
            final boolean canKeepPerBatch = perBatchSymbols != null
                    && top < base
                    && operation.getRightBranchSort() == null
                    && (perBatchDrivers > 1
                    ? useParallelUnion && drivers == perBatchDrivers
                      && (!isPerBatchSymbolPlan(left) || isDirectDriverRows(left, drivers))
                      && (!isPerBatchSymbolPlan(right) || isDirectDriverRows(right, drivers))
                    : perBatchDrivers == 1
                      && !useParallelUnion
                      && (!isPerBatchSymbolPlan(left) || left instanceof Subplan)
                      && (!isPerBatchSymbolPlan(right) || right instanceof Subplan));
            final IntList effectivePerBatch = canKeepPerBatch ? perBatchSymbols : null;
            ObjList<Handle<SharedDictionaries.Common>> effectiveDicts = dictionaries;
            ObjList<Handle<SharedDictionaries.Common>> fallbackDicts = null;
            if (perBatchSymbols != null && effectivePerBatch == null) {
                final int colCount = operation.getOutput().getColumnCount();
                fallbackDicts = new ObjList<>(colCount);
                fallbackDicts.setAll(colCount, null);
                for (int i = 0, n = perBatchSymbols.size(); i < n; i++) {
                    fallbackDicts.setQuick(perBatchSymbols.getQuick(i), new Handle<>("dictionary of a UNION"));
                }
                if (dictionaries == null) {
                    effectiveDicts = fallbackDicts;
                } else {
                    effectiveDicts = new ObjList<>(colCount);
                    for (int i = 0; i < colCount; i++) {
                        final Handle<SharedDictionaries.Common> fb = fallbackDicts.getQuick(i);
                        effectiveDicts.add(fb != null ? fb : dictionaries.getQuick(i));
                    }
                }
            }
            final GenericRecordMetadata metadata;
            if (operation.isCastRequired() || effectiveDicts != null) {
                metadata = castMetadata(operation, effectiveDicts, effectivePerBatch);
                final ObjList<Handle<SharedDictionaries.Common>> leftDicts = fallbackDicts != null
                        && dictionaries != null
                        && state.unionDictionaries.get(operation.getLeft()) == dictionaries
                        ? fallbackDicts : effectiveDicts;
                final ObjList<Handle<SharedDictionaries.Common>> rightDicts = fallbackDicts != null
                        && dictionaries != null
                        && state.unionDictionaries.get(operation.getRight()) == dictionaries
                        ? fallbackDicts : effectiveDicts;
                left = cast(left, operation.getLeft(), metadata, leftDicts, operation.getPosition());
                right = cast(right, operation.getRight(), metadata, rightDicts, operation.getRightPosition());
            } else {
                metadata = GenericRecordMetadata.copyOfNew(left.metadata());
            }
            metadata.setTimestampIndex(PhysicalProperties.timestampIndex(operation));
            // the label of the operation, which the physical source that combines the branches shows over them
            final ExplainNode node = new ExplainNode(operation.isMerged() ? "Merge Union All" : "Union All").output(metadata).keepRows();
            if (useParallelUnion) {
                left = DriverRows.of(generator, left, operation.getLeft(), drivers);
                right = DriverRows.of(generator, right, operation.getRight(), drivers);
                final DriverRows rows = DriverRows.ofUnion(generator, (DriverRows) left, (DriverRows) right, operation, metadata, node);
                left = right = null;
                try {
                    generator.attachLevel4RuntimeFilters(rows, operation);
                } catch (Throwable th) {
                    Misc.free(rows, th);
                    throw th;
                }
                final PlanRows driven = generator.driven(rows, base, top);
                if (effectivePerBatch != null) {
                    perBatchSymbolPlans.add(driven);
                }
                return driven;
            }
            left = left.serial();
            right = right.serial();
            final PhysicalPipeline first = ((Subplan) left).pipeline();
            final PhysicalPipeline second = ((Subplan) right).pipeline();
            if (operation.isMerged()) {
                node.detail("order", generator.explainer.orderText(operation.getOutput(), orderIndex, isDescending, false));
                if (delivery.isBrief() && state.parallelism().isSerialNoted()) {
                    node.choice(state.parallelism().serial("streams rows for a small LIMIT"));
                }
                source = PhysicalMerge.of(metadata, first, second, orderIndex, !isDescending);
            } else {
                source = PhysicalConcat.of(first, second);
            }
            left = right = null;
            source.show(node);
            final ObjList<PhysicalOperator<?>> ops = new ObjList<>();
            try {
                generator.attachLevel4RuntimeFilters(ops, metadata, operation);
            } catch (Throwable th) {
                Misc.freeObjList(ops, th);
                throw th;
            }
            final PhysicalSource<?> builtSource = source;
            source = null;
            final PlanRows serialOut = generator.pipeline(builtSource, metadata, base, top, null, ops);
            if (effectivePerBatch != null) {
                perBatchSymbolPlans.add(serialOut);
            }
            return serialOut;
        } catch (Throwable th) {
            Misc.free(source, th);
            Misc.free(left, th);
            Misc.free(right, th);
            throw th;
        } finally {
            popPerBatchSymbolColumns(nestedPerBatchMark);
        }
    }

    /**
     * Attempts to plan an ordered {@code UNION ALL} tree as a parallel range-partitioned merge
     * ({@link PhysicalParallelMerge}) wrapped directly in {@link DriverRows} so downstream stages fuse onto the same
     * parallel drivers. Returns {@code null} without mutating {@link GenerationState} when any eligibility rule is not
     * met (e.g., 1-thread fast path, brief {@code LIMIT}, unseekable branch, observed or fallible branch expression,
     * shared CTE branch, or unsorted right branch).
     */
    private @Nullable PlanRows tryParallelMerge(SetOperationPlan operation, int base, int top, int orderIndex, boolean isDescending,
                                                BatchDelivery delivery) throws SqlException {
        final boolean isParallel = state.parallelism().isParallel();
        final LimitPlan briefLimit = delivery.limit();
        final boolean isRepeatableBriefLimit = briefLimit != null
                && isRepeatableLimitBound(briefLimit.getLo())
                && (briefLimit.getHi() == null || isRepeatableLimitBound(briefLimit.getHi()));
        final LimitPlan runtimeBriefLimit = isRepeatableBriefLimit && BatchOperatorLowering.constantBounds(briefLimit) == null
                ? briefLimit
                : null;
        final boolean isConstantBriefLimit = briefLimit != null
                && (runtimeBriefLimit == null || BatchOpen.canSuspend(briefLimit.getLo(), briefLimit.getHi()));
        // On 1 driver, keep full scans and constant small LIMITs on PhysicalMerge, while enabling seekable
        // row-preserving LIMIT windows (e.g. LIMIT offset, hi; LIMIT -N; bind-variable LIMITs) to use O(K log N) seek.
        if ((!isParallel && !delivery.isLimited())
                || isConstantBriefLimit
                || operation.getRightBranchSort() != null
                || orderIndex < 0
                || state.parallelMergeDeclined.contains(operation)
                || state.context().getCairoEngine().getBatchTestHooks().isParallelMergeDeclined()
                || JoinStepRules.hasObservedDrivingPlan(operation, state.observedDrivingPlans)) {
            return null;
        }
        final ObjList<BranchSpec> specs = new ObjList<>();
        final ObjObjHashMap<SetOperationPlan, SetOperationPlan> parentOps = new ObjObjHashMap<>();
        if (collectMergeBranches(operation, orderIndex, isDescending, null, null, null, specs, parentOps) < 0 || specs.size() < 2) {
            return null;
        }
        // Phase 1: compile branch filters, projections, and cast layers into temporary physical operators without mutating
        // GenerationState, unionDictionaries, or SubqueryCatalog so any Rust-fallible, volatile, or server-call stage
        // declines cleanly and falls back to the serial merge path.
        final ObjObjHashMap<SetOperationPlan, ObjList<Handle<SharedDictionaries.Common>>> plannedDicts = new ObjObjHashMap<>();
        final ObjList<SetOperationPlan> plannedDictOps = new ObjList<>();
        planDictionaries(operation, orderIndex, isDescending, plannedDicts, plannedDictOps);
        final ObjList<CompiledBranch> compiled = new ObjList<>(specs.size());
        try {
            for (int b = 0, n = specs.size(); b < n; b++) {
                final BranchSpec spec = specs.getQuick(b);
                final RecordMetadata scanned = generator.segments.scanMetadata(spec.scan);
                final ObjList<PhysicalOperator<?>> stages = new ObjList<>();
                final ObjList<StageExplain> stageExplains = new ObjList<>();
                final ObjList<CastExplain> castExplains = new ObjList<>();
                final CompiledBranch compiledBranch = new CompiledBranch(spec, stages, stageExplains, castExplains);
                compiled.add(compiledBranch);
                RecordMetadata currentMeta = scanned;
                if (spec.scan.getResidual() != null) {
                    final PhysicalOperator<?> residualFilter = generator.describeFilter(spec.scan.getResidual(), null, spec.scan.getOutput(), currentMeta);
                    stages.add(residualFilter);
                    if (residualFilter.canFailMergeOrder()) {
                        markDeclinedUpToRoot(spec.ownerOp, parentOps);
                        freeCompiled(compiled, null);
                        return null;
                    }
                }
                for (int s = 0, sn = spec.stages.size(); s < sn; s++) {
                    final LogicalPlan stagePlan = spec.stages.getQuick(s);
                    final int beforeCount = stages.size();
                    currentMeta = generator.lowering.lowerDriverStageHidden(stagePlan, currentMeta, stages);
                    final int afterCount = stages.size();
                    for (int k = beforeCount; k < afterCount; k++) {
                        if (stages.getQuick(k).canFailMergeOrder()) {
                            markDeclinedUpToRoot(spec.ownerOp, parentOps);
                            freeCompiled(compiled, null);
                            return null;
                        }
                    }
                    if (afterCount > beforeCount) {
                        PhysicalOperator.joinLast(stages, beforeCount);
                        stageExplains.add(new StageExplain(stagePlan, afterCount - 1));
                    }
                }
                ObjList<Handle<SharedDictionaries.Common>> appliedDicts = null;
                for (CastLayer layer = spec.firstCast; layer != null; layer = layer.next) {
                    if (layer.targetMeta == null) {
                        layer.dicts = lookupDictionaries(layer.operation, plannedDicts);
                        layer.targetMeta = castMetadata(layer.operation, layer.dicts);
                    }
                    final ObjList<Handle<SharedDictionaries.Common>> layerDicts = layer.dicts;
                    final GenericRecordMetadata targetMeta = layer.targetMeta;
                    final ObjList<Handle<SharedDictionaries.Common>> missing = appliedDicts == layerDicts ? null : layerDicts;
                    if (missing != null || isCast(currentMeta, targetMeta)) {
                        final RecordMetadata fromMeta = currentMeta;
                        final PhysicalCast cast = PhysicalCast.of(fromMeta, targetMeta, layer.position, false, missing, state.scope());
                        stages.add(cast);
                        if (cast.canFailMergeOrder()) {
                            markDeclinedUpToRoot(layer.operation, parentOps);
                            freeCompiled(compiled, null);
                            return null;
                        }
                        castExplains.add(new CastExplain(cast, layer.sourceOutput, fromMeta, targetMeta, missing));
                        currentMeta = targetMeta;
                    }
                    if (layerDicts != null) {
                        appliedDicts = layerDicts;
                    }
                }
                compiledBranch.finalMeta = currentMeta;
                if (!isParallel && (spec.scan.getResidual() != null || !ChainTraits.ofPhysical(stages).isRowPreserving())) {
                    freeCompiled(compiled, null);
                    return null;
                }
            }
        } catch (Throwable th) {
            freeCompiled(compiled, th);
            throw th;
        }

        // Phase 2: every compiled operator is merge-order safe; commit dictionaries, build scans, and attach EXPLAIN.
        for (int i = 0, n = plannedDictOps.size(); i < n; i++) {
            final SetOperationPlan op = plannedDictOps.getQuick(i);
            state.unionDictionaries.put(op, plannedDicts.get(op));
        }
        final ObjList<PhysicalParallelMerge.Branch> branches = new ObjList<>(compiled.size());
        final int drivers = state.parallelism().getDrivers();
        final GenericRecordMetadata metadata;
        final PhysicalParallelMerge merge;
        final ExplainNode node;
        try {
            final RecordMetadata firstBranchMeta = compiled.getQuick(0).finalMeta;
            for (int b = 0, n = compiled.size(); b < n; b++) {
                final CompiledBranch cb = compiled.getQuick(b);
                final BranchSpec spec = cb.spec;
                final JoinScan joinScan = generator.segments.scan(spec.scan, true);
                TimeSide.Table table = null;
                try {
                    final RecordMetadata scanned = joinScan.getMetadata();
                    final IntList allCols = new IntList(scanned.getColumnCount());
                    for (int c = 0, cn = scanned.getColumnCount(); c < cn; c++) {
                        allCols.add(c);
                    }
                    final TimeRight right = TimeRight.of(scanned, JoinKeyColumns.NONE, allCols);
                    final ExplainNode scanNode = joinScan.show(generator.explainer.explainScan(
                            spec.scan, spec.scan.getResidual(), state.context().isOverriddenIntrinsics(spec.scan.getTableToken())));
                    table = TimeSide.Table.ofDictionariesOnly(generator.configuration, joinScan, spec.scan.getResidual(), spec.scan.getOutput(),
                            right, scanned, null, state.scope());
                    if (table.getDictionaryConjuncts().size() > 0) {
                        scanNode.predicate("dictionary filter", generator.printer.conjunctionText(table.getDictionaryConjuncts()));
                    }
                    for (int s = 0, sn = cb.stageExplains.size(); s < sn; s++) {
                        final StageExplain se = cb.stageExplains.getQuick(s);
                        generator.lowering.explain(se.plan, null, cb.stages.getQuick(se.ownerIndex));
                    }
                    for (int c = 0, cn = cb.castExplains.size(); c < cn; c++) {
                        final CastExplain ce = cb.castExplains.getQuick(c);
                        try {
                            ce.cast.show(generator.explainer.explainCast(ce.sourceOutput, ce.targetMeta,
                                    castColumnPredicate.of(ce.fromMeta, ce.targetMeta, ce.missing)));
                        } finally {
                            castColumnPredicate.clear();
                        }
                    }
                    final ObjList<PhysicalOperator<?>> stages = cb.stages;
                    cb.stages = null;
                    branches.add(new PhysicalParallelMerge.Branch(table, stages));
                } catch (Throwable th) {
                    if (table != null) {
                        Misc.free(table, th);
                    } else {
                        Misc.free(joinScan, th);
                    }
                    throw th;
                }
            }
            metadata = operation.isCastRequired()
                    ? castMetadata(operation, state.unionDictionaries.get(operation))
                    : GenericRecordMetadata.copyOfNew(firstBranchMeta);
            metadata.setTimestampIndex(PhysicalProperties.timestampIndex(operation));
            node = new ExplainNode("Merge Union All")
                    .detail("order", generator.explainer.orderText(operation.getOutput(), orderIndex, isDescending, false))
                    .output(metadata).keepRows();
            if (drivers > 1) {
                node.choice(state.parallelism().parallel("merges time ranges in parallel"));
            }
            merge = new PhysicalParallelMerge(branches, metadata, orderIndex, !isDescending, drivers, runtimeBriefLimit);
        } catch (Throwable th) {
            freeCompiled(compiled, th);
            Misc.freeObjList(branches, th);
            throw th;
        }
        DriverRows rows = null;
        try {
            merge.show(node);
            rows = new DriverRows(generator, merge, operation, metadata, drivers, "restores merge order");
            generator.attachLevel4RuntimeFilters(rows, operation);
        } catch (Throwable th) {
            if (rows != null) {
                Misc.free(rows, th);
            } else {
                Misc.free(merge, th);
            }
            throw th;
        }
        return generator.driven(rows, base, top);
    }

    private static boolean isRepeatableLimitBound(BoundExpression bound) {
        return LogicalPlans.isStableWithinExecution(bound)
                && !PlanRules.readsSubquery(bound)
                && !SqlExecutionRequirements.isObserved(bound);
    }

    private static void freeCompiled(ObjList<CompiledBranch> compiled, @Nullable Throwable primary) {
        Throwable failure = primary;
        for (int i = 0, n = compiled.size(); i < n; i++) {
            final CompiledBranch cb = compiled.getQuick(i);
            if (cb.stages != null) {
                failure = Misc.freeObjListBestEffort(failure, cb.stages);
                cb.stages = null;
            }
        }
        if (primary == null) {
            CairoException.rethrowCleanupFailure(failure);
        }
    }

    private @Nullable ObjList<Handle<SharedDictionaries.Common>> lookupDictionaries(
            SetOperationPlan op,
            ObjObjHashMap<SetOperationPlan, ObjList<Handle<SharedDictionaries.Common>>> planned) {
        final ObjList<Handle<SharedDictionaries.Common>> dicts = planned.get(op);
        return dicts != null ? dicts : state.unionDictionaries.get(op);
    }

    private void planDictionaries(
            SetOperationPlan operation,
            int orderIndex,
            boolean isDescending,
            ObjObjHashMap<SetOperationPlan, ObjList<Handle<SharedDictionaries.Common>>> planned,
            ObjList<SetOperationPlan> plannedOps) {
        ObjList<Handle<SharedDictionaries.Common>> dictionaries = lookupDictionaries(operation, planned);
        if (dictionaries == null) {
            final IntList symbolColumns = operation.getSymbolColumns();
            if (operation.isSymbolRestorationRequired() && symbolColumns.size() > 0) {
                dictionaries = new ObjList<>();
                dictionaries.setAll(operation.getOutput().getColumnCount(), null);
                for (int i = 0, n = symbolColumns.size(); i < n; i++) {
                    dictionaries.setQuick(symbolColumns.getQuick(i), new Handle<>("dictionary of a UNION"));
                }
                planned.put(operation, dictionaries);
                plannedOps.add(operation);
            }
        }
        if (dictionaries != null) {
            for (int i = 0, n = operation.inputCount(); i < n; i++) {
                if (operation.inputAt(i) instanceof SetOperationPlan branch
                        && !branch.isSymbolRestorationRequired()
                        && !generator.sharedResults.isShared(branch)) {
                    if (planned.get(branch) == null) {
                        plannedOps.add(branch);
                    }
                    planned.put(branch, dictionaries);
                }
            }
        }
        if (canFlattenChild(operation.getLeft(), orderIndex, isDescending)) {
            planDictionaries((SetOperationPlan) operation.getLeft(), orderIndex, isDescending, planned, plannedOps);
        }
        if (canFlattenChild(operation.getRight(), orderIndex, isDescending)) {
            planDictionaries((SetOperationPlan) operation.getRight(), orderIndex, isDescending, planned, plannedOps);
        }
    }

    private boolean canFlattenChild(LogicalPlan child, int orderIndex, boolean isDescending) {
        return child instanceof SetOperationPlan set
                && set.getOperation() == SetOperationKind.UNION_ALL
                && set.isMerged()
                && set.getRightBranchSort() == null
                && !generator.sharedResults.isShared(set)
                && (state.runtimeFilters == null || !state.runtimeFilters.hasTargets(set))
                && (set.getRequestedOrderDirection() == SortDirection.DESCENDING) == isDescending
                && set.getOutput().getColumnIndexById(set.getRequestedOrderColumnId()) == orderIndex;
    }

    private void markDeclinedUpToRoot(@Nullable SetOperationPlan op, ObjObjHashMap<SetOperationPlan, SetOperationPlan> parentOps) {
        for (SetOperationPlan cur = op; cur != null; cur = parentOps.get(cur)) {
            state.parallelMergeDeclined.add(cur);
        }
    }

    /**
     * Collects flattened parallel-merge leaves top-down in O(N), threading shared {@link CastLayer} chains and
     * returning {@code -1} on ineligibility (recording {@code op} in {@link GenerationState#parallelMergeDeclined}),
     * {@code 0} when valid with no narrowed timestamp, or {@code 1} when valid and a branch narrowed {@code TIMESTAMP_NS}
     * to {@code TIMESTAMP}.
     */
    private int collectMergeBranches(
            SetOperationPlan op,
            int expectedOrderIndex,
            boolean expectedDescending,
            @Nullable ObjList<Handle<SharedDictionaries.Common>> inheritedExistingDicts,
            @Nullable SetOperationPlan inheritedDictOwner,
            @Nullable CastLayer outerCast,
            ObjList<BranchSpec> out,
            ObjObjHashMap<SetOperationPlan, SetOperationPlan> parentOps
    ) {
        if (state.parallelMergeDeclined.contains(op)) {
            return -1;
        }
        final LogicalPlan left = op.getLeft();
        final LogicalPlan right = op.getRight();
        final int targetTsType;
        if (op.isCastRequired()) {
            targetTsType = op.getCastTypes().getQuick(expectedOrderIndex);
            if (!ColumnType.isTimestamp(targetTsType)) {
                state.parallelMergeDeclined.add(op);
                return -1;
            }
            if (ColumnType.isTimestampNano(targetTsType)
                    && (ColumnType.isTimestampMicro(left.getOutput().getColumnType(expectedOrderIndex))
                    || ColumnType.isTimestampMicro(right.getOutput().getColumnType(expectedOrderIndex)))) {
                state.parallelMergeDeclined.add(op);
                return -1;
            }
        } else {
            targetTsType = ColumnType.UNDEFINED;
        }

        final ObjList<Handle<SharedDictionaries.Common>> opExistingDicts = inheritedExistingDicts != null
                ? inheritedExistingDicts
                : state.unionDictionaries.get(op);
        final SetOperationPlan opDictOwner = opExistingDicts != null
                ? null
                : (inheritedDictOwner != null ? inheritedDictOwner
                   : (op.isSymbolRestorationRequired() && op.getSymbolColumns().size() > 0 ? op : null));
        final boolean opHasDicts = opExistingDicts != null || opDictOwner != null;

        final boolean flattenLeft = canFlattenChild(left, expectedOrderIndex, expectedDescending);
        final boolean flattenRight = canFlattenChild(right, expectedOrderIndex, expectedDescending);
        final boolean leftInheritsDicts = opHasDicts && left instanceof SetOperationPlan lSet
                && !lSet.isSymbolRestorationRequired() && !generator.sharedResults.isShared(lSet);
        final boolean rightInheritsDicts = opHasDicts && right instanceof SetOperationPlan rSet
                && !rSet.isSymbolRestorationRequired() && !generator.sharedResults.isShared(rSet);

        final CastLayer leftCast = needsSideCast(op, left, flattenLeft, leftInheritsDicts, opExistingDicts, opDictOwner)
                ? new CastLayer(op, left.getOutput(), op.getPosition(), outerCast)
                : outerCast;
        final CastLayer rightCast = needsSideCast(op, right, flattenRight, rightInheritsDicts, opExistingDicts, opDictOwner)
                ? new CastLayer(op, right.getOutput(), op.getRightPosition(), outerCast)
                : outerCast;

        boolean leftNarrowed;
        if (flattenLeft) {
            final SetOperationPlan leftOp = (SetOperationPlan) left;
            parentOps.put(leftOp, op);
            final int res = collectMergeBranches(
                    leftOp,
                    expectedOrderIndex,
                    expectedDescending,
                    leftInheritsDicts ? opExistingDicts : null,
                    leftInheritsDicts ? opDictOwner : null,
                    leftCast,
                    out,
                    parentOps
            );
            if (res < 0) {
                state.parallelMergeDeclined.add(op);
                return -1;
            }
            leftNarrowed = res > 0;
        } else {
            final BranchSpec spec = resolveBranch(left, expectedOrderIndex, op, leftCast);
            if (spec == null) {
                state.parallelMergeDeclined.add(op);
                return -1;
            }
            out.add(spec);
            leftNarrowed = spec.hasNarrowedTs;
        }

        boolean rightNarrowed;
        if (flattenRight) {
            final SetOperationPlan rightOp = (SetOperationPlan) right;
            parentOps.put(rightOp, op);
            final int res = collectMergeBranches(
                    rightOp,
                    expectedOrderIndex,
                    expectedDescending,
                    rightInheritsDicts ? opExistingDicts : null,
                    rightInheritsDicts ? opDictOwner : null,
                    rightCast,
                    out,
                    parentOps
            );
            if (res < 0) {
                state.parallelMergeDeclined.add(op);
                return -1;
            }
            rightNarrowed = res > 0;
        } else {
            final BranchSpec spec = resolveBranch(right, expectedOrderIndex, op, rightCast);
            if (spec == null) {
                state.parallelMergeDeclined.add(op);
                return -1;
            }
            out.add(spec);
            rightNarrowed = spec.hasNarrowedTs;
        }

        if (op.isCastRequired()) {
            // Rejects timestamp cast layers that widen a branch whose timestamp was already narrowed
            // from TIMESTAMP_NS to TIMESTAMP, which would break MergeRanges split monotonicity.
            if (ColumnType.isTimestampNano(targetTsType)) {
                if (leftNarrowed || rightNarrowed) {
                    state.parallelMergeDeclined.add(op);
                    return -1;
                }
            } else if (ColumnType.isTimestampMicro(targetTsType)) {
                if (ColumnType.isTimestampNano(left.getOutput().getColumnType(expectedOrderIndex))) {
                    leftNarrowed = true;
                }
                if (ColumnType.isTimestampNano(right.getOutput().getColumnType(expectedOrderIndex))) {
                    rightNarrowed = true;
                }
            }
        }
        return (leftNarrowed || rightNarrowed) ? 1 : 0;
    }

    private boolean needsSideCast(
            SetOperationPlan op,
            LogicalPlan side,
            boolean isFlattenedSide,
            boolean sideInheritsDicts,
            @Nullable ObjList<Handle<SharedDictionaries.Common>> opExistingDicts,
            @Nullable SetOperationPlan opDictOwner
    ) {
        if (!op.isCastRequired()) {
            return false;
        }
        final boolean opHasDicts = opExistingDicts != null || opDictOwner != null;
        if (opHasDicts && (!isFlattenedSide || !sideInheritsDicts || !((SetOperationPlan) side).isCastRequired())) {
            return true;
        }
        if (opDictOwner != null) {
            symbolColumnsBuf.clear();
            final IntList symCols = opDictOwner.getSymbolColumns();
            for (int i = 0, n = symCols.size(); i < n; i++) {
                symbolColumnsBuf.set(symCols.getQuick(i));
            }
        }
        final OutputSchema sideOutput = side.getOutput();
        final IntList castTypes = op.getCastTypes();
        for (int i = 0, n = sideOutput.getColumnCount(); i < n; i++) {
            if (opExistingDicts != null ? opExistingDicts.getQuick(i) != null
                    : opDictOwner != null && symbolColumnsBuf.get(i)) {
                continue;
            }
            if (sideOutput.getColumnType(i) != castTypes.getQuick(i)) {
                return true;
            }
        }
        return false;
    }

    private @Nullable BranchSpec resolveBranch(LogicalPlan branchRoot, int orderIndex, SetOperationPlan ownerOp, @Nullable CastLayer firstCast) {
        if (orderIndex < 0 || orderIndex >= branchRoot.getOutput().getColumnCount()) {
            return null;
        }
        int colId = branchRoot.getOutput().getColumnId(orderIndex);
        boolean hasNarrowedTs = false;
        final ObjList<LogicalPlan> stages = new ObjList<>();
        LogicalPlan node = branchRoot;
        while (true) {
            if (generator.sharedResults.isShared(node)
                    || (state.runtimeFilters != null && state.runtimeFilters.hasTargets(node))) {
                return null;
            }
            switch (node) {
                case FilterPlan filter -> {
                    if (filter.getAlgorithm() == FilterPlan.Algorithm.FOLDED_TRUE) {
                        node = filter.getChild();
                        continue;
                    }
                    if (PlanRules.isGate(filter.getAlgorithm())
                            || !generator.segments.runsInDrivers(filter)
                            || BatchOpen.canSuspend(filter.getPredicate(), null)) {
                        return null;
                    }
                    if (PlanRules.predicateScan(filter) == null) {
                        if (!JoinStepRules.isReplayableExpression(filter.getPredicate())) {
                            return null;
                        }
                        stages.add(filter);
                    }
                    node = filter.getChild();
                }
                case ProjectPlan project -> {
                    if (!generator.segments.runsInDrivers(project)
                            || PlanRules.hasLiveGetter(project)
                            || PlanRules.hasWalWait(project)
                            || BatchOpen.canSuspend(project.getExpressions())) {
                        return null;
                    }
                    final int tsOutIdx = project.getOutput().getColumnIndexById(colId);
                    if (tsOutIdx < 0) {
                        return null;
                    }
                    final BoundExpression tsExpr = project.getExpressions().getQuick(tsOutIdx);
                    final int nextColId = traceTimestampColumnId(tsExpr);
                    if (nextColId < 0) {
                        return null;
                    }
                    if (tsExpr instanceof FunctionExpression call) {
                        final int fromType = call.argumentAt(0).getDataType();
                        final int toType = call.getDataType();
                        if (ColumnType.isTimestampNano(fromType) && ColumnType.isTimestampMicro(toType)) {
                            hasNarrowedTs = true;
                        } else if (ColumnType.isTimestampMicro(fromType) && ColumnType.isTimestampNano(toType)) {
                            // Widening micro -> nano can overflow and breaks stacked ns -> us -> ns.
                            return null;
                        }
                    }
                    final ObjList<BoundExpression> exprs = project.getExpressions();
                    for (int i = 0, n = exprs.size(); i < n; i++) {
                        if (!JoinStepRules.isReplayableExpression(exprs.getQuick(i))) {
                            return null;
                        }
                    }
                    stages.add(project);
                    colId = nextColId;
                    node = project.getChild();
                }
                case SortPlan sort -> {
                    if (sort.requiresSort()) {
                        return null;
                    }
                    node = sort.getChild();
                }
                case ScanPlan scan -> {
                    if (scan.getAccessPath() != ScanPlan.AccessPath.PAGE_FRAMES
                            || PlanRules.isEmpty(scan)
                            || scan.isUpdate()
                            || scan.getTableToken().isLiveView()
                            || generator.planTables.of(scan).hasParquetConvertedColumns()
                            || generator.sharedResults.isSharedUpTo(branchRoot, scan)) {
                        return null;
                    }
                    if (scan.getIntervalScan() == ScanPlan.IntervalScan.RUNTIME
                            && BatchOpen.canSuspend(scan.getIntervalPredicate(), null)) {
                        return null;
                    }
                    final int scanTsIdx = scan.getOutput().getTimestampIndex();
                    if (scanTsIdx < 0
                            || scan.getNativeTimestampColumnId() != colId
                            || scan.getOutput().getColumnId(scanTsIdx) != colId) {
                        return null;
                    }
                    if (scan.getResidual() != null
                            && (PlanRules.isGate(scan.getResidualAlgorithm())
                            || BatchOpen.canSuspend(scan.getResidual(), null)
                            || !JoinStepRules.isReplayableExpression(scan.getResidual()))) {
                        return null;
                    }
                    for (int lo = 0, hi = stages.size() - 1; lo < hi; lo++, hi--) {
                        final LogicalPlan tmp = stages.getQuick(lo);
                        stages.setQuick(lo, stages.getQuick(hi));
                        stages.setQuick(hi, tmp);
                    }
                    return new BranchSpec(scan, stages, hasNarrowedTs, ownerOp, firstCast);
                }
                default -> {
                    return null;
                }
            }
        }
    }

    private static boolean isOrderPreservingTimestampCast(BoundExpression expr) {
        return expr instanceof FunctionExpression call
                && call.getOverload().getScalarLowering() == ScalarLowering.Operation.CAST
                && ColumnType.isTimestamp(call.getDataType())
                && call.getArgumentCount() >= 1
                && call.argumentAt(0) instanceof ColumnExpression arg
                && arg.isDirectReference()
                && !arg.isCast()
                && ColumnType.isTimestamp(arg.getDataType());
    }

    private static int traceTimestampColumnId(BoundExpression expr) {
        if (expr instanceof ColumnExpression column && column.isDirectReference() && !column.isCast()) {
            return column.getColumnId();
        }
        if (isOrderPreservingTimestampCast(expr)) {
            return ((ColumnExpression) ((FunctionExpression) expr).argumentAt(0)).getColumnId();
        }
        return -1;
    }

    private DriverRows parallelSorted(PlanRows rows, LogicalPlan plan, int index, boolean isDescending, int drivers) throws SqlException {
        final DriverRows driven = DriverRows.ofInput(generator, rows, plan, drivers);
        PhysicalSegment segment = null;
        PhysicalSortedInput input = null;
        try {
            final RecordMetadata metadata = driven.metadata();
            final IntList keys = new IntList(1);
            keys.add(isDescending ? -index - 1 : index + 1);
            final ExplainNode partialNode = new ExplainNode("Partial Sort").workers(drivers).output(plan.getOutput());
            final ExplainNode node = new ExplainNode("Sort")
                    .detail("keys", generator.explainer.orderText(plan.getOutput(), index, isDescending, true))
                    .output(plan.getOutput()).keepRows().workers(drivers);
            segment = driven.collectLocally();
            input = new PhysicalSortedInput(segment, metadata, keys, null,
                    PhysicalSortedInput.InputOrder.NONE, PhysicalSortedInput.TieOrder.INPUT, partialNode);
            segment = null;
            input.show(node);
            final PhysicalSortedInput ownedInput = input;
            input = null;
            return new DriverRows(generator, ownedInput, plan, metadata, drivers, "restores sort order");
        } catch (Throwable th) {
            if (input != null) {
                Misc.free(input, th);
            } else if (segment != null) {
                Misc.free(segment, th);
            } else {
                Misc.free(driven, th);
            }
            throw th;
        }
    }

    /**
     * The rows of {@code rows}, those of {@code output}, sorted by column {@code index}. The rows stay the caller's on
     * failure.
     */
    private Subplan sorted(Subplan rows, OutputSchema output, int index, boolean isDescending) {
        final IntList keys = new IntList(1);
        keys.add(isDescending ? -index - 1 : index + 1);
        final ObjList<PhysicalOperator<?>> stages = new ObjList<>(1);
        final PhysicalSort sort = new PhysicalSort(rows.metadata(), keys);
        boolean isSortOwned = true;
        try {
            sort.show(new ExplainNode("Sort").detail("keys", generator.explainer.orderText(output, index, isDescending, true)).output(output).keepRows());
            stages.add(sort);
            final PhysicalPipeline pipeline = PhysicalPipeline.of(rows.pipeline(), stages);
            isSortOwned = false;
            return new Subplan(pipeline, rows.metadata());
        } catch (Throwable th) {
            if (isSortOwned) {
                Misc.free(sort, th);
            }
            throw th;
        }
    }

    private static final class BranchSpec {
        final @Nullable CastLayer firstCast;
        final boolean hasNarrowedTs;
        final SetOperationPlan ownerOp;
        final ScanPlan scan;
        final ObjList<LogicalPlan> stages;

        BranchSpec(ScanPlan scan, ObjList<LogicalPlan> stages, boolean hasNarrowedTs, SetOperationPlan ownerOp, @Nullable CastLayer firstCast) {
            this.scan = scan;
            this.stages = stages;
            this.hasNarrowedTs = hasNarrowedTs;
            this.ownerOp = ownerOp;
            this.firstCast = firstCast;
        }
    }

    private static final class CastColumnPredicate implements IntPredicate {
        private RecordMetadata fromMeta;
        private @Nullable ObjList<Handle<SharedDictionaries.Common>> missing;
        private RecordMetadata targetMeta;

        void clear() {
            this.fromMeta = null;
            this.targetMeta = null;
            this.missing = null;
        }

        IntPredicate of(RecordMetadata fromMeta, RecordMetadata targetMeta, @Nullable ObjList<Handle<SharedDictionaries.Common>> missing) {
            this.fromMeta = fromMeta;
            this.targetMeta = targetMeta;
            this.missing = missing;
            return this;
        }

        @Override
        public boolean test(int index) {
            return fromMeta.getColumnType(index) != targetMeta.getColumnType(index)
                    || missing != null && missing.getQuick(index) != null;
        }
    }

    private static final class CastLayer {
        final @Nullable CastLayer next;
        final SetOperationPlan operation;
        final int position;
        final OutputSchema sourceOutput;
        @Nullable ObjList<Handle<SharedDictionaries.Common>> dicts;
        @Nullable GenericRecordMetadata targetMeta;

        CastLayer(SetOperationPlan operation, OutputSchema sourceOutput, int position, @Nullable CastLayer next) {
            this.operation = operation;
            this.sourceOutput = sourceOutput;
            this.position = position;
            this.next = next;
        }
    }

    private record StageExplain(LogicalPlan plan, int ownerIndex) {
    }

    private record CastExplain(PhysicalCast cast, OutputSchema sourceOutput, RecordMetadata fromMeta,
                               RecordMetadata targetMeta,
                               @Nullable ObjList<Handle<SharedDictionaries.Common>> missing) {
    }

    private static final class CompiledBranch {
        final ObjList<CastExplain> castExplains;
        final BranchSpec spec;
        final ObjList<StageExplain> stageExplains;
        RecordMetadata finalMeta;
        @Nullable ObjList<PhysicalOperator<?>> stages;

        CompiledBranch(BranchSpec spec, ObjList<PhysicalOperator<?>> stages, ObjList<StageExplain> stageExplains,
                       ObjList<CastExplain> castExplains) {
            this.spec = spec;
            this.stages = stages;
            this.stageExplains = stageExplains;
            this.castExplains = castExplains;
        }
    }
}
