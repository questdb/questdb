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

import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.expr.PhysicalDynamicFilter;
import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.griffin.batch.join.ScanRuntimeFilter;
import io.questdb.griffin.batch.scan.BatchScanProvider;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TableFunctionSources;
import io.questdb.griffin.optimiser.RuntimeFilterCatalog;
import io.questdb.griffin.optimiser.RuntimeFilterCatalog.CompositeGroup;
import io.questdb.griffin.optimiser.RuntimeFilterCatalog.Condition;
import io.questdb.griffin.optimiser.RuntimeFilterCatalog.ConsumerTarget;
import io.questdb.griffin.optimiser.RuntimeFilterCatalog.Placement;
import io.questdb.griffin.optimiser.RuntimeFilterCatalog.RuntimeFilterPlan;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanTables;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

/**
 * Plan-generation registry mapping {@link RuntimeFilterCatalog} entries to immutable {@link RuntimeFilterSpec}s,
 * scan-level {@link ScanRuntimeFilter} attachments, and {@link PhysicalDynamicFilter} operators.
 * <p>
 * Lives strictly within one {@link BatchPlanGenerator#generatePlan} call via {@link GenerationState} and is never
 * retained by the generated {@link PhysicalPlan}.
 */
final class RuntimeFilterRegistry {
    private final RuntimeFilterCatalog catalog;
    private final ObjObjHashMap<CompositeGroup, RuntimeFilterSpec> compositeSpecs = new ObjObjHashMap<>();
    private final ObjHashSet<FunctionSourcePlan> parquetFunctionLeaves = new ObjHashSet<>();
    private final PlanTables planTables;
    private final ObjObjHashMap<RuntimeFilterPlan, RuntimeFilterSpec> singleSpecs = new ObjObjHashMap<>();
    private final StringSink sink = new StringSink();

    RuntimeFilterRegistry(
            RuntimeFilterCatalog catalog,
            PlanTables planTables,
            TableFunctionSources functionSources,
            SqlExecutionContext executionContext
    ) throws SqlException {
        this.catalog = catalog;
        this.planTables = planTables;
        final ObjHashSet<FunctionSourcePlan> inspected = new ObjHashSet<>();
        final ObjList<RuntimeFilterPlan> plans = catalog.getFilters();
        for (int i = 0, n = plans.size(); i < n; i++) {
            final ObjList<ConsumerTarget> targets = plans.getQuick(i).getTargets();
            for (int j = 0, m = targets.size(); j < m; j++) {
                final LogicalPlan targetPlan = targets.getQuick(j).getTargetPlan();
                if (targetPlan instanceof FunctionSourcePlan fn && inspected.add(fn)) {
                    if (functionSources.peekSourceFactory(fn, executionContext) instanceof BatchScanProvider provider
                            && provider.isParquetRead()) {
                        parquetFunctionLeaves.add(fn);
                    }
                }
            }
        }
    }

    RuntimeFilterCatalog getCatalog() {
        return catalog;
    }

    /**
     * Builds a Level-4 {@link PhysicalDynamicFilter} for all {@link Placement#ABOVE_OPERATOR} targets attached to
     * {@code targetPlan}, or returns {@code null} when none target it.
     */
    @Nullable PhysicalDynamicFilter buildLevel4Filter(LogicalPlan targetPlan, RecordMetadata metadata, boolean isInDriver) {
        final ObjList<ConsumerTarget> targets = catalog.getTargetsFor(targetPlan);
        if (targets == null) {
            return null;
        }
        final OutputSchema schema = targetPlan.getOutput();
        final ObjList<CompositeGroup> groups = catalog.getCompositeGroupsFor(targetPlan);
        final ObjHashSet<ConsumerTarget> groupedTargets = new ObjHashSet<>();
        final ObjList<PhysicalDynamicFilter.Binding> bindings = new ObjList<>();
        sink.clear();

        if (groups != null) {
            for (int g = 0, ng = groups.size(); g < ng; g++) {
                final CompositeGroup group = groups.getQuick(g);
                if (group.getPlacement() != Placement.ABOVE_OPERATOR || !isCompositeGroupActive(group, false)) {
                    continue;
                }
                final ObjList<ConsumerTarget> members = group.getTargets();
                final IntList keyCols = new IntList(members.size());
                final IntList keyTypes = new IntList(members.size());
                boolean isValid = true;
                for (int m = 0, nm = members.size(); m < nm; m++) {
                    final ConsumerTarget member = members.getQuick(m);
                    final int colIdx = schema.getColumnIndexById(member.getTargetColumnId());
                    if (colIdx < 0 || colIdx >= metadata.getColumnCount()) {
                        isValid = false;
                        break;
                    }
                    final int colType = metadata.getColumnType(colIdx);
                    if (isNativeTextKey(colType)) {
                        isValid = false;
                        break;
                    }
                    keyCols.add(colIdx);
                    keyTypes.add(colType);
                }
                if (!isValid) {
                    continue;
                }
                for (int m = 0, nm = members.size(); m < nm; m++) {
                    groupedTargets.add(members.getQuick(m));
                }
                final RuntimeFilterSpec spec = specOf(group);
                final Handle<RuntimeFilter.ConsumerStats> statsHandle = new Handle<>("rf stats " + spec.getLabel());
                bindings.add(new PhysicalDynamicFilter.Binding(
                        spec,
                        statsHandle,
                        keyCols,
                        keyTypes
                ));
                if (sink.length() > 0) {
                    sink.put(", ");
                }
                appendCompositeExplain(spec, keyCols, metadata);
            }
        }

        for (int i = 0, n = targets.size(); i < n; i++) {
            final ConsumerTarget target = targets.getQuick(i);
            if (target.getPlacement() != Placement.ABOVE_OPERATOR || groupedTargets.contains(target)) {
                continue;
            }
            final int colIdx = schema.getColumnIndexById(target.getTargetColumnId());
            if (colIdx < 0 || colIdx >= metadata.getColumnCount()) {
                continue;
            }
            final int colType = metadata.getColumnType(colIdx);
            if (isNativeTextKey(colType)) {
                continue;
            }
            final RuntimeFilterSpec spec = specOf(target.getFilter());
            final IntList keyCols = new IntList(1);
            final IntList keyTypes = new IntList(1);
            keyCols.add(colIdx);
            keyTypes.add(colType);
            final Handle<RuntimeFilter.ConsumerStats> statsHandle = new Handle<>("rf stats " + spec.getLabel());
            bindings.add(new PhysicalDynamicFilter.Binding(
                    spec,
                    statsHandle,
                    keyCols,
                    keyTypes
            ));
            if (sink.length() > 0) {
                sink.put(", ");
            }
            appendSingleExplain(spec, metadata.getColumnName(colIdx), false, false, true);
        }

        if (bindings.size() == 0) {
            return null;
        }
        return new PhysicalDynamicFilter(
                metadata.getColumnCount(),
                bindings,
                null,
                false,
                null,
                isInDriver,
                true,
                sink.toString(),
                schema
        );
    }

    /**
     * Builds scan-level runtime filter attachments (Levels 1-2) and the optional Level-3
     * {@link PhysicalDynamicFilter} for a leaf scan ({@code ScanPlan} or {@code BatchScanProvider}
     * {@code FunctionSourcePlan}). Returns {@code null} when no {@link Placement#LEAF_SCAN} targets attach.
     */
    @Nullable LeafAttachment buildLeafAttachment(
            LogicalPlan leaf,
            RecordMetadata metadata,
            @Nullable IntList sourceColumnIndexes,
            boolean isParquetRead,
            boolean isLateColumnsAllowed,
            @Nullable IntHashSet consumedColumns
    ) {
        final ObjList<ConsumerTarget> targets = catalog.getTargetsFor(leaf);
        if (targets == null) {
            return null;
        }
        final OutputSchema schema = leaf.getOutput();
        final ObjList<CompositeGroup> groups = catalog.getCompositeGroupsFor(leaf);
        final ObjHashSet<ConsumerTarget> groupedForLate = new ObjHashSet<>();
        final ObjList<ScanRuntimeFilter> scanFilters = new ObjList<>();
        final ObjList<PhysicalDynamicFilter.Binding> lateBindings = new ObjList<>();
        final IntHashSet lateKeyCols = new IntHashSet();
        sink.clear();

        // 1. Register composite-key groups first so native scans can skip unused per-key filters covered by a composite group.
        if (groups != null) {
            for (int g = 0, ng = groups.size(); g < ng; g++) {
                final CompositeGroup group = groups.getQuick(g);
                if (group.getPlacement() != Placement.LEAF_SCAN || !isCompositeGroupActive(group, isParquetRead)) {
                    continue;
                }
                final ObjList<ConsumerTarget> members = group.getTargets();
                final IntList keyCols = new IntList(members.size());
                final IntList keyTypes = new IntList(members.size());
                boolean isValid = true;
                for (int m = 0, nm = members.size(); m < nm; m++) {
                    final ConsumerTarget member = members.getQuick(m);
                    final int colIdx = schema.getColumnIndexById(member.getTargetColumnId());
                    if (!member.canLateFilter() || colIdx < 0 || colIdx >= metadata.getColumnCount()) {
                        isValid = false;
                        break;
                    }
                    final int colType = metadata.getColumnType(colIdx);
                    if (!isParquetRead && isNativeTextKey(colType)) {
                        isValid = false;
                        break;
                    }
                    keyCols.add(colIdx);
                    keyTypes.add(colType);
                }
                if (!isValid) {
                    continue;
                }
                for (int m = 0, nm = members.size(); m < nm; m++) {
                    groupedForLate.add(members.getQuick(m));
                    lateKeyCols.add(keyCols.getQuick(m));
                }
                final RuntimeFilterSpec compSpec = specOf(group);
                final Handle<RuntimeFilter.ConsumerStats> compStatsHandle = new Handle<>("rf stats " + compSpec.getLabel());
                // Register composite stats on scan so EXPLAIN ANALYZE reports it on the Table Scan node.
                scanFilters.add(new ScanRuntimeFilter(
                        compSpec,
                        compStatsHandle,
                        sourceColumnIndexes != null ? sourceColumnIndexes.getQuick(keyCols.getQuick(0)) : keyCols.getQuick(0),
                        false,
                        false,
                        false,
                        Long.MIN_VALUE,
                        Long.MAX_VALUE
                ));
                lateBindings.add(new PhysicalDynamicFilter.Binding(
                        compSpec,
                        compStatsHandle,
                        keyCols,
                        keyTypes
                ));
            }
        }

        // 2. Register only single-key LEAF_SCAN targets that actually prune partitions/Parquet or probe rows.
        for (int i = 0, n = targets.size(); i < n; i++) {
            final ConsumerTarget target = targets.getQuick(i);
            if (target.getPlacement() != Placement.LEAF_SCAN) {
                continue;
            }
            final int scanColIdx = schema.getColumnIndexById(target.getTargetColumnId());
            if (scanColIdx < 0 || scanColIdx >= metadata.getColumnCount()) {
                continue;
            }
            final int colType = metadata.getColumnType(scanColIdx);
            final boolean isGrouped = groupedForLate.contains(target);
            final boolean canPrunePartitions = target.canPrunePartitions();
            final boolean canPruneRowGroups = target.canPruneRowGroups() && isParquetRead;
            final boolean isSingleLate = target.canLateFilter() && !isGrouped
                    && !isDirectKeySetSemiScan(target, isParquetRead)
                    && (isParquetRead || !isNativeTextKey(colType));
            if (!canPrunePartitions && !canPruneRowGroups && !isSingleLate) {
                continue;
            }
            final int tableColIdx = sourceColumnIndexes != null ? sourceColumnIndexes.getQuick(scanColIdx) : scanColIdx;
            final RuntimeFilterSpec spec = specOf(target.getFilter());
            final Handle<RuntimeFilter.ConsumerStats> statsHandle = new Handle<>("rf stats " + spec.getLabel());
            scanFilters.add(new ScanRuntimeFilter(
                    spec,
                    statsHandle,
                    tableColIdx,
                    canPrunePartitions,
                    canPruneRowGroups,
                    target.isWidenedCast(),
                    target.getNarrowedMinBound(),
                    target.getNarrowedMaxBound()
            ));
            if (isSingleLate) {
                final IntList keyCols = new IntList(1);
                final IntList keyTypes = new IntList(1);
                keyCols.add(scanColIdx);
                keyTypes.add(colType);
                lateKeyCols.add(scanColIdx);
                lateBindings.add(new PhysicalDynamicFilter.Binding(
                        spec,
                        statsHandle,
                        keyCols,
                        keyTypes
                ));
            }
            if (sink.length() > 0) {
                sink.put(", ");
            }
            appendSingleExplain(
                    spec,
                    metadata.getColumnName(scanColIdx),
                    canPrunePartitions,
                    canPruneRowGroups,
                    isSingleLate
            );
        }

        if (scanFilters.size() == 0) {
            return null;
        }

        // Append composite explain markers if any composite group was created.
        for (int i = 0, n = lateBindings.size(); i < n; i++) {
            final PhysicalDynamicFilter.Binding b = lateBindings.getQuick(i);
            if (b.spec.isComposite()) {
                if (sink.length() > 0) {
                    sink.put(", ");
                }
                appendCompositeExplain(b.spec, b.keyColumns, metadata);
            }
        }

        PhysicalDynamicFilter lateOperator = null;
        if (lateBindings.size() > 0) {
            final IntHashSet lateColumns = isLateColumnsAllowed && lateKeyCols.size() > 0 && lateKeyCols.size() < metadata.getColumnCount()
                    ? lateKeyCols : null;
            IntHashSet effectiveConsumed = consumedColumns;
            if (effectiveConsumed != null) {
                boolean hasComposite = false;
                for (int i = 0, n = lateBindings.size(); i < n; i++) {
                    if (lateBindings.getQuick(i).keyColumns.size() > 1) {
                        hasComposite = true;
                        break;
                    }
                }
                if (hasComposite) {
                    final IntHashSet withComposite = new IntHashSet(effectiveConsumed.size() + lateKeyCols.size());
                    withComposite.addAll(effectiveConsumed);
                    for (int i = 0, n = lateBindings.size(); i < n; i++) {
                        final PhysicalDynamicFilter.Binding b = lateBindings.getQuick(i);
                        if (b.keyColumns.size() > 1) {
                            for (int k = 0, nk = b.keyColumns.size(); k < nk; k++) {
                                withComposite.add(b.keyColumns.getQuick(k));
                            }
                        }
                    }
                    effectiveConsumed = withComposite.size() < metadata.getColumnCount() ? withComposite : null;
                }
            }
            lateOperator = new PhysicalDynamicFilter(
                    metadata.getColumnCount(),
                    lateBindings,
                    lateColumns,
                    isParquetRead,
                    effectiveConsumed,
                    true,
                    false,
                    null,
                    null
            );
        }
        return new LeafAttachment(scanFilters, lateOperator, sink.toString());
    }

    /**
     * Formats the {@code dynamic filter build} detail string for {@code produced}, or returns {@code null} when no
     * runtime filters are produced.
     */
    @Nullable String formatBuildDetail(@Nullable ObjList<RuntimeFilterSpec> produced, boolean isConditional) {
        if (produced == null || produced.size() == 0) {
            return null;
        }
        sink.clear();
        for (int i = 0, n = produced.size(); i < n; i++) {
            if (i > 0) {
                sink.put(", ");
            }
            produced.getQuick(i).formatBuildSummary(sink, isConditional);
        }
        if (isConditional) {
            sink.put(" [conditional]");
        }
        return sink.toString();
    }

    /**
     * Returns all {@link RuntimeFilterSpec}s (single-key and composite) produced by {@code step}, or {@code null}
     * when {@code step} produces none.
     */
    @Nullable ObjList<RuntimeFilterSpec> getProducedSpecs(JoinInput step) {
        final ObjList<RuntimeFilterPlan> plans = catalog.getProducerFilters(step);
        if (plans == null || plans.size() == 0) {
            return null;
        }
        final ObjList<RuntimeFilterSpec> specs = new ObjList<>(plans.size());
        for (int i = 0, n = plans.size(); i < n; i++) {
            final RuntimeFilterPlan plan = plans.getQuick(i);
            if (isSinglePlanNeeded(plan)) {
                specs.add(specOf(plan));
            }
        }
        // Attach only active composite-key groups produced by this step.
        final ObjList<CompositeGroup> allComposites = catalog.getCompositeGroups();
        for (int i = 0, n = allComposites.size(); i < n; i++) {
            final CompositeGroup group = allComposites.getQuick(i);
            if (group.getProducerStep() == step
                    && isCompositeGroupActive(group, group.getPlacement() == Placement.LEAF_SCAN && isParquetLeaf(group.getTargetPlan()))) {
                specs.add(specOf(group));
            }
        }
        return specs.size() > 0 ? specs : null;
    }

    boolean hasLevel4Targets(LogicalPlan plan) {
        final ObjList<ConsumerTarget> targets = catalog.getTargetsFor(plan);
        if (targets == null) {
            return false;
        }
        for (int i = 0, n = targets.size(); i < n; i++) {
            if (targets.getQuick(i).getPlacement() == Placement.ABOVE_OPERATOR) {
                return true;
            }
        }
        return false;
    }

    boolean hasProducedFilters(JoinPlan join) {
        final ObjList<JoinInput> inputs = join.getOrderedInputs();
        for (int i = 1, n = inputs.size(); i < n; i++) {
            final ObjList<RuntimeFilterPlan> plans = catalog.getProducerFilters(inputs.getQuick(i));
            if (plans != null && plans.size() > 0) {
                return true;
            }
        }
        return false;
    }

    boolean hasTargets(LogicalPlan plan) {
        final ObjList<ConsumerTarget> targets = catalog.getTargetsFor(plan);
        return targets != null && targets.size() > 0;
    }

    private void appendCompositeExplain(
            RuntimeFilterSpec spec,
            IntList keyCols,
            RecordMetadata metadata
    ) {
        sink.put(spec.getLabel()).put(": (");
        for (int i = 0, n = keyCols.size(); i < n; i++) {
            if (i > 0) {
                sink.put(", ");
            }
            sink.put(metadata.getColumnName(keyCols.getQuick(i)));
        }
        sink.put(") [bloom]");
    }

    private void appendSingleExplain(
            RuntimeFilterSpec spec,
            CharSequence colName,
            boolean canPrunePartitions,
            boolean canPruneRowGroups,
            boolean canLateFilter
    ) {
        sink.put(spec.getLabel()).put(": ").put(colName).put(" [");
        boolean hasItem = false;
        if (canPrunePartitions) {
            sink.put("partition");
            hasItem = true;
        }
        if (canPruneRowGroups) {
            if (hasItem) {
                sink.put(", ");
            }
            sink.put("row group");
            hasItem = true;
        }
        if (hasItem) {
            sink.put(", ");
        }
        sink.put("min/max");
        if (canLateFilter) {
            sink.put(", bloom");
        }
        sink.put(']');
    }

    private static int compactKeyIndex(JoinInput step, int rawKeyIndex) {
        final ObjList<JoinKey> keys = step.getKeys();
        int compact = 0;
        for (int i = 0; i < rawKeyIndex; i++) {
            if (keys.getQuick(i).getLookupKeyIndex() == -1) {
                compact++;
            }
        }
        return compact;
    }

    private static String formatColumnLabel(JoinPlan join, JoinInput step, int stepPosition, boolean isMasterSide, int columnId) {
        final OutputSchema schema = isMasterSide
                ? join.getOrderedInputs().getQuick(stepPosition - 1).getOutput()
                : step.getSourceOutput();
        final int idx = schema.getColumnIndexById(columnId);
        final CharSequence colName = idx >= 0 ? schema.getColumnName(idx) : "col#" + columnId;
        final CharSequence alias = isMasterSide
                ? (stepPosition == 1 ? join.getOrderedInputs().getQuick(0).getBindingAlias() : null)
                : step.getBindingAlias();
        return alias != null ? alias + "." + colName : colName.toString();
    }

    /**
     * A native scan with no residual filter feeding a direct KeySet SEMI join probes the same hash set once in the
     * join stage; adding a Level-3 dynamic filter on the scan would hash-probe every row twice without pruning Parquet
     * pages. Level-1 partition pruning and Parquet row-group/page pruning remain active.
     */
    private static boolean isDirectKeySetSemiScan(ConsumerTarget target, boolean isParquetRead) {
        if (isParquetRead || target.getPlacement() != Placement.LEAF_SCAN) {
            return false;
        }
        final RuntimeFilterPlan rf = target.getFilter();
        if (rf.getProducerStepPosition() != 1) {
            return false;
        }
        final JoinPlan join = rf.getProducerJoin();
        final JoinInput step = join.getOrderedInputs().getQuick(1);
        if (step.getJoinType() != JoinKind.SEMI
                || step.getMatchFilter() != null
                || step.getSlaveFilter() != null
                || step.getPostJoinFilter() != null
                || step.getJoinedRowFilter() != null) {
            return false;
        }
        final LogicalPlan master = join.getOrderedInputs().getQuick(0).getInput();
        return master == target.getTargetPlan()
                && (!(master instanceof ScanPlan scan) || scan.getResidual() == null);
    }

    private static boolean isNativeTextKey(int colType) {
        final int tag = ColumnType.tagOf(colType);
        return tag == ColumnType.VARCHAR || tag == ColumnType.STRING;
    }

    private boolean isParquetLeaf(LogicalPlan plan) {
        if (plan instanceof ScanPlan scan) {
            return planTables.of(scan).hasParquetPartitions();
        }
        return plan instanceof FunctionSourcePlan fn && parquetFunctionLeaves.contains(fn);
    }

    private boolean isCompositeGroupActive(CompositeGroup group, boolean isParquetRead) {
        final ObjList<ConsumerTarget> members = group.getTargets();
        final OutputSchema schema = group.getTargetPlan().getOutput();
        for (int m = 0, nm = members.size(); m < nm; m++) {
            final ConsumerTarget member = members.getQuick(m);
            final int colIdx = schema.getColumnIndexById(member.getTargetColumnId());
            if (colIdx < 0) {
                return false;
            }
            if (group.getPlacement() == Placement.LEAF_SCAN
                    && (!member.canLateFilter() || isDirectKeySetSemiScan(member, isParquetRead))) {
                return false;
            }
            if (!isParquetRead && isNativeTextKey(schema.getColumnType(colIdx))) {
                return false;
            }
        }
        return members.size() > 1;
    }

    private boolean isCoveredByActiveComposite(ConsumerTarget target, boolean isParquetRead) {
        final ObjList<CompositeGroup> groups = catalog.getCompositeGroupsFor(target.getTargetPlan());
        if (groups == null) {
            return false;
        }
        for (int g = 0, ng = groups.size(); g < ng; g++) {
            final CompositeGroup group = groups.getQuick(g);
            if (group.getPlacement() != target.getPlacement() || !isCompositeGroupActive(group, isParquetRead)) {
                continue;
            }
            final ObjList<ConsumerTarget> members = group.getTargets();
            for (int m = 0, nm = members.size(); m < nm; m++) {
                if (members.getQuick(m) == target) {
                    return true;
                }
            }
        }
        return false;
    }

    private boolean hasRowProbeConsumer(RuntimeFilterPlan plan) {
        final ObjList<ConsumerTarget> targets = plan.getTargets();
        for (int i = 0, n = targets.size(); i < n; i++) {
            final ConsumerTarget target = targets.getQuick(i);
            final OutputSchema schema = target.getTargetPlan().getOutput();
            final int colIdx = schema.getColumnIndexById(target.getTargetColumnId());
            if (colIdx < 0) {
                continue;
            }
            final int colType = schema.getColumnType(colIdx);
            if (target.getPlacement() == Placement.ABOVE_OPERATOR) {
                if (!isCoveredByActiveComposite(target, false) && !isNativeTextKey(colType)) {
                    return true;
                }
            } else {
                final boolean isParquet = isParquetLeaf(target.getTargetPlan());
                if (target.canLateFilter() && !isCoveredByActiveComposite(target, isParquet)
                        && !isDirectKeySetSemiScan(target, isParquet)
                        && (isParquet || !isNativeTextKey(colType))) {
                    return true;
                }
            }
        }
        return false;
    }

    private boolean isSinglePlanNeeded(RuntimeFilterPlan plan) {
        return hasPruningConsumer(plan) || hasRowProbeConsumer(plan);
    }

    private boolean hasPruningConsumer(RuntimeFilterPlan plan) {
        final ObjList<ConsumerTarget> targets = plan.getTargets();
        for (int i = 0, n = targets.size(); i < n; i++) {
            final ConsumerTarget target = targets.getQuick(i);
            if (target.getPlacement() == Placement.LEAF_SCAN
                    && target.getTargetPlan().getOutput().getColumnIndexById(target.getTargetColumnId()) >= 0
                    && (target.canPrunePartitions() || (target.canPruneRowGroups() && isParquetLeaf(target.getTargetPlan())))) {
                return true;
            }
        }
        return false;
    }

    private RuntimeFilterSpec specOf(RuntimeFilterPlan plan) {
        RuntimeFilterSpec spec = singleSpecs.get(plan);
        if (spec != null) {
            return spec;
        }
        final JoinPlan join = plan.getProducerJoin();
        final JoinInput step = plan.getProducerStep();
        final int compactIdx = compactKeyIndex(step, plan.getKeyIndex());
        final IntList keyIndices = new IntList(1);
        keyIndices.add(compactIdx);
        final IntList buildTypes = new IntList(1);
        buildTypes.add(plan.getBuildColumnType());
        final IntList nullEqual = new IntList(1);
        nullEqual.add(plan.isNullEqual() ? 1 : 0);

        final boolean isMasterBuild = plan.getCondition() == Condition.IF_MASTER_BUILT
                || (plan.getCondition() == Condition.ALWAYS
                && step.getSourceOutput().getColumnIndexById(plan.getBuildColumnId()) < 0);
        final String buildText = formatColumnLabel(join, step, plan.getProducerStepPosition(), isMasterBuild, plan.getBuildColumnId());
        final String probeText = formatColumnLabel(join, step, plan.getProducerStepPosition(), !isMasterBuild, plan.getProbeColumnId());
        final boolean hasPruning = hasPruningConsumer(plan);
        final boolean isPruningOnly = hasPruning && !hasRowProbeConsumer(plan);
        spec = new RuntimeFilterSpec(
                plan.getLabel(),
                plan.getCondition(),
                keyIndices,
                buildTypes,
                nullEqual,
                buildText,
                probeText,
                hasPruning,
                isPruningOnly
        );
        singleSpecs.put(plan, spec);
        return spec;
    }

    private RuntimeFilterSpec specOf(CompositeGroup group) {
        RuntimeFilterSpec spec = compositeSpecs.get(group);
        if (spec != null) {
            return spec;
        }
        final ObjList<RuntimeFilterPlan> members = group.getFilters();
        final int n = members.size();
        final IntList keyIndices = new IntList(n);
        final IntList buildTypes = new IntList(n);
        final IntList nullEqual = new IntList(n);
        final StringSink labelSink = new StringSink();
        final StringSink buildSink = new StringSink();
        final StringSink probeSink = new StringSink();
        buildSink.put('(');
        probeSink.put('(');
        for (int i = 0; i < n; i++) {
            final RuntimeFilterSpec memberSpec = specOf(members.getQuick(i));
            if (i > 0) {
                labelSink.put('+');
                buildSink.put(", ");
                probeSink.put(", ");
            }
            labelSink.put(memberSpec.getLabel());
            buildSink.put(memberSpec.getBuildKeyText());
            probeSink.put(memberSpec.getProbeKeyText());
            keyIndices.add(memberSpec.getJoinKeyIndex(0));
            buildTypes.add(memberSpec.getBuildKeyType(0));
            nullEqual.add(memberSpec.isNullEqual(0) ? 1 : 0);
        }
        buildSink.put(')');
        probeSink.put(')');
        spec = new RuntimeFilterSpec(
                labelSink.toString(),
                group.getCondition(),
                keyIndices,
                buildTypes,
                nullEqual,
                buildSink.toString(),
                probeSink.toString(),
                false,
                false
        );
        compositeSpecs.put(group, spec);
        return spec;
    }

    record LeafAttachment(
            ObjList<ScanRuntimeFilter> scanFilters,
            @Nullable PhysicalDynamicFilter lateOperator,
            String explainText
    ) {
    }
}
