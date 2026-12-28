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
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.std.Mutable;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import io.questdb.std.ObjectPool;
import io.questdb.std.str.CharSink;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Side-table catalog of hash join runtime dynamic filters planned by {@link RuntimeFilterPlanning} without mutating
 * the {@link LogicalPlan} tree. Statement-scoped and pooled via {@link #clear()} on {@link SqlOptimiser#reset()}.
 * <p>
 * Downstream batch plan generation reads producers by {@link #getProducerFilters(JoinInput)}, consumers by
 * {@link #getTargetsFor(LogicalPlan)}, and composite-key groups by {@link #getCompositeGroupsFor(LogicalPlan)}.
 */
public final class RuntimeFilterCatalog implements Mutable {
    private final ObjectPool<ObjList<CompositeGroup>> compositeListPool = new ObjectPool<>(ObjList::new, 4);
    private final ObjectPool<CompositeGroup> compositePool = new ObjectPool<>(CompositeGroup::new, 4);
    private final ObjList<CompositeGroup> compositeGroups = new ObjList<>();
    private final ObjObjHashMap<LogicalPlan, ObjList<CompositeGroup>> compositeTargetIndex = new ObjObjHashMap<>();
    private final ObjectPool<ObjList<RuntimeFilterPlan>> filterListPool = new ObjectPool<>(ObjList::new, 4);
    private final ObjectPool<RuntimeFilterPlan> filterPool = new ObjectPool<>(RuntimeFilterPlan::new, 8);
    private final ObjList<RuntimeFilterPlan> filters = new ObjList<>();
    private final ObjHashSet<JoinPlan> plannedJoins = new ObjHashSet<>();
    private final ObjObjHashMap<JoinInput, ObjList<RuntimeFilterPlan>> producerIndex = new ObjObjHashMap<>();
    private final ObjObjHashMap<LogicalPlan, ObjList<ConsumerTarget>> targetIndex = new ObjObjHashMap<>();
    private final ObjectPool<ObjList<ConsumerTarget>> targetListPool = new ObjectPool<>(ObjList::new, 8);
    private final ObjectPool<ConsumerTarget> targetPool = new ObjectPool<>(ConsumerTarget::new, 16);
    private boolean isDirty;
    private int nextCompositeId = 1;
    private int nextFilterId = 1;

    @Override
    public void clear() {
        if (!isDirty) {
            return;
        }
        filters.clear();
        compositeGroups.clear();
        plannedJoins.clear();
        producerIndex.clear();
        targetIndex.clear();
        compositeTargetIndex.clear();
        filterPool.clear();
        targetPool.clear();
        compositePool.clear();
        filterListPool.clear();
        targetListPool.clear();
        compositeListPool.clear();
        nextFilterId = 1;
        nextCompositeId = 1;
        isDirty = false;
    }

    @TestOnly
    public CompositeGroup getCompositeGroup(int index) {
        return compositeGroups.getQuick(index);
    }

    @TestOnly
    public int getCompositeGroupCount() {
        return compositeGroups.size();
    }

    public ObjList<CompositeGroup> getCompositeGroups() {
        return compositeGroups;
    }

    /**
     * Returns all composite-key groups attached to {@code plan}, or null when none target it.
     */
    public @Nullable ObjList<CompositeGroup> getCompositeGroupsFor(LogicalPlan plan) {
        return compositeTargetIndex.get(plan);
    }

    public RuntimeFilterPlan getFilter(int index) {
        return filters.getQuick(index);
    }

    public int getFilterCount() {
        return filters.size();
    }

    public ObjList<RuntimeFilterPlan> getFilters() {
        return filters;
    }

    /**
     * Returns all runtime filters produced by hash join step {@code step}, or null when it produces none.
     */
    public @Nullable ObjList<RuntimeFilterPlan> getProducerFilters(JoinInput step) {
        return producerIndex.get(step);
    }

    /**
     * Returns all consumer attachments targeting {@code plan}, or null when none target it.
     */
    public @Nullable ObjList<ConsumerTarget> getTargetsFor(LogicalPlan plan) {
        return targetIndex.get(plan);
    }

    public boolean hasProducerFilters(JoinInput step) {
        return producerIndex.get(step) != null;
    }

    public boolean hasTargetsFor(LogicalPlan plan) {
        return targetIndex.get(plan) != null;
    }

    public boolean isEmpty() {
        return filters.size() == 0;
    }

    /**
     * Reserves the next 1-based numeric filter id. Paired {@link Condition#IF_SLAVE_BUILT} and
     * {@link Condition#IF_MASTER_BUILT} filters for the same {@code BuildSide.SMALLER} join key share one id.
     */
    int allocateFilterId() {
        isDirty = true;
        return nextFilterId++;
    }

    boolean markJoinPlanned(JoinPlan join) {
        isDirty = true;
        return plannedJoins.add(join);
    }

    CompositeGroup addCompositeGroup(
            JoinPlan producerJoin,
            JoinInput producerStep,
            Condition condition,
            LogicalPlan targetPlan,
            Placement placement
    ) {
        isDirty = true;
        final CompositeGroup group = compositePool.next();
        group.of(nextCompositeId++, producerJoin, producerStep, condition, targetPlan, placement);
        compositeGroups.add(group);
        ObjList<CompositeGroup> list = compositeTargetIndex.get(targetPlan);
        if (list == null) {
            list = compositeListPool.next();
            compositeTargetIndex.put(targetPlan, list);
        }
        list.add(group);
        return group;
    }

    RuntimeFilterPlan addFilter(
            int id,
            Condition condition,
            JoinPlan producerJoin,
            JoinInput producerStep,
            int producerStepPosition,
            int keyIndex,
            int buildColumnId,
            int buildColumnType,
            int probeColumnId,
            int probeColumnType
    ) {
        isDirty = true;
        final RuntimeFilterPlan filter = filterPool.next();
        filter.of(
                id,
                condition,
                producerJoin,
                producerStep,
                producerStepPosition,
                keyIndex,
                buildColumnId,
                buildColumnType,
                probeColumnId,
                probeColumnType
        );
        filters.add(filter);
        ObjList<RuntimeFilterPlan> list = producerIndex.get(producerStep);
        if (list == null) {
            list = filterListPool.next();
            producerIndex.put(producerStep, list);
        }
        list.add(filter);
        return filter;
    }

    ConsumerTarget addTarget(
            RuntimeFilterPlan filter,
            LogicalPlan targetPlan,
            int targetColumnId,
            int targetColumnType,
            Placement placement,
            boolean canPrunePartitions,
            boolean canPruneRowGroups,
            boolean canLateFilter,
            boolean isWidenedCast,
            long narrowedMinBound,
            long narrowedMaxBound
    ) {
        isDirty = true;
        final ConsumerTarget target = targetPool.next();
        target.of(
                filter,
                targetPlan,
                targetColumnId,
                targetColumnType,
                placement,
                canPrunePartitions,
                canPruneRowGroups,
                canLateFilter,
                isWidenedCast,
                narrowedMinBound,
                narrowedMaxBound
        );
        filter.addTarget(target);
        ObjList<ConsumerTarget> list = targetIndex.get(targetPlan);
        if (list == null) {
            list = targetListPool.next();
            targetIndex.put(targetPlan, list);
        }
        list.add(target);
        return target;
    }

    /**
     * Activation condition for a runtime filter producer.
     */
    public enum Condition {
        /**
         * Unconditional fixed build side (SLAVE or MASTER).
         */
        ALWAYS,
        /**
         * Conditional on {@code BuildSide.SMALLER}: active iff the slave side builds ({@code !sides.isMasterBuilt()}).
         */
        IF_SLAVE_BUILT,
        /**
         * Conditional on {@code BuildSide.SMALLER}: active iff the master side builds ({@code sides.isMasterBuilt()}).
         */
        IF_MASTER_BUILT
    }

    /**
     * Consumer attachment level in the 4-level pushdown hierarchy.
     */
    public enum Placement {
        /**
         * Attached directly to a leaf scan ({@code ScanPlan} or {@code BatchScanProvider} {@code FunctionSourcePlan})
         * for Levels 1-3 (partition pruning, Parquet RG/Bloom/Dict/PageIndex pruning, late-materialization SIMD filter).
         */
        LEAF_SCAN,
        /**
         * Attached as a Level-4 {@code DynamicFilterOperator} directly above a barrier operator (or non-Parquet
         * function source / fallible scan residual / update scan).
         * <p>
         * When {@link ConsumerTarget#getTargetPlan()} is a shared producer node (referenced by {@code SharedReadPlan},
         * {@code SourceReadPlan}, {@code DomainReadPlan}, or a multi-reader {@code AggregatePlan}), batch plan
         * generation must attach the {@code DynamicFilterOperator} on the consuming reader's output
         * ({@code SharedResults.producerRows}) rather than inside the shared producer itself.
         */
        ABOVE_OPERATOR
    }

    /**
     * Composite-key group formed when 2 or more single-key runtime filters from the same join step and activation
     * condition push down to the exact same {@code (targetPlan, placement)}.
     */
    public static final class CompositeGroup implements Mutable {
        private final ObjList<RuntimeFilterPlan> filters = new ObjList<>();
        private final ObjList<ConsumerTarget> targets = new ObjList<>();
        private Condition condition;
        private int id;
        private Placement placement;
        private JoinPlan producerJoin;
        private JoinInput producerStep;
        private LogicalPlan targetPlan;

        @Override
        public void clear() {
            filters.clear();
            targets.clear();
            condition = null;
            id = 0;
            placement = null;
            producerJoin = null;
            producerStep = null;
            targetPlan = null;
        }

        public Condition getCondition() {
            return condition;
        }

        public ObjList<RuntimeFilterPlan> getFilters() {
            return filters;
        }

        public int getId() {
            return id;
        }

        public Placement getPlacement() {
            return placement;
        }

        public JoinPlan getProducerJoin() {
            return producerJoin;
        }

        public JoinInput getProducerStep() {
            return producerStep;
        }

        public LogicalPlan getTargetPlan() {
            return targetPlan;
        }

        public ObjList<ConsumerTarget> getTargets() {
            return targets;
        }

        public int size() {
            return filters.size();
        }

        void addMember(RuntimeFilterPlan filter, ConsumerTarget target) {
            filters.add(filter);
            targets.add(target);
        }

        void of(
                int id,
                JoinPlan producerJoin,
                JoinInput producerStep,
                Condition condition,
                LogicalPlan targetPlan,
                Placement placement
        ) {
            clear();
            this.id = id;
            this.producerJoin = producerJoin;
            this.producerStep = producerStep;
            this.condition = condition;
            this.targetPlan = targetPlan;
            this.placement = placement;
        }
    }

    /**
     * One consumer attachment of a {@link RuntimeFilterPlan}.
     */
    public static final class ConsumerTarget implements Mutable {
        private boolean canLateFilter;
        private boolean canPrunePartitions;
        private boolean canPruneRowGroups;
        private RuntimeFilterPlan filter;
        private boolean isWidenedCast;
        private long narrowedMaxBound = Long.MAX_VALUE;
        private long narrowedMinBound = Long.MIN_VALUE;
        private Placement placement;
        private int targetColumnId = -1;
        private int targetColumnType = ColumnType.UNDEFINED;
        private LogicalPlan targetPlan;

        public boolean canLateFilter() {
            return canLateFilter;
        }

        public boolean canPrunePartitions() {
            return canPrunePartitions;
        }

        public boolean canPruneRowGroups() {
            return canPruneRowGroups;
        }

        @Override
        public void clear() {
            canLateFilter = false;
            canPrunePartitions = false;
            canPruneRowGroups = false;
            filter = null;
            isWidenedCast = false;
            narrowedMaxBound = Long.MAX_VALUE;
            narrowedMinBound = Long.MIN_VALUE;
            placement = null;
            targetColumnId = -1;
            targetColumnType = ColumnType.UNDEFINED;
            targetPlan = null;
        }

        public RuntimeFilterPlan getFilter() {
            return filter;
        }

        /**
         * Inclusive upper bound of the narrowest signed integer type crossed via lossless widening cast, or
         * {@link Long#MAX_VALUE} when {@link #isWidenedCast()} is false.
         */
        public long getNarrowedMaxBound() {
            return narrowedMaxBound;
        }

        /**
         * Inclusive lower bound of the narrowest signed integer type crossed via lossless widening cast (excluding
         * null sentinels for INT/LONG), or {@link Long#MIN_VALUE} when {@link #isWidenedCast()} is false.
         */
        public long getNarrowedMinBound() {
            return narrowedMinBound;
        }

        public Placement getPlacement() {
            return placement;
        }

        public int getTargetColumnId() {
            return targetColumnId;
        }

        public int getTargetColumnType() {
            return targetColumnType;
        }

        public LogicalPlan getTargetPlan() {
            return targetPlan;
        }

        public boolean isWidenedCast() {
            return isWidenedCast;
        }

        void of(
                RuntimeFilterPlan filter,
                LogicalPlan targetPlan,
                int targetColumnId,
                int targetColumnType,
                Placement placement,
                boolean canPrunePartitions,
                boolean canPruneRowGroups,
                boolean canLateFilter,
                boolean isWidenedCast,
                long narrowedMinBound,
                long narrowedMaxBound
        ) {
            this.filter = filter;
            this.targetPlan = targetPlan;
            this.targetColumnId = targetColumnId;
            this.targetColumnType = targetColumnType;
            this.placement = placement;
            this.canPrunePartitions = canPrunePartitions;
            this.canPruneRowGroups = canPruneRowGroups;
            this.canLateFilter = canLateFilter;
            this.isWidenedCast = isWidenedCast;
            this.narrowedMinBound = narrowedMinBound;
            this.narrowedMaxBound = narrowedMaxBound;
        }
    }

    /**
     * One planned single-key runtime filter produced by a hash join step and pushed to one or more consumer targets.
     */
    public static final class RuntimeFilterPlan implements Mutable {
        private final ObjList<ConsumerTarget> targets = new ObjList<>();
        private int buildColumnId = -1;
        private int buildColumnType = ColumnType.UNDEFINED;
        private Condition condition;
        private int id;
        private int keyIndex = -1;
        private int probeColumnId = -1;
        private int probeColumnType = ColumnType.UNDEFINED;
        private JoinPlan producerJoin;
        private JoinInput producerStep;
        private int producerStepPosition = -1;

        @Override
        public void clear() {
            targets.clear();
            buildColumnId = -1;
            buildColumnType = ColumnType.UNDEFINED;
            condition = null;
            id = 0;
            keyIndex = -1;
            probeColumnId = -1;
            probeColumnType = ColumnType.UNDEFINED;
            producerJoin = null;
            producerStep = null;
            producerStepPosition = -1;
        }

        public void formatLabel(CharSink<?> sink) {
            sink.put("rf#").put(id);
            if (condition == Condition.IF_SLAVE_BUILT) {
                sink.put('a');
            } else if (condition == Condition.IF_MASTER_BUILT) {
                sink.put('b');
            }
        }

        public int getBuildColumnId() {
            return buildColumnId;
        }

        public int getBuildColumnType() {
            return buildColumnType;
        }

        public Condition getCondition() {
            return condition;
        }

        public int getId() {
            return id;
        }

        public int getKeyIndex() {
            return keyIndex;
        }

        public String getLabel() {
            return switch (condition) {
                case ALWAYS -> "rf#" + id;
                case IF_SLAVE_BUILT -> "rf#" + id + "a";
                case IF_MASTER_BUILT -> "rf#" + id + "b";
            };
        }

        public int getProbeColumnId() {
            return probeColumnId;
        }

        public int getProbeColumnType() {
            return probeColumnType;
        }

        public JoinPlan getProducerJoin() {
            return producerJoin;
        }

        public JoinInput getProducerStep() {
            return producerStep;
        }

        public int getProducerStepPosition() {
            return producerStepPosition;
        }

        public ConsumerTarget getTarget(int index) {
            return targets.getQuick(index);
        }

        public int getTargetCount() {
            return targets.size();
        }

        public ObjList<ConsumerTarget> getTargets() {
            return targets;
        }

        public boolean isNullEqual() {
            return true;
        }

        void addTarget(ConsumerTarget target) {
            targets.add(target);
        }

        void of(
                int id,
                Condition condition,
                JoinPlan producerJoin,
                JoinInput producerStep,
                int producerStepPosition,
                int keyIndex,
                int buildColumnId,
                int buildColumnType,
                int probeColumnId,
                int probeColumnType
        ) {
            clear();
            this.id = id;
            this.condition = condition;
            this.producerJoin = producerJoin;
            this.producerStep = producerStep;
            this.producerStepPosition = producerStepPosition;
            this.keyIndex = keyIndex;
            this.buildColumnId = buildColumnId;
            this.buildColumnType = buildColumnType;
            this.probeColumnId = probeColumnId;
            this.probeColumnType = probeColumnType;
        }
    }
}
