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


package io.questdb.griffin.batch.agg;

import io.questdb.griffin.SqlException;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.join.BuildRowNumbers;
import io.questdb.griffin.batch.join.JoinBuild;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalNode;
import io.questdb.griffin.batch.sort.PhysicalLimit;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The description of the {@link HashGroups} of a GROUP BY, which EXPLAIN shows where the drivers of a segment find them.
 */
public final class PhysicalHashGroups extends PhysicalNode<QuietCloseable> {
    private final @Nullable LimitPlan admissionLimit;
    private final @Nullable IntList fusedInputMap;
    private final @Nullable LimitPlan fusedLimit;
    private final @Nullable IntList fusedOutputColumns;
    private final @Nullable GroupSpec fusedOuterSpec;
    private final @Nullable IntList fusedSortKeys;
    private final GroupSpec spec;

    public PhysicalHashGroups(GroupSpec spec) {
        this(spec, null, null, null, null, null, null);
    }

    private PhysicalHashGroups(
            GroupSpec spec,
            @Nullable LimitPlan admissionLimit,
            @Nullable IntList fusedSortKeys,
            @Nullable IntList fusedOutputColumns,
            @Nullable LimitPlan fusedLimit,
            @Nullable GroupSpec fusedOuterSpec,
            @Nullable IntList fusedInputMap
    ) {
        this.spec = spec;
        this.admissionLimit = admissionLimit;
        this.fusedSortKeys = fusedSortKeys;
        this.fusedOutputColumns = fusedOutputColumns;
        this.fusedLimit = fusedLimit;
        this.fusedOuterSpec = fusedOuterSpec;
        this.fusedInputMap = fusedInputMap;
    }

    /**
     * Builds a {@link PhysicalHashGroups} bounded by an unordered {@code LIMIT} for probe-only admission capping.
     */
    public static PhysicalHashGroups ofLimited(GroupSpec spec, LimitPlan limit) throws SqlException {
        PhysicalLimit.checkBounds(limit);
        return new PhysicalHashGroups(spec, limit, null, null, null, null, null);
    }

    /**
     * Builds a {@link PhysicalHashGroups} whose partition merges stream directly into a bounded Top-N sort.
     */
    public static PhysicalHashGroups ofTopN(GroupSpec spec, IntList sortKeys, IntList outputColumns, LimitPlan limit) {
        return new PhysicalHashGroups(spec, null, sortKeys, outputColumns, limit, null, null);
    }

    /**
     * Builds a {@link PhysicalHashGroups} whose partition merges stream directly into a single-layer unkeyed outer aggregate.
     */
    public static PhysicalHashGroups ofOuterAgg(GroupSpec innerSpec, GroupSpec outerSpec, IntList inputMap) {
        return new PhysicalHashGroups(innerSpec, null, null, null, null, outerSpec, inputMap);
    }

    public boolean isFusedOuterAgg() {
        return fusedOuterSpec != null;
    }

    public boolean isFusedTopN() {
        return fusedSortKeys != null;
    }

    @Override
    protected HashGroups build(ExecutionScope scope, int driver) throws SqlException {
        final BuildRowNumbers numbers = spec.getNumbers();
        final ObjList<JoinBuild> builds = new ObjList<>();
        for (int i = 0, n = numbers != null ? numbers.getBuilds().size() : 0; i < n; i++) {
            if (numbers.getBuilds().getQuick(i).hasKeys()) {
                builds.add(scope.get(numbers.getBuilds().getQuick(i).getHandle()));
            }
        }
        final FusedGroupConsumer consumer;
        if (fusedSortKeys != null) {
            assert fusedLimit != null && fusedOutputColumns != null;
            final LimitBounds bounds = PhysicalLimit.bounds(
                    fusedLimit,
                    fusedLimit.getChild().getOutput(),
                    scope.getFunctionInstantiator(),
                    scope.getExecutionContext()
            );
            try {
                consumer = new FusedGroupConsumer.TopN(spec, fusedSortKeys, fusedOutputColumns, bounds, scope.getMemory());
            } catch (Throwable th) {
                Misc.free(bounds, th);
                throw th;
            }
        } else if (fusedOuterSpec != null) {
            assert fusedInputMap != null;
            final ObjList<AggregateCall> outerCalls = fusedOuterSpec.bind(scope);
            try {
                consumer = new FusedGroupConsumer.OuterAgg(spec, fusedOuterSpec, outerCalls, fusedInputMap, scope.getMemory());
            } catch (Throwable th) {
                Misc.freeObjList(outerCalls, th);
                throw th;
            }
        } else {
            consumer = null;
        }
        final GroupLimit groupLimit;
        if (admissionLimit != null) {
            assert consumer == null;
            final LimitBounds bounds = PhysicalLimit.bounds(
                    admissionLimit,
                    admissionLimit.getChild().getOutput(),
                    scope.getFunctionInstantiator(),
                    scope.getExecutionContext()
            );
            groupLimit = new GroupLimit(bounds);
        } else {
            groupLimit = null;
        }
        try {
            return new HashGroups(spec, spec.bind(scope), builds, scope.getMemory(), consumer, groupLimit);
        } catch (Throwable th) {
            Misc.free(groupLimit, th);
            Misc.free(consumer, th);
            throw th;
        }
    }

    /**
     * What EXPLAIN shows of the drivers that find the groups of their rows, over {@code rows}, the top of their segment.
     */
    ExplainNode explainInDrivers(ExplainNode rows) {
        rows.joinSegment();
        return explainOver(rows, null).startSegment();
    }

    public GroupSpec getSpec() {
        return spec;
    }
}
