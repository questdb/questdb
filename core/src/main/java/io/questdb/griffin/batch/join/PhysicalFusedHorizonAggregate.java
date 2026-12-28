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

package io.questdb.griffin.batch.join;

import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.expr.ExpressionPlanData;
import io.questdb.griffin.batch.expr.NativeExpression;
import io.questdb.griffin.batch.expr.NativeExpressionState;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.griffin.batch.plan.PhysicalSegment;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

/**
 * Physical description of a {@link BatchFusedHorizonAggregate}: master metadata, offsets, slaves,
 * fused post-horizon expression stages, and the shared {@link FusedHorizonGroups} handle.
 */
public final class PhysicalFusedHorizonAggregate extends PhysicalOperator<BatchOperator> {
    private final Handle<FusedHorizonGroups> groupsHandle = new Handle<>("fused horizon groups");
    private final RecordMetadata master;
    private final LongList offsets;
    private final ObjList<TimeSide> slaves;
    private final FusedHorizonGroups.FusedHorizonSpec spec;
    private final Handle<BatchHorizonJoin.SharedSpec> specHandle = new Handle<>("fused horizon spec");

    public PhysicalFusedHorizonAggregate(
            ExpressionPlanData planData,
            RecordMetadata master,
            LongList offsets,
            ObjList<TimeSide> slaves,
            FusedHorizonGroups.FusedHorizonSpec spec
    ) {
        super(planData, BatchFusedHorizonAggregate.TRAITS);
        this.master = master;
        this.offsets = offsets;
        this.slaves = slaves;
        this.spec = spec;
    }

    @Override
    public ExplainNode explain(ExplainNode input, int workers) {
        final ObjList<ExplainNode> shown = new ObjList<>(slaves.size() + 1);
        shown.add(input);
        for (int i = 0, n = slaves.size(); i < n; i++) {
            shown.add(slaves.getQuick(i).explain(workers));
        }
        return explainOver(shown, workers);
    }

    public FusedHorizonGroups.FusedHorizonSpec getSpec() {
        return spec;
    }

    @Override
    public boolean keepsBatches() {
        for (int i = 0, n = slaves.size(); i < n; i++) {
            if (slaves.getQuick(i) instanceof TimeSide.Table) {
                return true;
            }
        }
        return false;
    }

    public FusedHorizonGroups.PhysicalInput newPhysicalInput(PhysicalSegment segment) {
        return new FusedHorizonGroups.PhysicalInput(segment, groupsHandle, spec.outputMetadata);
    }

    public FusedHorizonGroups.PhysicalReader newPhysicalReader(Handle<DriverSegment> segmentHandle) {
        return new FusedHorizonGroups.PhysicalReader(groupsHandle, segmentHandle);
    }

    @Override
    protected BatchOperator build(ExecutionScope scope, int driver) throws SqlException {
        final int slaveCount = slaves.size();
        final ObjList<TimeSlave> sides = new ObjList<>(slaveCount);
        final ObjList<JoinedColumns> columns = new ObjList<>(slaveCount);
        final int[] checkColumns = new int[slaveCount];
        final ObjList<NativeExpressionState> stageStates = new ObjList<>(spec.stateCount);
        BatchHorizonJoin.SharedSpec sharedSpec = null;
        FusedHorizonGroups groups = null;
        try {
            for (int i = 0; i < slaveCount; i++) {
                final TimeSide slave = slaves.getQuick(i);
                sides.add(slave.newSlave(scope));
                columns.add(slave.getRight().newColumns());
                checkColumns[i] = slave.getRight().checkColumn();
            }
            sharedSpec = scope.shared(specHandle, () -> new BatchHorizonJoin.SharedSpec(
                    BatchHorizonJoin.createSpec(master, offsets, sides, checkColumns)));
            sharedSpec.retain();
            final BatchHorizonJoin.SharedSpec ownedHorizonSpec = sharedSpec;
            groups = scope.shared(groupsHandle, () -> new FusedHorizonGroups(
                    spec,
                    spec.bindCalls(scope),
                    ownedHorizonSpec,
                    scope.getMemory()
            ));
            groups.retain();
            for (int i = 0, n = spec.stages.size(); i < n; i++) {
                final FusedHorizonGroups.StageSpec stage = spec.stages.getQuick(i);
                if (stage.stateSlot >= 0) {
                    stageStates.add(NativeExpression.newState(
                            stage.expressions,
                            stage.types,
                            stage.compactRoots,
                            stage.inputSchema,
                            scope.getFunctionInstantiator(),
                            scope.getExecutionContext(),
                            scope.getDriverMemory()
                    ));
                }
            }
            final BatchFusedHorizonAggregate op = new BatchFusedHorizonAggregate(
                    driver,
                    master,
                    sides,
                    columns,
                    spec,
                    groups,
                    stageStates,
                    scope.getDriverMemory()
            );
            groups = null;
            return op;
        } catch (Throwable th) {
            Misc.freeObjList(stageStates, th);
            Misc.free(groups, th);
            Misc.freeObjList(sides, th);
            throw th;
        } finally {
            Misc.free(sharedSpec);
        }
    }

    @Override
    protected void freeOwned() {
        Misc.freeObjList(slaves);
    }
}
