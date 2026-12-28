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

import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

/**
 * The description of a {@link BatchHorizonJoin}: what it reads of its master rows, the offsets, and the slaves, see
 * {@link TimeSide}.
 */
public final class PhysicalHorizonJoin extends PhysicalOperator<BatchOperator> {
    private final RecordMetadata master;
    private final int masterColumnCount;
    private final LongList offsets;
    private final ObjList<TimeSide> slaves;
    private final Handle<BatchHorizonJoin.SharedSpec> specHandle = new Handle<>("horizon spec");

    /**
     * The join of rows of {@code master}, whose first {@code masterColumnCount} columns it puts out, at each of
     * {@code offsets}, with {@code slaves}, which it takes.
     */
    public PhysicalHorizonJoin(RecordMetadata master, int masterColumnCount, LongList offsets, ObjList<TimeSide> slaves) {
        super(BatchHorizonJoin.TRAITS);
        this.master = master;
        this.masterColumnCount = masterColumnCount;
        this.offsets = offsets;
        this.slaves = slaves;
    }

    /**
     * What EXPLAIN shows of the join: its labels over {@code input}, the master, then the slaves in order.
     */
    @Override
    public ExplainNode explain(ExplainNode input, int workers) {
        final ObjList<ExplainNode> shown = new ObjList<>(slaves.size() + 1);
        shown.add(input);
        for (int i = 0, n = slaves.size(); i < n; i++) {
            shown.add(slaves.getQuick(i).explain(workers));
        }
        return explainOver(shown, workers);
    }

    @Override
    protected void freeOwned() {
        Misc.freeObjList(slaves);
    }

    @Override
    protected BatchHorizonJoin build(ExecutionScope scope, int driver) throws SqlException {
        final int slaveCount = slaves.size();
        final ObjList<TimeSlave> sides = new ObjList<>(slaveCount);
        final ObjList<JoinedColumns> columns = new ObjList<>(slaveCount);
        final int[] checkColumns = new int[slaveCount];
        BatchHorizonJoin.SharedSpec sharedSpec = null;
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
            return new BatchHorizonJoin(master, masterColumnCount, offsets, sides, columns, sharedSpec, scope.getDriverMemory());
        } catch (Throwable th) {
            Misc.free(sharedSpec, th);
            Misc.freeObjList(sides, th);
            throw th;
        }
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
}
