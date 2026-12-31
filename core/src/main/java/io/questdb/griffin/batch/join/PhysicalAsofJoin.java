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
import io.questdb.griffin.batch.expr.NativePredicate;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.griffin.SqlException;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The description of a {@link BatchAsofJoin}: what its rows match by, and its slave, see {@link TimeSide}.
 */
public final class PhysicalAsofJoin extends PhysicalOperator<BatchOperator> {
    private final AsofSide asof;
    private final @Nullable AsofIndexSpec indexSpec;
    // the columns of the master that the join puts out
    private final IntList masterColumns;
    // what computes the values of the pairs, see PairLayout#addTo
    private final ObjList<PhysicalOperator<?>> pairStages;
    private final TimeSide slave;

    private PhysicalAsofJoin(AsofSide asof, IntList masterColumns, ObjList<PhysicalOperator<?>> pairStages, TimeSide slave, @Nullable AsofIndexSpec indexSpec) {
        super(BatchAsofJoin.TRAITS);
        this.asof = asof;
        this.indexSpec = indexSpec;
        this.masterColumns = masterColumns;
        this.pairStages = pairStages;
        this.slave = slave;
    }

    /**
     * The join of the rows of {@code asof}, whose columns {@code masterColumns} it puts out, with those of {@code slave},
     * which the planner describes in {@code scope}. Takes {@code slave}, on success or failure.
     */
    public static PhysicalAsofJoin of(AsofSide asof, IntList masterColumns, TimeSide slave, ExecutionScope scope) throws SqlException {
        return of(asof, masterColumns, slave, null, scope);
    }

    /**
     * The join of the rows of {@code asof}, whose columns {@code masterColumns} it puts out, with those of {@code slave},
     * using {@code indexSpec} for indexed frame lookup when non-null. Takes {@code slave} and {@code indexSpec},
     * on success or failure.
     */
    public static PhysicalAsofJoin of(
            AsofSide asof,
            IntList masterColumns,
            TimeSide slave,
            @Nullable AsofIndexSpec indexSpec,
            ExecutionScope scope
    ) throws SqlException {
        final ObjList<PhysicalOperator<?>> pairStages = new ObjList<>();
        try {
            if (asof.pairs() != null) {
                asof.pairs().addTo(pairStages, scope);
            }
            return new PhysicalAsofJoin(asof, masterColumns, pairStages, slave, indexSpec);
        } catch (Throwable th) {
            Misc.freeObjList(pairStages, th);
            Misc.free(indexSpec, th);
            Misc.free(slave, th);
            throw th;
        }
    }

    /**
     * What EXPLAIN shows of the join: its labels over {@code input}, the master, then the slave. One that looks for the rows
     * that prevail in the windows of a WINDOW JOIN is part of that join, which shows the slave.
     */
    @Override
    public ExplainNode explain(ExplainNode input, int workers) {
        return explainOver(input, isShown() ? slave.explain(workers) : null, workers);
    }

    @Override
    protected void freeOwned() {
        Misc.freeObjList(pairStages);
        Misc.free(indexSpec);
        slave.close();
    }

    @Override
    protected BatchOperator build(ExecutionScope scope, int driver) throws SqlException {
        if (indexSpec != null && asof.pairs() == null && slave instanceof TimeSide.Table tableSide) {
            final FrameReader reader = (FrameReader) tableSide.newSlave(scope);
            NativePredicate slavePredicate = null;
            try {
                final FrameTable frames = tableSide.getFrames(scope);
                slavePredicate = indexSpec.newSlavePredicate(scope);
                return BatchAsofJoin.ofIndexed(frames, reader, indexSpec, slavePredicate, masterColumns, slave.getRight().newColumns(asof.metadata()));
            } catch (Throwable th) {
                Misc.free(slavePredicate, th);
                Misc.free(reader, th);
                throw th;
            }
        }
        final TimeSlave rows = slave.newSlave(scope);
        PairValues filter = null;
        try {
            filter = asof.pairs() != null ? PairValues.of(asof.pairs(), pairStages, scope) : null;
            return BatchAsofJoin.of(rows, asof, filter, masterColumns, slave.getRight().newColumns(asof.metadata()), scope.getDriverMemory());
        } catch (Throwable th) {
            Misc.free(filter, th);
            Misc.free(rows, th);
            throw th;
        }
    }

    @Override
    public boolean keepsBatches() {
        return slave instanceof TimeSide.Table;
    }
}
