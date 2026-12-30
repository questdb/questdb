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
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.griffin.batch.plan.PlanRules;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

/**
 * The description of a {@link BatchWindowJoin}: what it reads, see {@link WindowJoinLayout}, its slave, see
 * {@link WindowSide}, and the metadata of its output.
 */
public final class PhysicalWindowJoin extends PhysicalOperator<BatchOperator> {
    private final WindowJoinLayout layout;
    private final RecordMetadata metadata;
    // what computes the values of the pairs, see PairLayout#addTo
    private final ObjList<PhysicalOperator<?>> pairStages;
    private final WindowSide slave;

    private PhysicalWindowJoin(WindowJoinPlan plan, int stepIndex, RecordMetadata master, WindowJoinLayout layout,
                               ObjList<PhysicalOperator<?>> pairStages, WindowSide slave) {
        super(BatchWindowJoin.TRAITS);
        this.layout = layout;
        this.pairStages = pairStages;
        this.slave = slave;
        this.metadata = layOut(plan, stepIndex, master, layout);
    }

    /**
     * The join of rows of {@code master} by step {@code stepIndex} of {@code plan}, as {@code layout} says, with the
     * windows of the rows of {@code slave}, which the planner describes in {@code scope}. Takes {@code slave}, unless it
     * fails.
     */
    public static PhysicalWindowJoin of(WindowJoinPlan plan, int stepIndex, RecordMetadata master, WindowJoinLayout layout, WindowSide slave,
                                        ExecutionScope scope) throws SqlException {
        final ObjList<PhysicalOperator<?>> pairStages = new ObjList<>();
        try {
            if (layout.getPairs() != null) {
                layout.getPairs().addTo(pairStages, scope);
            }
            return new PhysicalWindowJoin(plan, stepIndex, master, layout, pairStages, slave);
        } catch (Throwable th) {
            Misc.freeObjList(pairStages, th);
            throw th;
        }
    }

    /**
     * What EXPLAIN shows of the join: its labels over {@code input}, the master, then the slave, unless the plan proves
     * that no slave row passes the filter.
     */
    @Override
    public ExplainNode explain(ExplainNode input, int workers) {
        return explainOver(input, layout.isEmptied() ? null : slave.explain(workers), workers);
    }

    @Override
    protected void freeOwned() {
        Misc.freeObjList(pairStages);
        slave.close();
    }

    public RecordMetadata getMetadata() {
        return metadata;
    }

    /**
     * The step's output metadata: the master columns it passes through, then the result of each aggregate. A SYMBOL
     * result keeps the dictionary of the joined column it reads, or of the computed argument that produced its keys.
     */
    private static RecordMetadata layOut(WindowJoinPlan plan, int stepIndex, RecordMetadata master, WindowJoinLayout layout) {
        final WindowJoinStep step = plan.getSteps().getQuick(stepIndex);
        final ObjList<FunctionExpression> calls = step.getAggregates();
        final IntList columnIds = step.getAggregateColumnIds();
        final OutputSchema output = plan.getOutput();
        final RecordMetadata joined = layout.getJoined();
        final boolean isLast = stepIndex == plan.getSteps().size() - 1;
        final RecordMetadata passed = isLast ? master : joined;
        final GenericRecordMetadata laidOut = new GenericRecordMetadata();
        for (int i = 0, n = master.getColumnCount(); i < n; i++) {
            final CharSequence name = isLast && stepIndex > 0 ? output.getColumnName(i) : passed.getColumnName(i);
            laidOut.add(TableColumnMetadata.copyOf(passed, i, PlanRules.uniqueName(laidOut, name)));
        }
        for (int i = 0, n = calls.size(); i < n; i++) {
            final FunctionExpression call = calls.getQuick(i);
            final int type = call.getDataType();
            final int index = output.getColumnIndexById(columnIds.getQuick(i));
            final int symbolColumn = layout.getSymbolSource(i);
            final boolean isStatic = symbolColumn >= 0 && symbolColumn < joined.getColumnCount() ? joined.isSymbolTableStatic(symbolColumn)
                    : ColumnType.isSymbol(type) && call.isSymbolTableStatic();
            laidOut.add(new TableColumnMetadata(PlanRules.uniqueName(laidOut, output.getColumnName(index)), type, IndexType.NONE, 0, isStatic, null));
        }
        laidOut.setTimestampIndex(master.getTimestampIndex());
        return laidOut;
    }

    @Override
    protected BatchWindowJoin build(ExecutionScope scope, int driver) throws SqlException {
        final WindowSlave rows = slave.newSlave(scope);
        PairValues filter = null;
        try {
            filter = layout.getPairs() != null ? PairValues.of(layout.getPairs(), pairStages, scope) : null;
            return new BatchWindowJoin(layout, rows, filter, scope.getDriverMemory());
        } catch (Throwable th) {
            Misc.free(filter, th);
            Misc.free(rows, th);
            throw th;
        }
    }

    @Override
    public boolean keepsBatches() {
        return slave instanceof WindowSide.Slices;
    }
}
