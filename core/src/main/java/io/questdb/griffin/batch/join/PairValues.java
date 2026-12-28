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

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.KeptRecords;
import io.questdb.griffin.batch.NativeBatch;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The values of a {@link PairLayout} as one driver computes them, for the pairs that a kernel lists.
 */
final class PairValues implements QuietCloseable {
    // by value, its column of the rows that the last stage puts out
    private final IntList columns;
    private final NativeBatch described;
    private final ObjList<BatchOpen.Step> openSteps;
    // by stage, its rows
    private final ObjList<BatchView> outputs;
    private final PairRows pairs;
    private final ObjList<BatchOperator> stages;
    private final BatchView values;
    // the stage that a wait ended, or 0
    private int stage;

    private PairValues(PairLayout layout, ObjList<BatchOperator> stages, @Nullable ExecutionMemory memory) {
        this.columns = layout.getValueColumns();
        this.pairs = new PairRows(layout.getColumns());
        this.stages = stages;
        this.outputs = new ObjList<>(stages.size());
        this.openSteps = new ObjList<>(stages.size());
        SymbolTableSource input = pairs;
        for (int i = 0, n = stages.size(); i < n; i++) {
            final BatchOperator operator = stages.getQuick(i);
            final SymbolTableSource operatorInput = input;
            outputs.add(BatchView.ofBatches(operator.getColumnCount()));
            openSteps.add(next -> operator.beginOpen(operatorInput, -1, next));
            input = operator;
        }
        this.values = new BatchView(columns.size());
        this.described = new NativeBatch(layout.getValues(), memory);
    }

    /**
     * The values of {@code layout} that the operators of {@code stages} compute, see {@link PairLayout#addTo}.
     */
    static PairValues of(PairLayout layout, ObjList<PhysicalOperator<?>> stages, ExecutionScope scope) throws SqlException {
        final ObjList<BatchOperator> operators = new ObjList<>(stages.size());
        try {
            for (int i = 0, n = stages.size(); i < n; i++) {
                operators.add(stages.getQuick(i).instantiate(scope));
            }
            return new PairValues(layout, operators, scope.getDriverMemory());
        } catch (Throwable th) {
            Misc.freeObjList(operators, th);
            throw th;
        }
    }

    @Override
    public void close() {
        final Throwable failure = release(null);
        Misc.free(described);
        CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(Misc.freeObjListBestEffort(failure, outputs), stages));
    }

    /**
     * Computes the values of the pairs with rows of {@code input} that a kernel wrote to {@code batch}, and returns the
     * address of their descriptions, whose errors the kernel raises for the pairs that read them. The call after one that a
     * wait ended goes on with the same pairs.
     */
    long evaluate(NativeOutputs batch, BatchView input) {
        final BatchView rows = pairs.of(batch.getAddress(), batch.allocation, input);
        BatchView last = stage > 0 ? outputs.getQuick(stage - 1) : rows;
        for (int n = stages.size(); stage < n; stage++) {
            final BatchView output = outputs.getQuick(stage);
            while (stages.getQuick(stage).execute(last, output) != BatchOperator.Progress.NEED_INPUT) {
                // the next call raises the error that ended the rows
            }
            last = output;
        }
        stage = 0;
        assert last.getRowCount() == rows.getRowCount();
        for (int i = 0, n = columns.size(); i < n; i++) {
            values.getColumn(i).copyFrom(last.getColumn(columns.getQuick(i)));
        }
        values.setRowCount(last.getRowCount());
        return described.describe(values, 0);
    }

    int getCount() {
        return columns.size();
    }

    /**
     * A symbol table of its own for value {@code value}.
     */
    SymbolTable newSymbolTable(int value) {
        final SymbolTableSource last = stages.size() > 0 ? stages.getLast() : pairs;
        return last.newSymbolTable(columns.getQuick(value));
    }

    /**
     * Opens the values for pairs of rows of {@code master}, the input of the driver, and of {@code slave}, which are open.
     * {@code records}: the values of the RECORD columns of the slave, or null when it has none.
     */
    void open(SymbolTableSource master, SymbolTableSource slave, @Nullable KeptRecords records, BatchOpen open) throws SqlException {
        final MemoryTracker tracker = open.getExecutionContext().getMemoryTracker();
        pairs.open(master, null, slave, records);
        described.open(tracker);
        for (int i = 0, n = stages.size(); i < n; i++) {
            outputs.getQuick(i).open(tracker);
            final BatchOpen.Step step = openSteps.getQuick(i);
            if (stages.getQuick(i).waitsAtOpen()) {
                open.await(step);
            } else {
                open.then(step);
            }
        }
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        stage = 0;
        values.clearViews();
        failure = described.release(failure);
        for (int i = stages.size() - 1; i >= 0; i--) {
            failure = outputs.getQuick(i).release(stages.getQuick(i).release(failure));
        }
        return pairs.release(failure);
    }
}
