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

package io.questdb.griffin.batch;

import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import org.jetbrains.annotations.Nullable;

/**
 * The stage of a pipeline on one thread that passes every row of its input, or reads none of it, as its {@link Gate} says.
 */
final class BatchGate implements BatchOperator {
    private static final BatchTraits TRAITS = BatchTraits.subsetRows().selection().rowBytes(0)
            .demandTransparent().earlyEnd(true);
    private final int columnCount;
    private final Gate gate;
    private SymbolTableSource input;

    /**
     * Lets rows of {@code columnCount} columns pass {@code gate}, which it takes.
     */
    BatchGate(Gate gate, int columnCount) {
        this.gate = gate;
        this.columnCount = columnCount;
    }

    /**
     * The traits of every gate.
     */
    static BatchTraits sharedTraits() {
        return TRAITS;
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen batchOpen) throws SqlException {
        this.input = input;
        gate.open(batchOpen);
    }

    @Override
    public void close() {
        input = null;
        gate.close();
    }

    @Override
    public long demand(long outputRows) {
        // an open gate passes every row
        return outputRows;
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        for (int i = 0; i < columnCount; i++) {
            output.getColumn(i).copyFrom(input.getColumn(i));
        }
        output.passRows(input);
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return columnCount;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return input.getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return input.newSymbolTable(columnIndex);
    }

    @Override
    public boolean prepareInput() {
        return gate.pass();
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        input = null;
        return gate.release(failure);
    }

    @Override
    public BatchTraits traits() {
        return TRAITS;
    }
}
