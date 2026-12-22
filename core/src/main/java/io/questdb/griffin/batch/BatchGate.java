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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * Passes every row of its input, or reads none of it: by a predicate that the plan proves has one value for the
 * execution, which the gate evaluates once. A gate whose predicate can wait for WAL progress evaluates it before it reads
 * its input, any other as it opens.
 */
final class BatchGate implements BatchOperator {
    private static final BatchTraits TRAITS = BatchTraits.subsetRows().selection().readAhead(false).replay(false).rowBytes(0)
            .demandTransparent().earlyEnd(true);
    private final int columnCount;
    private final Function predicate;
    private final boolean waitsForWal;
    private SymbolTableSource input;
    private boolean isEvaluated;
    private boolean isOpen;
    private boolean isPredicateStarted;

    /** A gate over rows of {@code columnCount} columns, which owns {@code predicate}. */
    BatchGate(Function predicate, int columnCount, boolean waitsForWal) {
        this.predicate = predicate;
        this.columnCount = columnCount;
        this.waitsForWal = waitsForWal;
    }

    /** The traits of every gate. */
    static BatchTraits sharedTraits() {
        return TRAITS;
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen batchOpen) throws SqlException {
        this.input = input;
        isPredicateStarted = true;
        predicate.init(input, batchOpen.getExecutionContext());
        if (!waitsForWal) {
            evaluate();
        }
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(release(null), predicate));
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
        if (!isEvaluated) {
            evaluate();
        }
        return isOpen;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        input = null;
        isEvaluated = false;
        isOpen = false;
        if (isPredicateStarted) {
            isPredicateStarted = false;
            return Function.cursorClosed(failure, predicate);
        }
        return failure;
    }

    @Override
    public BatchTraits traits() {
        return TRAITS;
    }

    @Override
    public boolean waitsAtOpen() {
        return waitsForWal;
    }

    private void evaluate() {
        isOpen = predicate.getBool(null);
        isEvaluated = true;
    }
}
