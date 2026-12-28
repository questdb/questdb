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
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.plan.PhysicalPreparations;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Completes a {@link TimeBuild} before the pipeline that joins its rows on the consumer reads its input, and passes the
 * rows of that input on. The start of a segment does so for its drivers, see {@link PhysicalPreparations}.
 */
final class TimeBuildStage implements BatchOperator {
    // the stages of a segment complete no build, so the stage may end early, see #prepareInput
    static final BatchTraits TRAITS = BatchTraits.sameRows().selection().secondInput().demandTransparent().earlyEnd();
    private final TimeBuild build;
    private final int columnCount;
    private SymbolTableSource input;
    private boolean isInputEmpty;

    /**
     * The stage of {@code build}, which it takes, over rows of {@code columnCount} columns.
     */
    TimeBuildStage(TimeBuild build, int columnCount) {
        this.build = build;
        this.columnCount = columnCount;
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        this.input = input;
        this.isInputEmpty = inputSize == 0;
        build.open(open);
    }

    @Override
    public void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
        build.collectUnbuiltProducedFilters(out);
    }

    @Override
    public boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
        return build.hasUnreadyRuntimeFilter(candidates);
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(release(null), build));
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

    /**
     * Completes the build, unless the input tells that it has no row to join.
     */
    @Override
    public boolean prepareInput() {
        if (isInputEmpty) {
            return false;
        }
        build.complete();
        return true;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        input = null;
        return build.release(failure);
    }

    @Override
    public BatchTraits traits() {
        return TRAITS;
    }
}
